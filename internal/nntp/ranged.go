package nntp

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ErrCut is returned when the server cuts the compressed answer for a single article
// (its line alone hits the 4 KiB fault); the caller may treat that article as missing.
var ErrCut = errors.New("nntp: server cut the compressed answer")

// errTruncated: the server ended a compressed answer without finishing the stream. One
// large provider does this when the uncompressed answer is an exact multiple of 4,096
// bytes; the next command is answered normally.
var errTruncated = errors.New("nntp: compressed answer not finished")

// maxRecoveries limits re-requests after cut answers per call (each cut costs ~1/4096).
const maxRecoveries = 32

// Header reads one header field ("Subject" or "Date") of the articles first..last and calls
// fn for each article in ascending order, exactly once. It uses XHDR, or XOVER on a server
// that does not know XHDR. Cut compressed answers are re-requested. An error from fn stops
// the call after the current answer has been read.
func (c *Conn) Header(ctx context.Context, name string, first, last int, fn func(num int, value []byte) error) error {
	if !c.noXHDR {
		err := c.ranged(ctx, "XHDR "+name, first, last, func(num int, line []byte) error {
			_, rest, _ := bytes.Cut(line, []byte{' '})
			return fn(num, rest)
		})
		var pe *ProtocolError
		if !errors.As(err, &pe) || pe.Code != 400 && (pe.Code < 500 || pe.Code > 503) || !c.Usable() {
			return err
		}
		c.noXHDR = true // refused before any line was delivered
	}
	field := 1 // number, subject, from, date, ...
	if name == "Date" {
		field = 3
	}
	return c.ranged(ctx, "XOVER", first, last, func(num int, line []byte) error {
		for range field {
			_, line, _ = bytes.Cut(line, []byte{'\t'})
		}
		value, _, _ := bytes.Cut(line, []byte{'\t'})
		return fn(num, value)
	})
}

// Overview reads the overview lines of the articles first..last (XOVER); fn gets the whole
// line including the article number.
func (c *Conn) Overview(ctx context.Context, first, last int, fn func(num int, line []byte) error) error {
	return c.ranged(ctx, "XOVER", first, last, fn)
}

type span struct{ a, b int }

func (c *Conn) ranged(ctx context.Context, cmd string, first, last int, fn func(int, []byte) error) (err error) {
	if first > last {
		return nil
	}
	defer c.abortOnDone(ctx, &err)()
	wire, xz := c.wire(cmd)
	todo := []span{{first, last}}
	recoveries := 0
	for len(todo) > 0 {
		s := todo[0]
		todo = todo[1:]
		seen := s.a - 1
		err := c.fetch(fmt.Sprintf("%s %d-%d", wire, s.a, s.b), xz, func(line []byte) error {
			n, ok := leadingNumber(line)
			if !ok || n <= seen || n > s.b {
				return nil // not ours or already delivered
			}
			seen = n
			return fn(n, line)
		})
		if !errors.Is(err, errTruncated) {
			if err != nil {
				return err
			}
			continue
		}
		if recoveries++; recoveries > maxRecoveries {
			return fmt.Errorf("%w: %d times in %s %d-%d", ErrCut, recoveries, cmd, first, last)
		}
		switch {
		case seen >= s.b:
		case seen >= s.a: // progress: ask for the rest (a different length)
			todo = append([]span{{seen + 1, s.b}}, todo...)
		case s.a == s.b:
			return fmt.Errorf("%w: %s %d", ErrCut, cmd, s.a)
		default: // nothing came: the same range would be cut again, so halve it
			mid := s.a + (s.b-s.a)/2
			todo = append([]span{{s.a, mid}, {mid + 1, s.b}}, todo...)
		}
	}
	return nil
}

// wire is the command sent for cmd ("XHDR <field>" or "XOVER"): its compressed XZ variant
// where that replaces XFEATURE (xz true), else cmd itself.
func (c *Conn) wire(cmd string) (string, bool) {
	switch {
	case c.terminator:
	case c.xzhdr && strings.HasPrefix(cmd, "XHDR "):
		return "XZHDR " + cmd[5:], true
	case c.xzver && cmd == "XOVER":
		return "XZVER", true
	}
	return cmd, false
}

// sentinel: a request is followed by DATE when its answer comes compressed.
func (c *Conn) sentinel(xz bool) bool { return c.terminator || xz }

// fetch sends one multi-line request and passes each line to fn. A compressed request is
// followed by DATE: if its answer shows up before the stream has ended, the server cut
// the answer (errTruncated).
func (c *Conn) fetch(cmdline string, xz bool, fn func([]byte) error) error {
	var err error
	if c.sentinel(xz) {
		err = c.send(cmdline, "DATE")
	} else {
		err = c.send(cmdline)
	}
	if err != nil {
		return err
	}
	return c.readAnswer(xz, fn)
}

// readAnswer reads one answer to a request sent by fetch, including the
// DATE answer that follows it on a compressing connection. xz: the request was XZHDR or
// XZVER, whose answers are compressed even without the [COMPRESS=GZIP] mark.
func (c *Conn) readAnswer(xz bool, fn func([]byte) error) error {
	code, line, err := c.status()
	if err != nil {
		return err
	}
	var bodyErr error
	switch code {
	case 221, 224:
		switch {
		case xz && c.yEncNext():
			bodyErr = c.readYEnc(fn)
		case xz, strings.Contains(line, "[COMPRESS=GZIP]"):
			bodyErr = c.readCompressed(fn)
		default:
			bodyErr = c.readPlain(fn)
		}
	case 423, 420: // no articles in the range
	default:
		bodyErr = &ProtocolError{code, line}
	}
	if !c.Usable() {
		return bodyErr
	}
	if c.sentinel(xz) {
		if code, line, err := c.status(); err != nil {
			return err
		} else if code != 111 {
			return c.fail(fmt.Errorf("expected the DATE answer, got %q", line))
		}
	}
	return bodyErr
}

// readPlain reads a dot-terminated body.
func (c *Conn) readPlain(fn func([]byte) error) error {
	var cbErr error
	var long []byte
	for {
		line, err := readLine(c.r, &long)
		if err != nil {
			return c.fail(err)
		}
		if len(line) == 1 && line[0] == '.' {
			return cbErr
		}
		if len(line) > 0 && line[0] == '.' {
			line = line[1:]
		}
		if cbErr == nil {
			cbErr = fn(line)
		}
	}
}

// readCompressed reads a TERMINATOR stream: zlib data containing the lines and the final
// ".\r\n". The guard makes the decompressor stop where DATE's answer begins.
func (c *Conn) readCompressed(fn func([]byte) error) error {
	g := &guard{r: c.r}
	zr, err := zlib.NewReader(g)
	if err != nil {
		if g.hit {
			return errTruncated
		}
		return c.fail(err)
	}
	br := bufio.NewReaderSize(zr, 64*1024)
	var cbErr error
	var long []byte
	for {
		line, err := readLine(br, &long)
		if err != nil {
			if g.hit {
				return errTruncated // a cut last line is dropped
			}
			return c.fail(err)
		}
		if len(line) == 1 && line[0] == '.' {
			break
		}
		if len(line) > 0 && line[0] == '.' {
			line = line[1:]
		}
		if cbErr == nil {
			cbErr = fn(line)
		}
	}
	// the rest of the stream: end block and checksum
	if _, err := io.Copy(io.Discard, br); err != nil {
		if g.hit {
			return errTruncated
		}
		return c.fail(err)
	}
	zr.Close()
	return cbErr
}

// guard hands the compressed bytes to the decompressor one at a time (flate reads no
// further than it needs from an io.ByteReader) and reports the end when the next bytes
// are DATE's answer "111 YYYYMMDDhhmmss\r\n".
type guard struct {
	r   *bufio.Reader
	hit bool
}

func (g *guard) ReadByte() (byte, error) {
	if g.hit {
		return 0, io.ErrUnexpectedEOF
	}
	p, err := g.r.Peek(1)
	if err != nil {
		return 0, err
	}
	if p[0] == '1' {
		if p, _ := g.r.Peek(20); isDateLine(p) {
			g.hit = true
			return 0, io.ErrUnexpectedEOF
		}
	}
	return g.r.ReadByte()
}

func (g *guard) Read(p []byte) (int, error) {
	for i := range p {
		b, err := g.ReadByte()
		if err != nil {
			return i, err
		}
		p[i] = b
	}
	return len(p), nil
}

func isDateLine(p []byte) bool {
	if len(p) != 20 || string(p[:4]) != "111 " || p[18] != '\r' || p[19] != '\n' {
		return false
	}
	for _, b := range p[4:18] {
		if b < '0' || b > '9' {
			return false
		}
	}
	return true
}

// readLine returns the next line without "\r\n". Lines longer than the buffer are
// collected in *long. The slice is valid until the next call.
func readLine(r *bufio.Reader, long *[]byte) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		*long = append((*long)[:0], line...)
		for err == bufio.ErrBufferFull {
			line, err = r.ReadSlice('\n')
			*long = append(*long, line...)
		}
		line = *long
	}
	if err != nil {
		if err == io.EOF && len(line) > 0 {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, nil
}

func leadingNumber(line []byte) (int, bool) {
	i := 0
	for i < len(line) && line[i] >= '0' && line[i] <= '9' {
		i++
	}
	if i == 0 {
		return 0, false
	}
	n, err := strconv.Atoi(string(line[:i]))
	return n, err == nil
}

// abortOnDone aborts the connection when ctx is done while a request runs. The returned
// function ends the watch; if the abort has already started, it sets *err (when nil) to
// ErrAborted, so the caller discards the connection instead of reusing a dying one.
func (c *Conn) abortOnDone(ctx context.Context, err *error) func() {
	stop := context.AfterFunc(ctx, c.Abort)
	return func() {
		if !stop() && *err == nil {
			*err = ErrAborted
		}
	}
}
