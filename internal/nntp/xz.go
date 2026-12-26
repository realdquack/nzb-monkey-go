package nntp

// XZHDR and XZVER: compressed variants of XHDR and XOVER that some servers offer instead
// of (or as well as) XFEATURE COMPRESS. They were never standardised; two formats exist:
//
//   - zlib (Diablo): a zlib stream holding the lines and the final ".\r\n", as with
//     XFEATURE COMPRESS GZIP TERMINATOR. Read by readCompressed.
//   - yEnc (documented by Astraweb): the lines as raw deflate, yEnc encoded between an
//     "=ybegin" and an "=yend" line (with the CRC of the deflate bytes), then the plain
//     ".". Read by readYEnc.
//
// They are used only when the server refuses XFEATURE COMPRESS GZIP TERMINATOR and lists
// them in CAPABILITIES. The answer is followed by DATE as with TERMINATOR, so a stream the
// server never finishes is recognised at once (the 4,096-byte bug hits XZHDR and XZVER on
// the same provider as well).

import (
	"bufio"
	"bytes"
	"compress/flate"
	"hash/crc32"
	"strconv"
	"strings"
)

// xzCapabilities asks CAPABILITIES whether XZHDR and XZVER are offered.
func (c *Conn) xzCapabilities() error {
	code, _, err := c.cmd("CAPABILITIES")
	if err != nil {
		return err
	}
	if code != 101 {
		return nil // no list, no fallback
	}
	return c.readPlain(func(line []byte) error {
		switch strings.ToUpper(strings.Fields(string(line) + " ")[0]) {
		case "XZHDR":
			c.xzhdr = true
		case "XZVER":
			c.xzver = true
		}
		return nil
	})
}

// yEncNext: the answer body starts with "=ybegin" (the yEnc format).
func (c *Conn) yEncNext() bool {
	p, err := c.r.Peek(7)
	return err == nil && string(p) == "=ybegin"
}

// readYEnc reads an answer in the yEnc format and passes each decompressed line to fn.
// A server may split a large answer into several blocks ("=ybegin" .. "=yend", each its own
// deflate stream with its own CRC; seen: one block per 10,000 articles), then ".". An
// answer the server never finished (DATE's answer arrives before "=yend" or between
// blocks), or a block whose CRC or size does not match, gives errTruncated; the complete
// lines decoded before are delivered first, nothing from a damaged block or after it.
func (c *Conn) readYEnc(fn func([]byte) error) error {
	var long []byte
	var cbErr error
	damaged := false
	for {
		if p, _ := c.r.Peek(20); isDateLine(p) {
			return errTruncated // cut between blocks; DATE's answer is left for readAnswer
		}
		line, err := readLine(c.r, &long)
		if err != nil {
			return c.fail(err)
		}
		if len(line) == 1 && line[0] == '.' {
			if damaged {
				return errTruncated // damaged: asked for again
			}
			return cbErr
		}
		if !bytes.HasPrefix(line, []byte("=ybegin")) {
			return c.fail(&ProtocolError{224, "yEnc answer: " + string(line[:min(len(line), 40)])})
		}
		raw, cut, ok, err := c.yEncBlock(&long)
		if err != nil {
			return err
		}
		if !ok {
			damaged = true
		}
		if !damaged {
			if err := inflateLines(raw, &long, func(l []byte) error {
				if cbErr == nil {
					cbErr = fn(l)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if cut {
			return errTruncated
		}
	}
}

// yEncBlock reads one block after its "=ybegin" line up to "=yend" and returns the decoded
// bytes; cut: DATE's answer came first (the server stopped, also in the middle of a line;
// the answer is left for readAnswer), ok: size and CRC match.
func (c *Conn) yEncBlock(long *[]byte) (raw []byte, cut, ok bool, err error) {
	g := &guard{r: c.r}
	for {
		line := (*long)[:0]
		for {
			b, err := g.ReadByte()
			if err != nil {
				if g.hit {
					*long = line
					return yDecode(raw, line), true, true, nil
				}
				return nil, false, false, c.fail(err)
			}
			if b == '\n' {
				break
			}
			line = append(line, b)
		}
		*long = line
		line = bytes.TrimSuffix(line, []byte("\r"))
		if bytes.HasPrefix(line, []byte("=ypart")) {
			continue
		}
		if bytes.HasPrefix(line, []byte("=yend")) {
			size, crc, haveCRC := yEndFields(line)
			return raw, false, (size < 0 || size == len(raw)) && (!haveCRC || crc32.ChecksumIEEE(raw) == crc), nil
		}
		if len(line) > 1 && line[0] == '.' && line[1] == '.' {
			line = line[1:] // NNTP dot stuffing
		}
		raw = yDecode(raw, line)
	}
}

// inflateLines passes the lines of a raw deflate stream to fn; a stream that was cut ends
// after its last complete line.
func inflateLines(raw []byte, long *[]byte, fn func([]byte) error) error {
	br := bufio.NewReaderSize(flate.NewReader(bytes.NewReader(raw)), 64*1024)
	for {
		line, err := readLine(br, long)
		if err != nil {
			return nil // end of the stream (the "." is outside it), or where it was cut
		}
		if len(line) == 1 && line[0] == '.' {
			return nil // some servers put the terminator inside as well
		}
		if len(line) > 0 && line[0] == '.' {
			line = line[1:]
		}
		if err := fn(line); err != nil {
			return err
		}
	}
}

// yDecode appends the yEnc decoding of one line to dst.
func yDecode(dst, line []byte) []byte {
	for i := 0; i < len(line); i++ {
		b := line[i]
		if b == '=' && i+1 < len(line) {
			i++
			b = line[i] - 64
		}
		dst = append(dst, b-42)
	}
	return dst
}

// yEndFields reads size= and crc32= (or pcrc32=) of an "=yend" line.
func yEndFields(line []byte) (size int, crc uint32, haveCRC bool) {
	size = -1
	for _, f := range strings.Fields(string(line)) {
		k, v, _ := strings.Cut(f, "=")
		switch k {
		case "size":
			if n, err := strconv.Atoi(v); err == nil {
				size = n
			}
		case "crc32", "pcrc32":
			if n, err := strconv.ParseUint(v, 16, 32); err == nil {
				crc, haveCRC = uint32(n), true
			}
		}
	}
	return size, crc, haveCRC
}
