package testkit

import (
	"bufio"
	"bytes"
	"compress/flate"
	"compress/zlib"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Article is what the fake server knows about one article.
type Article struct {
	Subject   string
	From      string
	MessageID string
	Date      time.Time
	Bytes     int
	Lines     int
}

// Group is a newsgroup with the articles First..Last. Article returns the article with
// number n; nil uses DefaultArticle.
type Group struct {
	Name        string
	First, Last int
	Article     func(n int) Article
}

func (g *Group) article(n int) Article {
	if g.Article != nil {
		return g.Article(n)
	}
	return DefaultArticle(n)
}

// DefaultArticle is a deterministic article: one file per article, one second apart. The
// subject length varies with n, as real subjects do (the 4 KiB fault depends on lengths).
func DefaultArticle(n int) Article {
	return Article{
		Subject:   fmt.Sprintf(`[1/1] - "file%d-%s.bin" yEnc (1/1)`, n, strings.Repeat("x", int(uint32(n)*2654435761>>27))),
		From:      "poster@example.com",
		MessageID: fmt.Sprintf("<%d@testkit>", n),
		Date:      time.Unix(1_700_000_000+int64(n), 0).UTC(),
		Bytes:     750_000 + n%1000,
		Lines:     5_800,
	}
}

// Line returns the answer line for article n: cmd "XHDR" (Subject header), "XHDR Date"
// or "XOVER".
func (g *Group) Line(cmd string, n int) []byte {
	a := g.article(n)
	switch cmd {
	case "XOVER":
		return fmt.Appendf(nil, "%d\t%s\t%s\t%s\t%s\t\t%d\t%d", n, a.Subject, a.From,
			a.Date.Format(time.RFC1123Z), a.MessageID, a.Bytes, a.Lines)
	case "XHDR Date":
		if a.Date.IsZero() {
			return fmt.Appendf(nil, "%d ", n)
		}
		return fmt.Appendf(nil, "%d %s", n, a.Date.Format(time.RFC1123Z))
	}
	return fmt.Appendf(nil, "%d %s", n, a.Subject)
}

// Faults are the server misbehaviours seen in practice (one large provider, December 2026).
type Faults struct {
	// Compress4K: a compressed answer whose compressor input is an exact multiple of
	// 4,096 bytes is never finished; the last block is lost and the server goes on with
	// the next command.
	Compress4K bool
	// Stall, if set, may stop an answer after `after` lines and then send nothing more
	// on that connection (the server's backend hangs; seen compressed and uncompressed).
	Stall func(cmd string, first, last int) (after int, stall bool)
	// Delay is waited before every multi-line answer.
	Delay time.Duration
	// DelayFor, if set, is waited as well before a range answer (cmd as for Stall).
	DelayFor func(group, cmd string, first, last int) time.Duration
	// Silent, if set, may leave a command unanswered: the server sends nothing more on
	// that connection, as when it dies in the middle (the client must not wait forever).
	Silent func(cmd string) bool
}

// Options configure a Server.
type Options struct {
	User, Pass string // empty: no login needed
	MaxConns   int    // more connections are refused with 502; 0 = no limit
	Groups     []Group
	Faults     Faults
	Now        func() time.Time // for DATE; nil = time.Now
	// CutLinger: a connection closed without QUIT still counts against MaxConns for this
	// long, as on a real server that notices the cut late.
	CutLinger time.Duration
	// XZ: the server rejects XFEATURE COMPRESS and offers XZHDR and XZVER instead, in one
	// of the two formats found in the wild: "zlib" (a zlib stream holding the lines and
	// the final ".\r\n", as Diablo sends it) or "yenc" (raw deflate of the lines, yEnc
	// encoded between =ybegin and =yend, the plain "." after it, as Astraweb documents).
	// Compress4K applies to the compressed input as well.
	XZ string
	// YEncBlock: in the yenc format, articles per =ybegin..=yend block (0 = one block; the
	// server seen splits every 10,000 articles).
	YEncBlock int
	// NoXHDR: the server does not know XHDR (nor XZHDR).
	NoXHDR bool
}

// Server is a fake NNTP server on 127.0.0.1.
type Server struct {
	opts   Options
	ln     net.Listener
	active atomic.Int64
	mu     sync.Mutex
	counts map[string]int64
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

// Start starts a server that is closed when the test ends.
func Start(tb testing.TB, opts Options) *Server {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	s := &Server{opts: opts, ln: ln, counts: map[string]int64{}, conns: map[net.Conn]struct{}{}}
	s.wg.Add(1)
	go s.accept()
	tb.Cleanup(s.Close)
	return s
}

// Addr is the host:port to connect to.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Count returns how often a command (first word, upper case) was received; XHDR is also
// counted per header ("XHDR Date").
func (s *Server) Count(cmd string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[cmd]
}

// Active returns the number of open connections.
func (s *Server) Active() int { return int(s.active.Load()) }

// Close stops the server and closes all connections.
func (s *Server) Close() {
	s.ln.Close()
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() {
				c.Close()
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			if n := s.active.Add(1); s.opts.MaxConns > 0 && int(n) > s.opts.MaxConns {
				s.active.Add(-1)
				io.WriteString(c, "502 too many connections\r\n")
				return
			}
			x := &session{s: s, c: c, r: bufio.NewReader(c), w: bufio.NewWriter(c)}
			x.run()
			if s.opts.CutLinger > 0 && !x.quit {
				time.AfterFunc(s.opts.CutLinger, func() { s.active.Add(-1) })
			} else {
				s.active.Add(-1)
			}
		}()
	}
}

type session struct {
	s          *Server
	c          net.Conn
	r          *bufio.Reader
	w          *bufio.Writer
	user       string
	authed     bool
	group      *Group
	compress   bool
	terminator bool
	quit       bool
}

func (x *session) reply(format string, a ...any) {
	fmt.Fprintf(x.w, format+"\r\n", a...)
}

func (x *session) run() {
	x.reply("200 testkit ready")
	x.w.Flush()
	for {
		line, err := x.r.ReadString('\n')
		if err != nil {
			return
		}
		f := strings.Fields(strings.TrimSpace(line))
		if len(f) == 0 {
			continue
		}
		cmd := strings.ToUpper(f[0])
		x.s.mu.Lock()
		x.s.counts[cmd]++
		if cmd == "XHDR" && len(f) > 1 { // also per header: "XHDR Date", "XHDR Subject"
			x.s.counts[cmd+" "+f[1]]++
		}
		x.s.mu.Unlock()
		if fn := x.s.opts.Faults.Silent; fn != nil && fn(cmd) {
			io.Copy(io.Discard, x.r) // until the client closes
			return
		}
		if !x.handle(cmd, f[1:]) {
			x.w.Flush()
			return
		}
		if x.w.Flush() != nil {
			return
		}
	}
}

func (x *session) needAuth(cmd string) bool {
	switch cmd {
	case "AUTHINFO", "CAPABILITIES", "QUIT", "MODE", "DATE":
		return false
	}
	return x.s.opts.User != "" && !x.authed
}

// handle answers one command; false ends the session.
func (x *session) handle(cmd string, args []string) bool {
	if x.needAuth(cmd) {
		x.reply("480 authentication required")
		return true
	}
	switch cmd {
	case "QUIT":
		x.quit = true
		x.reply("205 bye")
		return false
	case "CAPABILITIES":
		x.reply("101 Capabilities list:")
		caps := []string{"VERSION 2", "READER", "OVER", "HDR", "AUTHINFO USER", "XFEATURE-COMPRESS GZIP TERMINATOR"}
		if x.s.opts.XZ != "" {
			caps = append(caps[:5], "XZVER", "XZHDR")
		}
		for _, c := range caps {
			x.reply("%s", c)
		}
		x.reply(".")
	case "MODE":
		x.reply("200 reader mode")
	case "AUTHINFO":
		return x.auth(args)
	case "DATE":
		now := time.Now
		if x.s.opts.Now != nil {
			now = x.s.opts.Now
		}
		x.reply("111 %s", now().UTC().Format("20060102150405"))
	case "XFEATURE":
		up := strings.ToUpper(strings.Join(args, " "))
		switch {
		case x.s.opts.XZ != "":
			x.reply("500 unknown feature")
		case up == "COMPRESS GZIP", up == "COMPRESS GZIP TERMINATOR":
			x.compress, x.terminator = true, strings.HasSuffix(up, "TERMINATOR")
			x.reply("290 feature enabled")
		default:
			x.reply("500 unknown feature")
		}
	case "GROUP":
		if len(args) != 1 {
			x.reply("501 syntax")
			return true
		}
		for i := range x.s.opts.Groups {
			if g := &x.s.opts.Groups[i]; g.Name == args[0] {
				x.group = g
				x.reply("211 %d %d %d %s", g.Last-g.First+1, g.First, g.Last, g.Name)
				return true
			}
		}
		x.reply("411 no such group")
	case "XHDR", "HDR", "XOVER", "OVER":
		if x.s.opts.NoXHDR && (cmd == "XHDR" || cmd == "HDR") {
			x.reply("500 unknown command")
			return true
		}
		return x.ranged(cmd, args)
	case "XZHDR", "XZVER":
		if x.s.opts.XZ == "" {
			x.reply("500 unknown command")
			return true
		}
		return x.ranged(cmd, args)
	case "STAT":
		x.stat(args)
	default:
		x.reply("500 unknown command")
	}
	return true
}

func (x *session) auth(args []string) bool {
	if len(args) != 2 {
		x.reply("501 syntax")
		return true
	}
	switch strings.ToUpper(args[0]) {
	case "USER":
		x.user = args[1]
		x.reply("381 password required")
	case "PASS":
		if x.user == x.s.opts.User && args[1] == x.s.opts.Pass {
			x.authed = true
			x.reply("281 authentication accepted")
		} else {
			x.reply("481 authentication failed")
		}
	default:
		x.reply("501 syntax")
	}
	return true
}

func (x *session) stat(args []string) {
	if x.group == nil {
		x.reply("412 no group selected")
		return
	}
	if len(args) == 1 {
		if n, err := strconv.Atoi(args[0]); err == nil && n >= x.group.First && n <= x.group.Last {
			x.reply("223 %d %s", n, x.group.article(n).MessageID)
			return
		}
	}
	x.reply("423 no such article")
}

// ParseRange parses "a-b", "a-" and "a" (RFC 3977 ranges); last is clipped by the caller.
func ParseRange(s string, last int) (int, int, error) {
	a, b, dash := strings.Cut(s, "-")
	first, err := strconv.Atoi(a)
	if err != nil {
		return 0, 0, err
	}
	switch {
	case !dash:
		return first, first, nil
	case b == "":
		return first, last, nil
	}
	end, err := strconv.Atoi(b)
	return first, end, err
}

func (x *session) ranged(cmd string, args []string) bool {
	if x.group == nil {
		x.reply("412 no group selected")
		return true
	}
	var spec string
	kind := "XOVER"
	xz := cmd == "XZHDR" || cmd == "XZVER"
	if cmd == "XHDR" || cmd == "HDR" || cmd == "XZHDR" {
		if len(args) != 2 || !(strings.EqualFold(args[0], "Subject") || strings.EqualFold(args[0], "Date")) {
			x.reply("501 only the Subject and Date headers are supported")
			return true
		}
		spec, kind = args[1], "XHDR"
		if strings.EqualFold(args[0], "Date") {
			kind = "XHDR Date"
		}
	} else if len(args) == 1 {
		spec = args[0]
	} else {
		x.reply("501 syntax")
		return true
	}
	first, last, err := ParseRange(spec, x.group.Last)
	if err != nil {
		x.reply("501 bad range")
		return true
	}
	first, last = max(first, x.group.First), min(last, x.group.Last)
	if first > last {
		x.reply("423 no articles in that range")
		return true
	}
	if d := x.s.opts.Faults.Delay; d > 0 {
		time.Sleep(d)
	}
	if f := x.s.opts.Faults.DelayFor; f != nil {
		time.Sleep(f(x.group.Name, kind, first, last))
	}
	var body bytes.Buffer
	stallAfter, stall := -1, false
	if f := x.s.opts.Faults.Stall; f != nil {
		stallAfter, stall = f(kind, first, last)
		stall = stall && stallAfter >= 0 && stallAfter <= last-first
	}
	for n := first; n <= last; n++ {
		if stall && n-first == stallAfter {
			break
		}
		body.Write(x.group.Line(kind, n))
		body.WriteString("\r\n")
	}
	status := "221 Subject fields follow"
	if kind == "XOVER" {
		status = "224 overview information follows"
	}
	if x.compress {
		status += " [COMPRESS=GZIP]"
	}
	x.reply("%s", status)
	switch {
	case stall:
		x.sendStalled(body.Bytes())
		return false
	case xz && x.s.opts.XZ == "yenc":
		x.w.Write(CompressYEnc(body.Bytes(), x.s.opts.YEncBlock, x.s.opts.Faults.Compress4K))
	case xz:
		x.w.Write(Compress(body.Bytes(), true, x.s.opts.Faults.Compress4K))
	case x.compress:
		x.w.Write(Compress(body.Bytes(), x.terminator, x.s.opts.Faults.Compress4K))
	default:
		x.w.Write(body.Bytes())
		x.w.WriteString(".\r\n")
	}
	return true
}

// sendStalled sends the lines before the stall and then nothing more until the client
// gives up and closes the connection.
func (x *session) sendStalled(lines []byte) {
	if x.compress {
		var buf bytes.Buffer
		zw := zlib.NewWriter(&buf)
		zw.Write(lines)
		zw.Flush() // the client sees the lines, but the stream does not end
		x.w.Write(buf.Bytes())
	} else {
		x.w.Write(lines)
	}
	x.w.Flush()
	io.Copy(io.Discard, x.r)
}

// Compress returns a compressed answer for the given lines as that provider sends it: with
// terminator, the stream contains the lines and ".\r\n"; without, the plain ".\r\n"
// follows the stream. With bug4K, input of an exact multiple of 4,096 bytes gives an
// unfinished stream that lacks its last block.
func Compress(lines []byte, terminator, bug4K bool) []byte {
	in := lines
	if terminator {
		in = append(append([]byte{}, lines...), ".\r\n"...)
	}
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if bug4K && len(in) > 0 && len(in)%4096 == 0 {
		zw.Write(in[:len(in)-4096]) // what the server emits before the last block; never finished
	} else {
		zw.Write(in)
		zw.Close()
	}
	if !terminator {
		buf.WriteString(".\r\n")
	}
	return buf.Bytes()
}

// CompressYEnc returns an XZVER/XZHDR answer in the yEnc format: the lines (without the
// final ".") as raw deflate, yEnc encoded in lines of 128 between =ybegin and =yend (with
// the CRC of the deflate bytes), then the plain ".\r\n"; perBlock > 0 splits the lines
// into blocks of that many, each its own deflate stream. With bug4K, input of an exact
// multiple of 4,096 bytes ends in the middle of a line of the block that holds its middle.
func CompressYEnc(lines []byte, perBlock int, bug4K bool) []byte {
	var blocks [][]byte // the lines of each block
	if perBlock <= 0 {
		blocks = [][]byte{lines}
	} else {
		rest := lines
		for len(rest) > 0 {
			i, n := 0, 0
			for n < perBlock && i < len(rest) {
				j := bytes.IndexByte(rest[i:], '\n')
				if j < 0 {
					i = len(rest)
					break
				}
				i += j + 1
				n++
			}
			blocks, rest = append(blocks, rest[:i]), rest[i:]
		}
	}
	var out bytes.Buffer
	cutAt := -1 // the 4,096-byte bug: the answer stops half way, in the middle of a line
	if bug4K && len(lines) > 0 && len(lines)%4096 == 0 {
		cutAt = 0
		for _, b := range blocks {
			cutAt += len(b)
		}
		cutAt /= 2
	}
	done := 0
	for _, b := range blocks {
		var raw bytes.Buffer
		fw, _ := flate.NewWriter(&raw, flate.DefaultCompression)
		fw.Write(b)
		fw.Close()
		fmt.Fprintf(&out, "=ybegin line=128 size=%d name=xzver\r\n", raw.Len())
		enc := YEncLines(raw.Bytes(), 128)
		if cutAt >= done && cutAt < done+len(b) {
			// the block that holds the middle: half its lines and half a line, never finished
			for _, l := range enc[:len(enc)/2] {
				out.Write(l)
				out.WriteString("\r\n")
			}
			l := enc[len(enc)/2]
			out.Write(l[:len(l)/2])
			return out.Bytes()
		}
		for _, l := range enc {
			out.Write(l)
			out.WriteString("\r\n")
		}
		fmt.Fprintf(&out, "=yend size=%d crc32=%08x\r\n", raw.Len(), crc32.ChecksumIEEE(raw.Bytes()))
		done += len(b)
	}
	out.WriteString(".\r\n")
	return out.Bytes()
}

// YEncLines encodes data with yEnc in lines of at most width characters, with NNTP dot
// stuffing (a line starting with "." gets a second one).
func YEncLines(data []byte, width int) [][]byte {
	var lines [][]byte
	var cur []byte
	for i, b := range data {
		e := b + 42
		switch {
		case e == 0, e == '\n', e == '\r', e == '=',
			(e == '\t' || e == ' ') && (len(cur) == 0 || i == len(data)-1):
			cur = append(cur, '=', e+64)
		default:
			cur = append(cur, e)
		}
		if len(cur) >= width {
			lines, cur = append(lines, cur), nil
		}
	}
	if len(cur) > 0 {
		lines = append(lines, cur)
	}
	for i, l := range lines {
		if l[0] == '.' {
			lines[i] = append([]byte{'.'}, l...)
		}
	}
	return lines
}

// AnswerLen is the number of bytes the server compresses for articles first..last: the
// lines, plus ".\r\n" with terminator.
func (g *Group) AnswerLen(cmd string, first, last int, terminator bool) int {
	n := 0
	for i := first; i <= last; i++ {
		n += len(g.Line(cmd, i)) + 2
	}
	if terminator {
		n += 3
	}
	return n
}

// Find4K returns a range inside first..last whose compressed answer hits the 4 KiB fault,
// with a length of at least minLen bytes.
func (g *Group) Find4K(cmd string, first, last int, terminator bool, minLen int) (int, int, bool) {
	pre := []int{0}
	for i := first; i <= last; i++ {
		pre = append(pre, pre[len(pre)-1]+len(g.Line(cmd, i))+2)
	}
	extra := 0
	if terminator {
		extra = 3
	}
	for i := 0; i < len(pre)-1; i++ {
		for j := i; j < len(pre)-1; j++ {
			if l := pre[j+1] - pre[i] + extra; l >= minLen && l%4096 == 0 {
				return first + i, first + j, true
			}
		}
	}
	return 0, 0, false
}
