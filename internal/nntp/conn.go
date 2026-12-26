package nntp

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Errors a caller acts on.
var (
	// ErrTooManyConnections: the server refused the connection (502/482); wait and retry.
	ErrTooManyConnections = errors.New("nntp: too many connections")
	// ErrAuth: the server rejected the login.
	ErrAuth = errors.New("nntp: authentication failed")
	// ErrNoGroup: the group does not exist.
	ErrNoGroup = errors.New("nntp: no such group")
	// ErrAborted: the connection was aborted (Abort or a cancelled context); discard it.
	ErrAborted = errors.New("nntp: connection aborted")
	// ErrBroken: the connection is out of sync or closed; discard it.
	ErrBroken = errors.New("nntp: connection broken")
)

// ProtocolError is an unexpected status line.
type ProtocolError struct {
	Code int
	Line string
}

func (e *ProtocolError) Error() string { return "nntp: unexpected answer: " + e.Line }

// Config describes how to reach and log in to a server.
type Config struct {
	Addr        string // host:port
	TLS         bool
	ServerName  string // for TLS; empty = host of Addr
	User, Pass  string // empty User = no login
	Compress    bool   // ask for XFEATURE COMPRESS GZIP TERMINATOR
	DialTimeout time.Duration
	// CommandTimeout: the most a simple command (login, GROUP, DATE, STAT) may wait for
	// its answer; a connection that dies meanwhile would else block until the system
	// gives up on it (about 15 minutes on Linux). Default 30 s. Data requests are watched
	// for stalls by the caller instead.
	CommandTimeout time.Duration
	// Received, if set, counts the bytes received by all connections (after TLS).
	Received *atomic.Int64
	// TLSConfig overrides the TLS settings (tests); nil = system roots.
	TLSConfig *tls.Config
}

// Conn is one NNTP connection. It is not safe for concurrent requests, but Abort and
// LastData may be called from any goroutine.
type Conn struct {
	nc         net.Conn
	r          *bufio.Reader
	w          *bufio.Writer
	terminator bool // compression with TERMINATOR is active
	// xzhdr, xzver: the server refused XFEATURE COMPRESS but offers these compressed
	// variants of XHDR and XOVER (see xz.go); they are used instead
	xzhdr, xzver bool
	noXHDR       bool // the server does not know XHDR: header fields are read with XOVER
	received     *atomic.Int64
	group        string
	lastData     atomic.Int64 // unix nanos of the last byte received
	aborted      atomic.Bool
	broken       bool
	closeOnce    sync.Once
	timeout      time.Duration // CommandTimeout
}

// Dial connects, reads the greeting, logs in and switches on compression if asked for and
// offered. A server that refuses compression is used uncompressed.
func Dial(ctx context.Context, cfg Config) (*Conn, error) {
	d := net.Dialer{Timeout: cfg.DialTimeout}
	if d.Timeout == 0 {
		d.Timeout = 30 * time.Second
	}
	nc, err := d.DialContext(ctx, "tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	if cfg.TLS {
		tc := cfg.TLSConfig
		if tc == nil {
			tc = &tls.Config{}
		}
		tc = tc.Clone()
		if tc.ServerName == "" {
			tc.ServerName = cfg.ServerName
			if tc.ServerName == "" {
				tc.ServerName, _, _ = net.SplitHostPort(cfg.Addr)
			}
		}
		tlsConn := tls.Client(nc, tc)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, err
		}
		nc = tlsConn
	}
	c := &Conn{nc: nc, w: bufio.NewWriterSize(nc, 4096), timeout: cfg.CommandTimeout, received: cfg.Received}
	if c.timeout <= 0 {
		c.timeout = 30 * time.Second
	}
	c.r = bufio.NewReaderSize(&dataReader{c: c}, 64*1024)
	c.lastData.Store(time.Now().UnixNano())
	stop := context.AfterFunc(ctx, c.Abort)
	defer stop()
	c.nc.SetDeadline(time.Now().Add(c.timeout))
	err = c.handshake(cfg)
	c.nc.SetDeadline(time.Time{})
	if err != nil {
		c.nc.Close()
		if c.aborted.Load() {
			return nil, ErrAborted
		}
		return nil, err
	}
	return c, nil
}

func (c *Conn) handshake(cfg Config) error {
	code, line, err := c.status()
	if err != nil {
		return err
	}
	switch code {
	case 200, 201:
	case 502, 482:
		return fmt.Errorf("%w: %s", ErrTooManyConnections, line)
	default:
		return &ProtocolError{code, line}
	}
	if cfg.User != "" {
		code, line, err = c.cmd("AUTHINFO USER " + cfg.User)
		if err != nil {
			return err
		}
		if code == 381 {
			code, line, err = c.cmd("AUTHINFO PASS " + cfg.Pass)
			if err != nil {
				return err
			}
		}
		switch code {
		case 281:
		case 481:
			return fmt.Errorf("%w: %s", ErrAuth, line)
		case 502, 482:
			return fmt.Errorf("%w: %s", ErrTooManyConnections, line)
		default:
			return &ProtocolError{code, line}
		}
	}
	if cfg.Compress {
		code, _, err = c.cmd("XFEATURE COMPRESS GZIP TERMINATOR")
		if err != nil {
			return err
		}
		c.terminator = code == 290
		if !c.terminator {
			if err := c.xzCapabilities(); err != nil {
				return err
			}
		}
	}
	return nil
}

// dataReader feeds the bufio.Reader from the network and notes when data arrived.
type dataReader struct{ c *Conn }

func (d *dataReader) Read(p []byte) (int, error) {
	n, err := d.c.nc.Read(p)
	if n > 0 {
		d.c.lastData.Store(time.Now().UnixNano())
		if d.c.received != nil {
			d.c.received.Add(int64(n))
		}
	}
	return n, err
}

// Compressed reports whether answers are compressed.
func (c *Conn) Compressed() bool { return c.terminator || c.xzhdr || c.xzver }

// LastData is when the last byte arrived; a caller aborts a connection that has been
// silent too long during a request.
func (c *Conn) LastData() time.Time { return time.Unix(0, c.lastData.Load()) }

// Abort closes the connection at once, also while another goroutine reads from it; that
// read then fails with ErrAborted. The connection cannot be used again.
func (c *Conn) Abort() {
	c.aborted.Store(true)
	c.closeOnce.Do(func() { c.nc.Close() })
}

// Close says goodbye and closes the connection.
func (c *Conn) Close() error {
	if !c.aborted.Load() && !c.broken {
		c.nc.SetDeadline(time.Now().Add(2 * time.Second))
		c.cmd("QUIT")
	}
	var err error
	c.closeOnce.Do(func() { err = c.nc.Close() })
	return err
}

// Usable reports whether further requests may be sent.
func (c *Conn) Usable() bool { return !c.aborted.Load() && !c.broken }

func (c *Conn) fail(err error) error {
	if c.aborted.Load() {
		return ErrAborted
	}
	c.broken = true
	if errors.Is(err, ErrBroken) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrBroken, err)
}

func (c *Conn) status() (int, string, error) {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return 0, "", c.fail(err)
	}
	line = strings.TrimRight(line, "\r\n")
	if len(line) < 3 {
		return 0, line, c.fail(fmt.Errorf("short status %q", line))
	}
	code, err := strconv.Atoi(line[:3])
	if err != nil {
		return 0, line, c.fail(fmt.Errorf("bad status %q", line))
	}
	return code, line, nil
}

func (c *Conn) send(cmds ...string) error {
	if !c.Usable() {
		if c.aborted.Load() {
			return ErrAborted
		}
		return ErrBroken
	}
	for _, s := range cmds {
		if strings.ContainsAny(s, "\r\n") { // a group name from a link must not smuggle in commands
			return errors.New("nntp: line break in a command")
		}
	}
	for _, s := range cmds {
		c.w.WriteString(s)
		c.w.WriteString("\r\n")
	}
	if err := c.w.Flush(); err != nil {
		return c.fail(err)
	}
	return nil
}

func (c *Conn) cmd(s string) (int, string, error) {
	c.nc.SetDeadline(time.Now().Add(c.timeout))
	defer c.nc.SetDeadline(time.Time{})
	if err := c.send(s); err != nil {
		return 0, "", err
	}
	return c.status()
}

// GroupInfo is the answer to GROUP.
type GroupInfo struct {
	Name        string
	Count       int
	First, Last int
}

// Group selects a group.
func (c *Conn) Group(name string) (GroupInfo, error) {
	code, line, err := c.cmd("GROUP " + name)
	if err != nil {
		return GroupInfo{}, err
	}
	switch code {
	case 211:
	case 411:
		return GroupInfo{}, ErrNoGroup
	default:
		return GroupInfo{}, &ProtocolError{code, line}
	}
	f := strings.Fields(line)
	if len(f) < 5 {
		return GroupInfo{}, &ProtocolError{code, line}
	}
	g := GroupInfo{Name: f[4]}
	g.Count, _ = strconv.Atoi(f[1])
	g.First, _ = strconv.Atoi(f[2])
	g.Last, _ = strconv.Atoi(f[3])
	c.group = name
	return g, nil
}

// CurrentGroup is the group selected last ("" = none).
func (c *Conn) CurrentGroup() string { return c.group }

// Date asks the server for its time (also a cheap check that the connection works).
func (c *Conn) Date() (time.Time, error) {
	code, line, err := c.cmd("DATE")
	if err != nil {
		return time.Time{}, err
	}
	if code != 111 || len(line) < 18 {
		return time.Time{}, &ProtocolError{code, line}
	}
	return time.Parse("20060102150405", line[4:18])
}
