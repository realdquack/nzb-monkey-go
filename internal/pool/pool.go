package pool

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/Tensai75/nzb-monkey-go/internal/nntp"
)

// ErrClosed is returned by Get after Close.
var ErrClosed = errors.New("pool: closed")

// Config for a Pool. Zero durations take the defaults.
type Config struct {
	NNTP     nntp.Config
	MaxConns int // connections the plan allows; default 1
	// CheckAfter: an idle connection unused for longer is checked with DATE before it is
	// handed out (servers drop idle connections). Default 5 s.
	CheckAfter time.Duration
	// IdleClose: idle connections unused for longer are closed. Default 60 s.
	IdleClose time.Duration
	// RefusedWait: after the server refused a connection (502/482, e.g. because another
	// program uses some of the plan's connections), at most the connections open at that
	// moment are used, until this time has passed. Default 30 s.
	RefusedWait time.Duration
	// AbortGrace: a connection cut in the middle of an answer still counts on the server
	// for a moment (measured: up to 2 s). Its place stays taken for this long, so that a
	// new connection is not refused at once. 0 = given free at once.
	AbortGrace time.Duration
}

// Stats are counters for logs and tests.
type Stats struct {
	Open, Idle, Limit         int
	Dials, Refused, Discarded int
	Pings                     int
	// Lowest: the fewest connections the server allowed after a refusal (0 = no refusal)
	Lowest int
	// Settling: refusals shortly after own cut connections, which the server still
	// counted; they are not in Refused and Lowest.
	Settling int
}

// Pool hands out logged-in connections, at most MaxConns at a time, and lowers that limit
// for a while when the server refuses connections.
type Pool struct {
	cfg     Config
	mu      sync.Mutex
	idle    []idleConn
	open    int // handed out + idle + being dialled
	limit   int // current limit, MaxConns or lower after a refusal
	raiseAt time.Time
	lastCut time.Time     // last Discard: the server may still count that connection
	changed chan struct{} // closed and replaced whenever open, idle or limit change
	closed  bool
	stats   Stats
	worked  bool // a connection was opened successfully at least once
	stop    chan struct{}
	done    chan struct{}
}

type idleConn struct {
	c     *nntp.Conn
	since time.Time
}

// New creates a pool; connections are dialled on demand.
func New(cfg Config) *Pool {
	if cfg.MaxConns < 1 {
		cfg.MaxConns = 1
	}
	if cfg.CheckAfter == 0 {
		cfg.CheckAfter = 5 * time.Second
	}
	if cfg.IdleClose == 0 {
		cfg.IdleClose = 60 * time.Second
	}
	if cfg.RefusedWait == 0 {
		cfg.RefusedWait = 30 * time.Second
	}
	p := &Pool{cfg: cfg, limit: cfg.MaxConns, changed: make(chan struct{}), stop: make(chan struct{}), done: make(chan struct{})}
	go p.janitor()
	return p
}

const (
	// settleTime: a refusal this soon after an own cut connection counts as Settling.
	settleTime = 10 * time.Second
	// refusedMax: with no connection of ours open, refusals are waited out this long.
	refusedMax = 60 * time.Second
	// dialTries, dialPause: a connection that cannot be opened (a short network failure)
	// is tried again before Get gives up.
	dialTries = 3
	dialPause = time.Second
)

// signal wakes every waiting Get; the caller holds mu.
func (p *Pool) signal() {
	close(p.changed)
	p.changed = make(chan struct{})
}

// Get returns a connection with group selected (none if group is ""). It waits while all
// allowed connections are in use. Give the connection back with Put, or Discard it.
func (p *Pool) Get(ctx context.Context, group string) (*nntp.Conn, error) {
	start, failed := time.Now(), 0
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, ErrClosed
		}
		if !p.raiseAt.IsZero() && time.Now().After(p.raiseAt) {
			p.limit, p.raiseAt = p.cfg.MaxConns, time.Time{}
		}
		if ic, ok := p.takeIdle(group); ok {
			p.mu.Unlock()
			if c, err := p.prepare(ic, group); err == nil {
				return c, nil
			} else if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue // that one was dead; try again
		}
		if p.open < p.limit {
			p.open++
			p.stats.Dials++
			p.mu.Unlock()
			c, err := p.dial(ctx, group)
			p.mu.Lock()
			if err == nil {
				p.worked = true
				p.mu.Unlock()
				return c, nil
			}
			p.open--
			// some servers answer a login above the connection limit like a wrong password
			if errors.Is(err, nntp.ErrTooManyConnections) || errors.Is(err, nntp.ErrAuth) && p.worked {
				p.limit = max(1, p.open)
				wait := p.cfg.RefusedWait
				if !p.lastCut.IsZero() && time.Since(p.lastCut) < settleTime {
					// most likely our own cut connections, still counted: try again soon
					p.stats.Settling++
					wait = max(p.cfg.AbortGrace, time.Second)
				} else {
					p.stats.Refused++
					if p.stats.Lowest == 0 || p.limit < p.stats.Lowest {
						p.stats.Lowest = p.limit
					}
				}
				p.raiseAt = time.Now().Add(wait)
				none := p.open == 0
				p.signal()
				p.mu.Unlock()
				if none && time.Since(start) > refusedMax {
					return nil, err
				}
				if none { // nothing of ours is open: wait a little before trying again
					if err := sleep(ctx, time.Second); err != nil {
						return nil, err
					}
				}
				continue
			}
			p.signal()
			p.mu.Unlock()
			var ne net.Error
			if failed++; failed < dialTries && ctx.Err() == nil && (errors.As(err, &ne) || errors.Is(err, nntp.ErrBroken) || errors.Is(err, io.EOF)) {
				if err := sleep(ctx, dialPause); err != nil {
					return nil, err
				}
				continue
			}
			return nil, err
		}
		wait := p.changed
		p.mu.Unlock()
		select {
		case <-wait:
		case <-time.After(time.Second): // the limit may be raised again
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// takeIdle takes an idle connection, preferring one in group (newest first). Holds mu.
func (p *Pool) takeIdle(group string) (idleConn, bool) {
	if len(p.idle) == 0 {
		return idleConn{}, false
	}
	at := len(p.idle) - 1
	for i := len(p.idle) - 1; i >= 0; i-- {
		if p.idle[i].c.CurrentGroup() == group {
			at = i
			break
		}
	}
	ic := p.idle[at]
	p.idle = append(p.idle[:at], p.idle[at+1:]...)
	return ic, true
}

// prepare checks a long idle connection and selects the group; a failing one is discarded.
func (p *Pool) prepare(ic idleConn, group string) (*nntp.Conn, error) {
	c := ic.c
	if !c.Usable() { // aborted after it was given back
		p.Discard(c)
		return nil, nntp.ErrAborted
	}
	if time.Since(ic.since) > p.cfg.CheckAfter {
		p.mu.Lock()
		p.stats.Pings++
		p.mu.Unlock()
		if _, err := c.Date(); err != nil {
			p.Discard(c)
			return nil, err
		}
	}
	if group != "" && c.CurrentGroup() != group {
		if _, err := c.Group(group); err != nil {
			if c.Usable() {
				p.Put(c)
			} else {
				p.Discard(c)
			}
			return nil, err
		}
	}
	return c, nil
}

func (p *Pool) dial(ctx context.Context, group string) (*nntp.Conn, error) {
	c, err := nntp.Dial(ctx, p.cfg.NNTP)
	if err != nil {
		return nil, err
	}
	if group != "" {
		if _, err := c.Group(group); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// Put gives a connection back; an unusable one is discarded.
func (p *Pool) Put(c *nntp.Conn) {
	if !c.Usable() {
		p.Discard(c)
		return
	}
	p.mu.Lock()
	if p.closed || p.open > p.limit { // over the lowered limit: give it back to the server
		p.open--
		p.signal()
		p.mu.Unlock()
		c.Close()
		return
	}
	p.idle = append(p.idle, idleConn{c, time.Now()})
	p.signal()
	p.mu.Unlock()
}

// Discard closes a connection that must not be reused (aborted, broken, out of sync).
// Its place is given free after AbortGrace.
func (p *Pool) Discard(c *nntp.Conn) {
	c.Abort()
	p.mu.Lock()
	p.stats.Discarded++
	p.lastCut = time.Now()
	p.mu.Unlock()
	if p.cfg.AbortGrace > 0 {
		time.AfterFunc(p.cfg.AbortGrace, p.release)
		return
	}
	p.release()
}

func (p *Pool) release() {
	p.mu.Lock()
	p.open--
	p.signal()
	p.mu.Unlock()
}

// Stats returns a snapshot of the counters.
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.stats
	s.Open, s.Idle, s.Limit = p.open, len(p.idle), p.limit
	return s
}

// Close closes the idle connections; connections still in use are closed when they are
// given back.
func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.open -= len(idle)
	p.signal()
	p.mu.Unlock()
	close(p.stop)
	<-p.done
	for _, ic := range idle {
		ic.c.Close()
	}
}

// janitor closes connections that were idle too long.
func (p *Pool) janitor() {
	defer close(p.done)
	t := time.NewTicker(max(p.cfg.IdleClose/4, 10*time.Millisecond))
	defer t.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-t.C:
		}
		var old []*nntp.Conn
		p.mu.Lock()
		keep := p.idle[:0]
		for _, ic := range p.idle {
			if time.Since(ic.since) > p.cfg.IdleClose {
				old = append(old, ic.c)
				p.open--
			} else {
				keep = append(keep, ic)
			}
		}
		p.idle = keep
		if len(old) > 0 {
			p.signal()
		}
		p.mu.Unlock()
		for _, c := range old {
			c.Close()
		}
	}
}

// Watch aborts c when no data has arrived for stall while a request runs; call the
// returned function when the request is done. The silence is counted from the later of
// the call and the last data. After stop returns, the watch can no longer abort c.
func Watch(c *nntp.Conn, stall time.Duration) (stop func()) {
	start := time.Now()
	quit := make(chan struct{})
	exited := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(exited)
		t := time.NewTicker(max(stall/8, 5*time.Millisecond))
		defer t.Stop()
		for {
			select {
			case <-quit:
				return
			case <-t.C:
				last := c.LastData()
				if last.Before(start) {
					last = start
				}
				if time.Since(last) > stall {
					c.Abort()
					return
				}
			}
		}
	}()
	return func() {
		once.Do(func() { close(quit) })
		<-exited
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
