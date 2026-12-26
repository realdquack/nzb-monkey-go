package search

import (
	"context"
	"sync"
	"time"

	"github.com/Tensai75/nzb-monkey-go/internal/nntp"
	"github.com/Tensai75/nzb-monkey-go/internal/pool"
)

// drainTime: how long a request nobody waits for any more may go on reading its answer.
const drainTime = 2 * time.Second

// PoolHeader is a FetchFunc reading a header field through the pool.
func PoolHeader(p *pool.Pool, group, name string, stall time.Duration) FetchFunc {
	return poolFetch(p, group, stall, func(ctx context.Context, c *nntp.Conn, first, last int, line func(int, []byte) error) error {
		return c.Header(ctx, name, first, last, line)
	})
}

// PoolOverview is PoolHeader for XOVER: line gets whole overview lines.
func PoolOverview(p *pool.Pool, group string, stall time.Duration) FetchFunc {
	return poolFetch(p, group, stall, func(ctx context.Context, c *nntp.Conn, first, last int, line func(int, []byte) error) error {
		return c.Overview(ctx, first, last, line)
	})
}

// poolFetch uses one connection per request and aborts it when it receives nothing for
// stall.
//
// When ctx is cancelled the caller gets control back at once, but the connection is not
// cut: it reads the rest of its answer (usually some 10 KB) in the background and goes back
// to the pool. A scan that stops early would otherwise cut every connection just when the
// overviews are to be read: each new one costs several round trips, and the server still
// counts the old ones for a few seconds. Only an answer that takes longer than drainTime
// is cut.
func poolFetch(p *pool.Pool, group string, stall time.Duration, read func(context.Context, *nntp.Conn, int, int, func(int, []byte) error) error) FetchFunc {
	return func(ctx context.Context, first, last int, line func(int, []byte)) error {
		c, err := p.Get(ctx, group)
		if err != nil {
			return err
		}
		rctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		var mu sync.Mutex // line is never called after the function has returned
		left := false
		done := make(chan error, 1)
		go func() {
			defer cancel()
			stop := pool.Watch(c, stall)
			err := read(rctx, c, first, last, func(n int, v []byte) error {
				mu.Lock()
				defer mu.Unlock()
				if !left {
					line(n, v)
				}
				return nil
			})
			stop()
			p.Put(c) // discards it if it can't be used again
			done <- err
		}()
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			mu.Lock()
			left = true
			mu.Unlock()
			time.AfterFunc(drainTime, cancel)
			return ctx.Err()
		}
	}
}
