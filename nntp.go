package main

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/Tensai75/nntpPool"
)

var (
	pool        nntpPool.ConnectionPool
	maxConn     uint32
	poolLogOnce sync.Once
)

// initNntpPool creates the global connection pool. The connection monitoring stops when ctx is done.
func initNntpPool(ctx context.Context) error {
	var err error

	// the pool's log channels are package globals, so a single reader is enough for all pools
	poolLogOnce.Do(func() {
		go func() {
			for {
				select {
				case v := <-nntpPool.LogChan:
					Log.Debug("NNTPPool%v", v)
				case w := <-nntpPool.WarnChan:
					warning := w.Error()
					if strings.Contains(warning, "502") {
						Log.Debug("NNTPPool%v", warning)
					} else {
						Log.Warn("NNTPPool%v", warning)
					}
				}
			}
		}()
	})

	pool, err = nntpPool.New(&nntpPool.Config{
		Name:                  "",
		Host:                  conf.Directsearch.Host,
		Port:                  uint32(conf.Directsearch.Port),
		SSL:                   conf.Directsearch.SSL,
		SkipSSLCheck:          true,
		User:                  conf.Directsearch.Username,
		Pass:                  conf.Directsearch.Password,
		ConnWaitTime:          time.Duration(10) * time.Second,
		MaxConns:              uint32(conf.Directsearch.Connections),
		IdleTimeout:           30 * time.Second,
		HealthCheck:           true,
		MaxConnErrors:         3,
		MaxTooManyConnsErrors: 0,
	}, 0)
	if err != nil {
		return err
	}

	go func(pool nntpPool.ConnectionPool) {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				used, total := pool.Conns()
				Log.Debug("NNTPPool: %d of %d connections in use", used, total)
				if total > maxConn {
					maxConn = total
				}
			}
		}
	}(pool)

	return nil
}
