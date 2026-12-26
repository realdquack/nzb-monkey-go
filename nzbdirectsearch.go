package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tensai75/fslock"
	progressbar "github.com/schollz/progressbar/v3"

	"github.com/Tensai75/nzb-monkey-go/internal/index"
	"github.com/Tensai75/nzb-monkey-go/internal/nntp"
	"github.com/Tensai75/nzb-monkey-go/internal/pool"
	headersearch "github.com/Tensai75/nzb-monkey-go/internal/search"
)

func nzbdirectsearch(engine SearchEngine, name string) error {

	if len(results) > 0 && conf.Directsearch.Skip {
		Log.Info("Results already available. Skipping search based on config settings.")
		return nil
	}

	// validate config and arguments
	ds := conf.Directsearch
	if ds.Username == "" || ds.Password == "" {
		return errors.New("no or incomplete credentials for usenet server")
	}
	if len(args.Groups) == 0 {
		return errors.New("no groups provided")
	}
	if args.UnixDate == 0 {
		return errors.New("no date provided")
	}
	if ds.Connections <= 0 {
		ds.Connections = 20
	}
	if ds.Hours <= 0 {
		ds.Hours = 12
	}

	// set the time window; the search starts at the date and goes outward from there
	date := time.Unix(args.UnixDate, 0)
	from := date.Add(-time.Duration(ds.Hours) * time.Hour)
	to := date.Add(time.Duration(max(ds.ForwardHours, 0)) * time.Hour)
	center := date
	if !args.IsTimestamp { // some time that day
		to = to.Add(24 * time.Hour)
		center = date.Add(12 * time.Hour)
	}

	// acquire lock if configured to allow only one instance of the direct search
	if ds.OneInstanceOnly {
		lock, err := acquireLock()
		if err != nil {
			return fmt.Errorf("failed to acquire lock: %v", err)
		}
		defer lock.Unlock()
	}

	// cancelled when the search is aborted
	ctx, cancel := context.WithCancel(searchCtx)
	defer cancel()

	var received atomic.Int64
	connections := pool.New(pool.Config{
		MaxConns:    ds.Connections,
		RefusedWait: 10 * time.Second,
		AbortGrace:  3 * time.Second,
		NNTP: nntp.Config{
			Addr:      net.JoinHostPort(ds.Host, strconv.Itoa(ds.Port)),
			TLS:       ds.SSL,
			TLSConfig: &tls.Config{InsecureSkipVerify: true}, // as before: many providers use certificates for another name
			User:      ds.Username,
			Pass:      ds.Password,
			Compress:  ds.Compression,
			Received:  &received,
		},
	})
	defer connections.Close()

	display := &searchDisplay{}
	req := headersearch.FindRequest{
		Header:           args.Header,
		From:             from,
		To:               to,
		Center:           center,
		Workers:          ds.Connections,
		StopWhenComplete: ds.StopWhenComplete,
		Probing:          true,
		Log:              func(s string) { display.finish(); Log.Info("%s", s) },
		Detail:           func(s string) { Log.Debug("Direct search: %s", s) },
		Events:           display.events(),
	}
	if ds.Cache {
		if dir, err := os.UserCacheDir(); err != nil {
			Log.Debug("Direct search: no cache: %v", err)
		} else {
			dir = filepath.Join(dir, "nzb-monkey-go")
			dates := index.NewDateCache(filepath.Join(dir, "dates"), ds.Host)
			dates.Err = func(err error) { Log.Debug("Direct search: date cache not saved: %v", err) }
			req.Dates = dates
			req.Index = index.NewHeaderIndex(filepath.Join(dir, "headers"), ds.Host, ds.CacheMaxMB)
		}
	}

	var groups []string
	for _, group := range args.Groups {
		if group != "" && !slices.Contains(groups, group) {
			groups = append(groups, group)
		}
	}
	const layout = "02.01.2006 15:04 MST"
	Log.Info("Searching from %s to %s in %s", from.Format(layout), to.Format(layout), strings.Join(groups, ", "))

	// all groups in one search, or, with first_group_only, the first one that can be searched
	batches := [][]string{groups}
	if ds.FirstGroupOnly {
		batches = nil
		for _, group := range groups {
			batches = append(batches, []string{group})
		}
	}
	for i, batch := range batches {
		start := time.Now()
		received.Store(0)
		req.Groups = batch
		res, err := headersearch.Find(ctx, connections, req)
		display.finish()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		searched := false
		scanned := 0
		for _, g := range res.Groups {
			s := g.Result.Subjects
			scanned += s.Lines
			if g.Err != nil {
				Log.Error("Group '%s': %v", g.Plan.Group, g.Err)
				continue
			}
			searched = true
			if missing := s.FailedArticles + g.Result.Overviews.FailedArticles; missing > 0 {
				Log.Warn("%s messages in '%s' could not be read from the server; the result may be incomplete",
					formatNumber(missing), g.Plan.Group)
			}
		}
		if err != nil {
			return err
		}
		Log.Info("Search completed in %s: %s messages scanned, %.1f MB received",
			time.Since(start).Round(100*time.Millisecond), formatNumber(scanned), float64(received.Load())/1e6)
		if s := connections.Stats(); s.Refused > 0 {
			Log.Warn("The server allowed only %d of the %d configured connections; another program may be using the account",
				s.Lowest, ds.Connections)
		}
		for _, nzb := range res.NZBs {
			processResult(nzb, name)
		}
		if searched && i < len(batches)-1 {
			Log.Info("Skipping other groups based on config settings.")
		}
		if searched {
			break
		}
	}
	return nil
}

// searchDisplay shows a running direct search as a progress bar and in the web interface.
type searchDisplay struct {
	mu   sync.Mutex
	bar  *progressbar.ProgressBar
	read int64
	desc string
}

func (d *searchDisplay) events() headersearch.Events {
	return headersearch.Events{
		Lookup: func() { progress.startPhase("Looking up the search window", 0) },
		Scan: func(group string, size int) {
			d.finish()
			progress.setGroup(group)
			progress.startPhase("Scanning messages", int64(size))
			options := []progressbar.Option{
				progressbar.OptionSetDescription("   Scanning ... "),
				progressbar.OptionSetRenderBlankState(true),
				progressbar.OptionThrottle(time.Millisecond * 100),
				progressbar.OptionShowElapsedTimeOnFinish(),
				progressbar.OptionUseANSICodes(conf.Directsearch.UseANSICodes),
			}
			if conf.Directsearch.ShowCounter {
				options = append(options, progressbar.OptionShowCount())
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			d.read, d.desc = 0, ""
			d.bar = progressbar.NewOptions64(int64(size), options...)
		},
		Read: func(n int) {
			progress.add(int64(n))
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.bar != nil {
				d.read += int64(n)
				d.bar.Add(n)
			}
		},
		Hits: func(p headersearch.Progress) {
			desc := "   Collecting ... "
			if p.TotalFiles > 0 {
				desc = fmt.Sprintf("   Collecting: %d/%d files ... ", p.Files, p.TotalFiles)
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.bar != nil && desc != d.desc {
				d.desc = desc
				d.bar.Describe(desc)
			}
		},
		Overviews: func(hits int) {
			d.finish()
			progress.startPhase("Downloading headers", 0)
			Log.Info("Post found: downloading the full headers of %s messages ...", formatNumber(hits))
		},
	}
}

// finish ends the progress bar; the scan usually stops long before the end of the range.
func (d *searchDisplay) finish() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.bar == nil {
		return
	}
	d.bar.ChangeMax64(max(d.read, 1))
	d.bar.Finish()
	d.bar = nil
	fmt.Println()
}

// formatNumber formats a number with apostrophes as thousands separators.
func formatNumber(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "'" + s[i:]
	}
	return s
}

func acquireLock() (*fslock.Lock, error) {
	lockFilePath := filepath.Join(tempPath, "directSearch.lock")
	lock := fslock.New(lockFilePath)
	err := lock.TryLock()
	if err == nil {
		return lock, nil
	}
	if !errors.Is(err, fslock.ErrLocked) {
		return nil, err
	}
	Log.Warn("Another instance of the direct search is already running. Waiting for lock to be released...")
	err = lock.Lock()
	if err != nil {
		return nil, err
	}
	return lock, nil
}
