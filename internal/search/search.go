package search

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/Tensai75/nzbparser"

	"github.com/Tensai75/nzb-monkey-go/internal/match"
	"github.com/Tensai75/nzb-monkey-go/internal/nzbbuild"
	"github.com/Tensai75/nzb-monkey-go/internal/pool"
)

// Request is one search for a header in a range of one group.
type Request struct {
	Group, Header string
	First, Last   int
	Center        int // article at the date of the post (0 = newest first)
	Workers       int // requests at the same time (the pool's connections)
	// StopWhenComplete ends the subject scan once the hits form a complete post.
	StopWhenComplete bool
	// SettleMargin: with StopWhenComplete, a post whose subjects do not say how many files
	// it has ends the scan once this many articles on both sides of it have been read
	// without finding more of it (0 = read the whole range).
	SettleMargin int
	// Stall: a request that receives nothing for this long is aborted (default 20 s).
	Stall time.Duration
	// ProbeSpacing enables battleship probing with this grid spacing (0 = off).
	ProbeSpacing int
	// Subjects, if set, gets every subject read (for the header index), from several
	// goroutines at the same time.
	Subjects func(num int, subject []byte)
	Events   Events
	// tuning for tests
	scan ScanOptions
}

// Events report a running search, for progress displays. All are optional; they are called
// from several goroutines and must return quickly.
type Events struct {
	Lookup    func()                       // the search window is being looked up
	Scan      func(group string, size int) // the scan of size articles in group starts
	Read      func(n int)                  // n more articles were read
	Hits      func(Progress)               // more of the post was found (a few times a second)
	Overviews func(hits int)               // the full headers of the hits are being read
}

// Progress of the post being collected.
type Progress struct {
	Hits, Files, TotalFiles int // TotalFiles 0 = unknown
	Complete                bool
}

// Result of a search.
type Result struct {
	NZBs           []*nzbparser.Nzb
	Hits           int
	Subjects       ScanStats
	Overviews      ScanStats
	SubjectTime    time.Duration
	OverviewTime   time.Duration
	OverviewRanges int
}

// Overview ranges: a new range starts after a gap of more than overviewGap articles or
// when it would span more than overviewSpan (measured on a large provider: 2,000 is fastest).
const (
	overviewGap  = 1000
	overviewSpan = 2000
)

// Search reads the subjects of the range, outward from Center, until the post is complete
// (or the range is read), then the overview lines of the hits, and builds the NZBs.
func Search(ctx context.Context, p *pool.Pool, req Request) (res Result, err error) {
	if req.Stall <= 0 {
		req.Stall = 20 * time.Second
	}
	m := match.NewMatcher(req.Header)
	var mu sync.Mutex // seen, hits, shown
	seen := match.NewCompleteness()
	hits := map[int]struct{}{}
	var shown time.Time
	o := req.scan
	o.First, o.Last, o.Center, o.Workers = req.First, req.Last, req.Center, req.Workers
	o.Match = m.Match
	o.OnRead = req.Events.Read
	if req.ProbeSpacing > 0 {
		center := req.Center
		if center <= 0 || center > req.Last {
			center = req.Last
		}
		o.Probes, o.ProbeCoarse = ProbeGrid(center, req.First, req.Last, req.ProbeSpacing, 10_000, 20_000)
	}
	if req.StopWhenComplete && req.SettleMargin > 0 {
		o.SettleMargin = req.SettleMargin
		o.Settled = func() bool {
			mu.Lock()
			defer mu.Unlock()
			return seen.Settled()
		}
	}
	t0 := time.Now()
	st, err := Scan(ctx, o, PoolHeader(p, req.Group, "Subject", req.Stall), func(n int, subject []byte, hit bool) bool {
		if req.Subjects != nil {
			req.Subjects(n, subject)
		}
		if !hit {
			return false
		}
		s := match.ParseSubject(string(subject))
		mu.Lock()
		defer mu.Unlock()
		hits[n] = struct{}{}
		seen.Add(s)
		complete := seen.Complete()
		if req.Events.Hits != nil && (complete || time.Since(shown) > 200*time.Millisecond) {
			shown = time.Now()
			f, tf := seen.Progress()
			req.Events.Hits(Progress{Hits: len(hits), Files: f, TotalFiles: tf, Complete: complete})
		}
		return req.StopWhenComplete && complete
	})
	res.Subjects, res.SubjectTime, res.Hits = st, time.Since(t0), len(hits)
	if err != nil || len(hits) == 0 {
		return res, err
	}

	ranges := hitRanges(hits)
	res.OverviewRanges = len(ranges)
	if req.Events.Overviews != nil {
		req.Events.Overviews(len(hits))
	}
	b := nzbbuild.NewBuilder(req.Group, req.Header)
	o = req.scan
	o.Ranges, o.Workers = ranges, req.Workers
	t1 := time.Now()
	res.Overviews, err = Scan(ctx, o, PoolOverview(p, req.Group, req.Stall), func(n int, line []byte, _ bool) bool {
		if _, ok := hits[n]; ok { // no longer written
			b.Add(string(line))
		}
		return false
	})
	res.OverviewTime = time.Since(t1)
	if err != nil {
		return res, err
	}
	res.NZBs = b.NZBs()
	return res, nil
}

// hitRanges groups the hit articles into ranges for the overview requests.
func hitRanges(hits map[int]struct{}) [][2]int {
	nums := make([]int, 0, len(hits))
	for n := range hits {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	var out [][2]int
	lo, prev := nums[0], nums[0]
	for _, n := range nums[1:] {
		if n-prev > overviewGap || n-lo >= overviewSpan {
			out = append(out, [2]int{lo, prev})
			lo = n
		}
		prev = n
	}
	return append(out, [2]int{lo, prev})
}
