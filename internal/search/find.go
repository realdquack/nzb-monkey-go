package search

// Find: the search over all groups of a link.
//
//  0. The date windows of all groups are looked up at once, in the background.
//  1. Header index: groups where the header was seen before come first. The remembered
//     position is checked by reading the articles around it; if the post is not there, the
//     group is searched normally. If it is, the group's time window is searched starting
//     there, or, when the position lies outside it, IndexWindow articles on each side.
//  2. The other groups are searched smallest window first (crossposts are the same
//     articles, so the smallest group finds a complete post soonest). The order comes from
//     the date cache if it covers every group, so the search starts without waiting for
//     the lookups of the larger groups.
//  3. A post found incomplete narrows the search in the next groups to its time span.
//  4. With StopWhenComplete, the first complete post ends the search.

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tensai75/nzbparser"

	"github.com/Tensai75/nzb-monkey-go/internal/match"
	"github.com/Tensai75/nzb-monkey-go/internal/nzbbuild"
	"github.com/Tensai75/nzb-monkey-go/internal/pool"
)

// HeaderIndex is where the search remembers and finds post names.
type HeaderIndex interface {
	// Lookup returns the articles where the header was seen in the group, ascending.
	Lookup(group, header string) []int
	// Collect returns a function recording every subject a scan reads, and one storing
	// them when the scan is over.
	Collect(group string) (add func(num int, subject []byte), flush func() error)
}

// FindRequest is a search for a header in the groups of a link.
type FindRequest struct {
	Header string
	Groups []string
	// From..To is the search window, Center the time the post was most likely made.
	From, To, Center time.Time
	Workers          int
	StopWhenComplete bool
	Probing          bool        // battleship probing in large windows
	Dates            DateCache   // optional
	Index            HeaderIndex // optional
	// IndexWindow: articles searched on each side of a position from the header index
	// (default 3,000,000).
	IndexWindow int
	// DateMinSpan: the precision of the window edges in articles (default 50,000; small
	// test groups need less)
	DateMinSpan int
	// Log, if set, gets progress messages.
	Log func(string)
	// Detail, if set, gets details for a debug log (scan statistics)
	Detail func(string)
	Events Events
	// tuning for tests
	scan ScanOptions
	// set by Find for the date lookups: bounds of each window as it narrows, and a lower
	// number of probes once a search runs
	dateWindow func(group string, min, max int)
	dateCap    *atomic.Int32
	dateLate   *sync.WaitGroup // Find waits for late date probes (see DateOptions.Late)
}

// Plan is the search range of one group.
type Plan struct {
	Group       string
	First, Last int
	Center      int
	Rate        float64 // articles per second in the window (0 = unknown)
	FromIndex   bool
	err         error
	lazy        bool // not planned yet
}

// Size is the number of articles in the plan.
func (p *Plan) Size() int { return max(0, p.Last-p.First+1) }

// GroupResult is the search in one group.
type GroupResult struct {
	Plan   Plan
	Result Result
	Err    error
}

// FindResult is the whole search.
type FindResult struct {
	Groups   []GroupResult
	NZBs     []*nzbparser.Nzb // every post found, in the order found
	Complete bool             // one of them is complete
}

const (
	narrowMargin = time.Hour // around the file dates of a post found incomplete
	// settleMin: articles read around a post without file counters before it counts as
	// whole (at least; else an hour of the group's volume)
	settleMin          = 250_000
	probeMinRange      = 250_000
	probeSecondsOfPost = 300 // grid spacing: ~5 minutes of the group's volume
	probeMinSpacing    = 20_000
	// the window edges need no more precision: another lookup round (1-5 s on old
	// articles) costs more than reading up to 50,000 articles more (about 0.3 s)
	dateTolerance = 15 * time.Minute
	dateMinSpan   = 50_000
	// indexCheck: articles read on each side of a remembered position to confirm it
	indexCheck      = 25_000
	indexCheckChunk = 5_000
)

// Find searches the groups of req.
func Find(ctx context.Context, p *pool.Pool, req FindRequest) (FindResult, error) {
	var out FindResult
	logf := func(format string, a ...any) {
		if req.Log != nil {
			req.Log(fmt.Sprintf(format, a...))
		}
	}
	if req.DateMinSpan <= 0 {
		req.DateMinSpan = dateMinSpan
	}
	if req.IndexWindow <= 0 {
		req.IndexWindow = 3_000_000
	}
	n := len(req.Groups)
	ranges, rangeErrs := make([][2]int, n), make([]error, n)
	if req.Events.Lookup != nil {
		req.Events.Lookup()
	}
	var gwg sync.WaitGroup
	for i, g := range req.Groups {
		gwg.Go(func() { ranges[i], rangeErrs[i] = groupRange(ctx, p, g) })
	}
	gwg.Wait()
	infoFor := func(g string) ([2]int, error) {
		for i := range req.Groups {
			if req.Groups[i] == g {
				return ranges[i], rangeErrs[i]
			}
		}
		return [2]int{}, fmt.Errorf("unknown group %s", g)
	}
	remembered := indexPositions(req)

	// the date windows of all groups are looked up at once, in the background; with an
	// index hit to check first they get fewer connections
	bctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	// While a search may already run (an index position to check, or an order from the
	// cache), all lookups together get a quarter of the connections; else all of them.
	dreq := req
	all := make([]int, n)
	for i := range all {
		all[i] = i
	}
	if _, cached := cacheSizes(req, ranges, all); len(remembered) > 0 || cached {
		dreq.Workers = max(2, req.Workers/4/n)
	}
	// what the lookups know so far: the smallest each window can still be
	var bmu sync.Mutex
	lower := map[string]int{}
	changed := make(chan struct{}, 1)
	signal := func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	dreq.dateWindow = func(g string, mn, _ int) {
		bmu.Lock()
		lower[g] = mn
		bmu.Unlock()
		signal()
	}
	dcap := &atomic.Int32{}
	dreq.dateCap = dcap
	dreq.dateLate = &wg // the lookups run inside wg, so Add never races with Wait
	plans := make([]*Plan, n)
	ready := make([]chan struct{}, n)
	for i, g := range req.Groups {
		ready[i] = make(chan struct{})
		if rangeErrs[i] != nil {
			plans[i] = &Plan{Group: g, err: rangeErrs[i]}
			close(ready[i])
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer signal()
			defer close(ready[i])
			r := ranges[i]
			pl := planGroup(bctx, p, dreq, g, req.From, req.To, req.Center, func(string) ([2]int, error) { return r, nil })
			plans[i] = &pl
		}()
	}
	planOf := func(i int) (*Plan, error) {
		select {
		case <-ready[i]:
			return plans[i], nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	var postSpan []time.Time
	searched := make([]bool, n)
	// run searches one plan; done reports that the whole search is over
	run := func(plan Plan, last bool) (gr GroupResult, done bool) {
		gr = GroupResult{Plan: plan}
		// lookups still running yield to the search while it runs: together a quarter of
		// the connections, at least 4 each
		pending := 0
		for j := range ready {
			select {
			case <-ready[j]:
			default:
				pending++
			}
		}
		dcap.Store(int32(max(4, req.Workers/4/max(1, pending))))
		defer dcap.Store(0)
		logf("Searching %s: articles %d to %d (%d), starting at %d", plan.Group, plan.First, plan.Last, plan.Size(), plan.Center)
		sreq := Request{Group: plan.Group, Header: req.Header, First: plan.First, Last: plan.Last,
			Center: plan.Center, Workers: req.Workers, StopWhenComplete: req.StopWhenComplete, Events: req.Events, scan: req.scan}
		sreq.SettleMargin = max(int(plan.Rate*narrowMargin.Seconds()), settleMin)
		if req.Events.Scan != nil {
			req.Events.Scan(plan.Group, plan.Size())
		}
		if req.Probing && req.Workers >= 8 && plan.Size() >= probeMinRange && plan.Rate > 0 {
			sreq.ProbeSpacing = max(int(plan.Rate*probeSecondsOfPost), probeMinSpacing)
		}
		var flush func() error
		if req.Index != nil {
			sreq.Subjects, flush = req.Index.Collect(plan.Group)
		}
		t0 := time.Now()
		gr.Result, gr.Err = Search(ctx, p, sreq)
		if req.Detail != nil {
			r, s := gr.Result, gr.Result.Subjects
			req.Detail(fmt.Sprintf("%s: %s, err %v; subjects %d in %s (chunks %d, done %d, failed %d, split %d, "+
				"failed articles %d, requests %d, hedged %d, probes %d, probe hit %d after %s, stopped %v); "+
				"hits %d, overviews %d lines in %d ranges, %s, failed chunks %d",
				plan.Group, time.Since(t0).Round(time.Millisecond), gr.Err, s.Lines, r.SubjectTime.Round(time.Millisecond),
				s.Chunks, s.ChunksDone, s.ChunksFailed, s.Split, s.FailedArticles, s.Copies, s.Hedges, s.Probes,
				s.ProbeHit, s.ProbeHitAfter.Round(time.Millisecond), s.Stopped,
				r.Hits, r.Overviews.Lines, r.OverviewRanges, r.OverviewTime.Round(time.Millisecond), r.Overviews.ChunksFailed))
		}
		if flush != nil {
			if err := flush(); err != nil {
				logf("Header index: %v", err)
			}
		}
		out.Groups = append(out.Groups, gr)
		if gr.Err != nil {
			return gr, false
		}
		if len(gr.Result.NZBs) == 0 {
			logf("No result in %s", plan.Group)
			return gr, false
		}
		complete := false
		for _, nz := range gr.Result.NZBs {
			out.NZBs = append(out.NZBs, nz)
			complete = complete || nzbbuild.Complete(nz)
		}
		out.Complete = out.Complete || complete
		if complete && req.StopWhenComplete {
			if !last {
				logf("Complete post found in %s: skipping the remaining groups", plan.Group)
			}
			return gr, true
		}
		if !complete && postSpan == nil {
			postSpan = dateSpan(gr.Result.NZBs)
		}
		return gr, false
	}

	// 1. groups where the header index remembers the post: confirm it there first, the
	// smallest time window first (as in 2.; the cache estimates it, unknown ones go last)
	var byIndex []int
	for i, g := range req.Groups {
		if _, ok := remembered[g]; ok && rangeErrs[i] == nil {
			byIndex = append(byIndex, i)
		}
	}
	idxSize := func(i int) int {
		if w, ok := cacheWindow(req, req.Groups[i], ranges[i]); ok {
			return w[1] - w[0] + 1
		}
		return math.MaxInt
	}
	sort.SliceStable(byIndex, func(a, b int) bool { return idxSize(byIndex[a]) < idxSize(byIndex[b]) })
	for _, i := range byIndex {
		g, art := req.Groups[i], remembered[req.Groups[i]]
		r := ranges[i]
		if art < r[0]-indexCheck || art > r[1]+indexCheck {
			continue // expired
		}
		found, err := indexConfirmed(ctx, p, req, g, art, r)
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		if !found {
			if err != nil {
				logf("Header index: checking %s: %v", g, err)
			}
			logf("Header index: the post is not at the remembered position in %s - searching normally", g)
			continue
		}
		// the time window: estimated from the date cache at once (with a margin), else
		// the lookup is waited for
		var win [2]int
		if est, ok := cacheWindow(req, g, r); ok {
			win = est
		} else {
			pl, err := planOf(i)
			if err != nil {
				return out, err
			}
			if pl.err == nil {
				win = [2]int{pl.First, pl.Last}
			}
		}
		// no probing: the position is confirmed, the scan starts there
		plan := Plan{Group: g, Center: art, FromIndex: true}
		inside := win[1] > 0 && art >= win[0] && art <= win[1]
		if inside {
			plan.First, plan.Last = win[0], win[1]
			logf("Header index: post confirmed in %s at article %d, inside the time window", g, art)
		} else {
			plan.First, plan.Last = max(r[0], art-req.IndexWindow), min(r[1], art+req.IndexWindow)
			logf("Header index: post confirmed in %s at article %d, outside the time window", g, art)
		}
		gr, done := run(plan, n == 1)
		if done {
			return out, nil
		}
		// the time window itself was searched, or a post was found: no second search there
		if inside || len(gr.Result.NZBs) > 0 {
			searched[i] = true
		}
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
	}

	// 2. the other groups, smallest window first: the sizes come from the date cache when it
	// covers every group (searching starts at once), else from the lookups
	var order []int
	for i := range req.Groups {
		if !searched[i] {
			order = append(order, i)
		}
	}
	cacheOrder := false
	if est, ok := cacheSizes(req, ranges, order); ok {
		cacheOrder = true
		sort.SliceStable(order, func(a, b int) bool { return est[order[a]] < est[order[b]] })
		if len(order) > 1 {
			for _, i := range order {
				logf("Search order from the date cache: %s (~%d articles)", req.Groups[i], est[i])
			}
		}
	}
	isReady := func(i int) bool {
		select {
		case <-ready[i]:
			return true
		default:
			return false
		}
	}
	// pick returns the group of rest with the smallest window as soon as that is certain:
	// its lookup is done and every lookup still running already knows its window is
	// larger. The search starts there while the others go on.
	pick := func(rest []int) (int, error) {
		for {
			best := -1
			for _, j := range rest {
				if !isReady(j) {
					continue
				}
				if plans[j].err != nil {
					return j, nil
				}
				if best < 0 || plans[j].Size() < plans[best].Size() {
					best = j
				}
			}
			if best >= 0 {
				size, pending, ok := plans[best].Size(), 0, true
				bmu.Lock()
				for _, j := range rest {
					if j != best && !isReady(j) {
						pending++
						if mn, has := lower[req.Groups[j]]; !has || mn <= size {
							ok = false
						}
					}
				}
				bmu.Unlock()
				if ok {
					switch {
					case pending > 0:
						logf("Search order: %s next (%d articles); %d more still being looked up, all larger",
							req.Groups[best], size, pending)
					case len(rest) > 1:
						logf("Search order: %s next (%d articles)", req.Groups[best], size)
					}
					return best, nil
				}
			}
			select {
			case <-changed:
			case <-ctx.Done():
				return -1, ctx.Err()
			}
		}
	}
	// once a post was found incomplete, the windows of its time span are looked up for all
	// remaining groups at once, in the background, while the next group is searched
	narrowed := make([]chan Plan, n)
	narrow := func(rest []int) {
		if postSpan == nil {
			return
		}
		nreq := req
		nreq.Workers = max(2, req.Workers/4/max(1, len(rest)))
		nreq.dateLate = &wg
		from, to, center := postSpan[0].Add(-narrowMargin), postSpan[1].Add(narrowMargin), postSpan[0]
		for _, i := range rest {
			if narrowed[i] != nil || rangeErrs[i] != nil {
				continue
			}
			ch := make(chan Plan, 1)
			narrowed[i] = ch
			wg.Add(1)
			go func() {
				defer wg.Done()
				ch <- planGroup(bctx, p, nreq, req.Groups[i], from, to, center, infoFor)
			}()
		}
	}
	for len(order) > 0 {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		i := order[0]
		if !cacheOrder {
			var err error
			if i, err = pick(order); err != nil {
				return out, err
			}
		}
		for k, j := range order {
			if j == i {
				order = append(order[:k:k], order[k+1:]...)
				break
			}
		}
		pp, err := planOf(i)
		if err != nil {
			return out, err
		}
		plan := *pp
		if plan.err != nil {
			out.Groups = append(out.Groups, GroupResult{Plan: plan, Err: plan.err})
			continue
		}
		narrow(append([]int{i}, order...))
		if narrowed[i] != nil {
			var nw Plan
			select {
			case nw = <-narrowed[i]:
			case <-ctx.Done():
				return out, ctx.Err()
			}
			if nw.err == nil {
				from, to := postSpan[0].Add(-narrowMargin), postSpan[1].Add(narrowMargin)
				logf("Post found incomplete earlier: searching %s only from %s to %s (%d articles)",
					plan.Group, from.Format(time.DateTime), to.Format(time.DateTime), nw.Size())
				plan = nw
			}
		}
		if _, done := run(plan, len(order) == 0); done {
			return out, nil
		}
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
	}
	return out, nil
}

// groupRange returns the first and last article of a group.
func groupRange(ctx context.Context, p *pool.Pool, group string) ([2]int, error) {
	c, err := p.Get(ctx, "")
	if err != nil {
		return [2]int{}, err
	}
	g, err := c.Group(group)
	p.Put(c)
	if err != nil {
		return [2]int{}, err
	}
	if g.First > g.Last {
		return [2]int{}, fmt.Errorf("group %s has no articles", group)
	}
	return [2]int{g.First, g.Last}, nil
}

// planGroup looks up the window from..to (and center) in a group.
func planGroup(ctx context.Context, p *pool.Pool, req FindRequest, group string, from, to, center time.Time, infoFor func(string) ([2]int, error)) Plan {
	pl := Plan{Group: group}
	r, err := infoFor(group)
	if err != nil {
		pl.err = err
		return pl
	}
	o := DateOptions{Group: group, First: r[0], Last: r[1], Workers: req.Workers, Tolerance: dateTolerance,
		MinSpan: req.DateMinSpan, Cache: req.Dates, Cap: req.dateCap, Late: req.dateLate}
	if req.dateWindow != nil {
		o.Window = func(mn, mx int) { req.dateWindow(group, mn, mx) }
	}
	var st DateStats
	o.Stats = &st
	t0 := time.Now()
	res, err := Dates(ctx, p, o, []time.Time{from, to, center})
	if req.Detail != nil {
		req.Detail(fmt.Sprintf("dates %s: %s, %d probes (%d checks, %d map), err %v", group,
			time.Since(t0).Round(time.Millisecond), st.Probes, st.Checks, st.Map, err))
	}
	if err != nil {
		pl.err = fmt.Errorf("finding the search window: %w", err)
		return pl
	}
	pl.First, pl.Last, pl.Center = res[0].Low.Article, res[1].High.Article, res[2].Low.Article
	lo, hi := res[0].Low.Date, res[1].High.Date
	if hi.IsZero() { // the window reaches the newest article
		hi = time.Now()
	}
	if d := hi.Sub(lo).Seconds(); d > 0 && !lo.IsZero() {
		pl.Rate = float64(pl.Size()) / d
	}
	return pl
}

// cacheSizes estimates the window size of the groups idx from the date cache, without asking
// the server (false if the cache cannot estimate every one of them).
func cacheSizes(req FindRequest, ranges [][2]int, idx []int) (map[int]int, bool) {
	out := map[int]int{}
	for _, i := range idx {
		w, ok := cacheWindow(req, req.Groups[i], ranges[i])
		if !ok {
			return nil, false
		}
		out[i] = w[1] - w[0] + 1
	}
	return out, true
}

// cacheWindow estimates the time window of a group from the date cache, widened by a tenth
// on each side and clipped to the group (false if the cache cannot estimate it). A window
// reaching past the newest cached point ends at the newest article.
func cacheWindow(req FindRequest, group string, r [2]int) ([2]int, bool) {
	if req.Dates == nil {
		return [2]int{}, false
	}
	pts := req.Dates.Points(group)
	a, okA := estimateArticle(pts, req.From)
	b, okB := estimateArticle(pts, req.To)
	// the window reaches past the newest cached point, which is recent: up to the newest article
	if nw := newest(pts); okA && !okB && req.To.After(nw) && time.Since(nw) < req.To.Sub(req.From) {
		b, okB = r[1], true
	}
	if !okA || !okB || b < a {
		return [2]int{}, false
	}
	m := (b - a) / 10
	return [2]int{max(r[0], a-m), min(r[1], b+m)}, true
}

// indexPositions returns, for every group whose header index knows the header, the
// remembered article; of several posts with that name the one nearest the date, else the
// newest.
func indexPositions(req FindRequest) map[string]int {
	if req.Index == nil {
		return nil
	}
	out := map[string]int{}
	for _, g := range req.Groups {
		arts := req.Index.Lookup(g, req.Header)
		if len(arts) == 0 {
			continue
		}
		art := arts[len(arts)-1]
		if req.Dates != nil {
			if est, ok := estimateArticle(req.Dates.Points(g), req.Center); ok {
				for _, a := range arts {
					if abs(a-est) < abs(art-est) {
						art = a
					}
				}
			}
		}
		out[g] = art
	}
	return out
}

// indexConfirmed reads the subjects within indexCheck articles of a remembered position,
// nearest first, and reports whether the header is there.
func indexConfirmed(ctx context.Context, p *pool.Pool, req FindRequest, group string, art int, r [2]int) (bool, error) {
	lo, hi := max(r[0], art-indexCheck), min(r[1], art+indexCheck)
	var ranges [][2]int
	for a := lo; a <= hi; a += indexCheckChunk {
		ranges = append(ranges, [2]int{a, min(hi, a+indexCheckChunk-1)})
	}
	sort.SliceStable(ranges, func(i, j int) bool {
		return abs((ranges[i][0]+ranges[i][1])/2-art) < abs((ranges[j][0]+ranges[j][1])/2-art)
	})
	m := match.NewMatcher(req.Header)
	o := req.scan
	o.Ranges, o.Workers = ranges, max(1, min(req.Workers, len(ranges)))
	o.Match = m.Match
	var found atomic.Bool
	_, err := Scan(ctx, o, PoolHeader(p, group, "Subject", 20*time.Second), func(_ int, _ []byte, hit bool) bool {
		if hit {
			found.Store(true)
		}
		return hit
	})
	return found.Load(), err
}

// estimateArticle interpolates the article at time t between the cached points around it
// (false if t is not between two cached points).
func estimateArticle(points []DatePoint, t time.Time) (int, bool) {
	sort.Slice(points, func(i, j int) bool { return points[i].Article < points[j].Article })
	for i := 1; i < len(points); i++ {
		lo, hi := points[i-1], points[i]
		if lo.Date.Before(t) && !hi.Date.Before(t) {
			f := float64(t.Sub(lo.Date)) / float64(hi.Date.Sub(lo.Date))
			return lo.Article + int(f*float64(hi.Article-lo.Article)), true
		}
	}
	return 0, false
}

// dateSpan returns the earliest and latest file date of the largest NZB (nil if unknown).
func dateSpan(nzbs []*nzbparser.Nzb) []time.Time {
	var best *nzbparser.Nzb
	for _, n := range nzbs {
		if best == nil || n.Segments > best.Segments {
			best = n
		}
	}
	if best == nil {
		return nil
	}
	var lo, hi int
	for _, f := range best.Files {
		if f.Date <= 0 {
			continue
		}
		if lo == 0 || f.Date < lo {
			lo = f.Date
		}
		hi = max(hi, f.Date)
	}
	if lo == 0 {
		return nil
	}
	return []time.Time{time.Unix(int64(lo), 0), time.Unix(int64(hi), 0)}
}

// newest returns the latest date among the points.
func newest(points []DatePoint) time.Time {
	var t time.Time
	for _, p := range points {
		if p.Date.After(t) {
			t = p.Date
		}
	}
	return t
}

func abs(x int) int { return max(x, -x) }
