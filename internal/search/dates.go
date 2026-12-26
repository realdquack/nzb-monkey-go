package search

// Dates: date -> article number for several dates at once, without rounds.
//
// Every connection runs one probe at a time. When an answer comes in, the brackets are
// updated at once and every free connection gets the next probe where it helps most:
//
//  1. a check of the ends of a nearly finished bracket (5 articles, median)
//  2. a probe inside the open bracket with the most room per probe in flight: at the
//     interpolated position of its date first, then in the middle of the widest gap
//     between known points and probes in flight
//
// The first probes: both ends of the group (5 articles each), plus
//   - with cached points around a date: nothing more (the cached points are taken as
//     provisional points; every point a bracket ends on is checked before it counts)
//   - otherwise galloping from the newest article (1k, 4k, 16k, ... back), which brackets
//     a date without knowing the posting rate; for a date older than a year also the
//     remaining connections spread evenly over the group; with a cache, a few probes for
//     the parts of the group the cache has no point in yet (so a group used again gets a
//     coarse map of about 30 points)
//
// A probe reads the Date header of one article: measured on a large provider, one article
// answers about 40 % faster than 20 and gives a quarter of the slow answers (> 3 s). A
// single date can be wrong (a repost, a wrong clock), so the ends of every bracket are
// checked again with a 5-article median before the bracket counts.
//
// Nothing waits for a slow probe: after hedgeAfter it no longer holds its place, so the
// next free connection may probe next to it. Probes still running at the end are left to
// finish (a cut connection keeps counting on the server for seconds); their dates go to
// the cache.
//
// A date is found once its bracket spans at most MinSpan articles or Tolerance of time.

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tensai75/nzb-monkey-go/internal/nzbbuild"
	"github.com/Tensai75/nzb-monkey-go/internal/pool"
)

// DatePoint is the median date of the articles around an article number. Article numbers
// never change on a server, so a point stays valid until the article expires.
type DatePoint struct {
	Article int
	Date    time.Time
}

// DateCache keeps date points per group between searches. Dates only uses them to place
// its first probes and checks every point it relies on, so a stale entry costs time,
// never a wrong result.
type DateCache interface {
	Points(group string) []DatePoint // any order
	Add(group string, points []DatePoint)
}

// Bracket is the result for one date: Low is the last probe before it, High the first at
// or after it (a zero Date means an end of the group without a probe date).
type Bracket struct {
	Target    time.Time
	Low, High DatePoint
	FromCache bool // the first round started from cached points
}

// DateOptions configures Dates.
type DateOptions struct {
	Group       string
	First, Last int           // the group's article range
	Workers     int           // probes at the same time
	Tolerance   time.Duration // default 5 min
	MinSpan     int           // default 5,000 articles (one scan chunk)
	Cache       DateCache     // optional
	Stall       time.Duration // default 20 s
	Stats       *DateStats    // optional: filled in before Dates returns
	// Window, if set, gets bounds of the span from the first target to the second as they
	// narrow: at least min and at most max articles (from the brackets so far; a check of
	// a single date may still move them a little).
	Window func(min, max int)
	// Cap, if set and above 0, lowers Workers while Dates runs (another search started).
	Cap *atomic.Int32
	// Late, if set, counts the probes still out when Dates returns: their answers go to
	// the cache, and the caller waits for them before it ends (else a probe may write the
	// cache after the program, or a test, is done with its folder)
	Late *sync.WaitGroup
	// tuning for tests
	hedgeAfter time.Duration
	Now        func() time.Time // nil = time.Now
}

func (o DateOptions) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

// DateStats counts the probes of one Dates call.
type DateStats struct {
	Probes int // all probes started
	Checks int // of them: checks of bracket ends
	Map    int // of them: probes for parts of the group the cache had no point in
	First  int // probes started before the first answer
}

// oldDate: from this age on a date gets the evenly spread probes of round 1.
const oldDate = 365 * 24 * time.Hour

func hasOld(targets []time.Time, now time.Time) bool {
	for _, t := range targets {
		if now.Sub(t) > oldDate {
			return true
		}
	}
	return false
}

const (
	probeWindow = 5  // articles per check (and at the group ends); a probe reads one
	mapPoints   = 30 // a group's coarse map: about this many points over its range
)

// ErrNoDates: no probe returned a date.
var ErrNoDates = errors.New("search: no article dates found")

// Dates finds the article brackets for all targets.
func Dates(ctx context.Context, p *pool.Pool, o DateOptions, targets []time.Time) ([]Bracket, error) {
	if len(targets) == 0 || o.First > o.Last {
		return nil, nil
	}
	if o.Tolerance <= 0 {
		o.Tolerance = 5 * time.Minute
	}
	if o.MinSpan <= 0 {
		o.MinSpan = 5000
	}
	o.MinSpan = max(o.MinSpan, probeWindow)
	if o.Stall <= 0 {
		o.Stall = 20 * time.Second
	}
	if o.hedgeAfter <= 0 {
		o.hedgeAfter = 1500 * time.Millisecond
	}
	o.Workers = max(1, o.Workers)
	d := &dateSearch{o: o, targets: targets, first: o.First, last: o.Last,
		known: map[int]time.Time{}, checked: map[int]bool{}, probed: map[int]bool{},
		noDate: map[int]bool{}, fails: map[int]int{}, flight: map[int]flying{},
		results: make(chan dateResult), finished: make(chan struct{}),
		fetch: PoolHeader(p, o.Group, "Date", o.Stall)}
	defer close(d.finished)
	return d.run(ctx)
}

type dateSearch struct {
	o                DateOptions
	targets          []time.Time
	first, last      int
	known            map[int]time.Time // article -> date (probed, or cached until checked)
	checked          map[int]bool      // dated from a 5-article median
	probed           map[int]bool      // dated by a probe of this search (not only cached)
	noDate           map[int]bool      // probed, no date
	fails            map[int]int       // failed probes per article
	flight           map[int]flying    // probe id -> probe in flight
	nextID           int
	endKey           int // the newest end's probe
	lastMin, lastMax int
	fromCache        []bool
	stats            DateStats
	lastErr          error
	results          chan dateResult
	finished         chan struct{}
	fetch            FetchFunc
}

type flying struct {
	n     int
	start time.Time
	check bool
}

type dateResult struct {
	id, n, a, b int
	dates       []time.Time
	err         error
}

func (d *dateSearch) run(ctx context.Context) ([]Bracket, error) {
	o := d.o
	d.fromCache = make([]bool, len(d.targets))
	seed := []int{}
	needGallop := true
	if o.Cache != nil {
		pts := o.Cache.Points(o.Group)
		for _, pt := range pts {
			if pt.Article > d.first && pt.Article < d.last && !pt.Date.IsZero() {
				d.known[pt.Article] = pt.Date
			}
		}
		lo, hi := cachedNeighbours(pts, d.first, d.last, d.targets)
		needGallop = false
		for i := range d.targets {
			if lo[i].Article != 0 && hi[i].Article != 0 {
				d.fromCache[i] = true
			} else {
				needGallop = true
			}
		}
	}
	d.launch(ctx, d.first, d.first, min(d.last, d.first+probeWindow-1), true)
	// the newest end is keyed at the start of its window, so a date after the group gets a
	// bracket ending on the last article without a date ("up to the newest article")
	d.endKey = max(d.first, d.last-probeWindow+1)
	d.launch(ctx, d.endKey, d.endKey, d.last, true)
	if needGallop {
		for g := 1000; g < d.last-d.first; g *= 4 {
			seed = append(seed, d.last-g)
		}
		if spread := o.Workers - len(seed) - 2; spread > 0 && hasOld(d.targets, o.now()) {
			step := float64(d.last-d.first) / float64(spread+1)
			for j := 1; j <= spread; j++ {
				seed = append(seed, d.first+int(step*float64(j)))
			}
		} else if o.Cache != nil {
			for _, n := range d.mapGaps(max(1, o.Workers/4)) {
				seed = append(seed, n)
				d.stats.Map++
			}
		}
	}
	for _, n := range seed {
		if len(d.flight) >= o.Workers {
			break
		}
		if d.copies(n, false) == 0 && n > d.first && n < d.last {
			d.launch(ctx, n, n, n, false)
		}
	}
	d.stats.First = d.stats.Probes
	if !needGallop {
		d.fill(ctx)
	}
	tick := time.NewTicker(o.hedgeAfter / 2)
	defer tick.Stop()
	for !d.allDone() && len(d.flight) > 0 {
		select {
		case r := <-d.results:
			d.apply(r)
			d.window()
		case <-tick.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		d.fill(ctx)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if o.Stats != nil {
		*o.Stats = d.stats
	}
	if len(d.probed) == 0 {
		if d.lastErr != nil {
			return nil, d.lastErr
		}
		return nil, ErrNoDates
	}
	if o.Cache != nil {
		o.Cache.Add(o.Group, d.consistent())
	}
	out := make([]Bracket, len(d.targets))
	for i, t := range d.targets {
		lo, hi := d.bracket(t)
		out[i] = Bracket{Target: t, Low: DatePoint{lo, d.known[lo]}, High: DatePoint{hi, d.known[hi]}, FromCache: d.fromCache[i]}
	}
	return out, nil
}

// window reports the bounds of the span from the first target to the second.
func (d *dateSearch) window() {
	if d.o.Window == nil || len(d.targets) < 2 {
		return
	}
	lo0, hi0 := d.bracket(d.targets[0])
	lo1, hi1 := d.bracket(d.targets[1])
	mn, mx := max(0, lo1-hi0), hi1-lo0+1
	if mn != d.lastMin || mx != d.lastMax {
		d.lastMin, d.lastMax = mn, mx
		d.o.Window(mn, mx)
	}
}

// workers: the probes at the same time now.
func (d *dateSearch) workers() int {
	if d.o.Cap != nil {
		if c := int(d.o.Cap.Load()); c > 0 {
			return min(d.o.Workers, c)
		}
	}
	return d.o.Workers
}

// launch starts a probe of the articles a..b for article n. Its answer goes to the
// search, or, once the search is over, to the cache.
func (d *dateSearch) launch(ctx context.Context, n, a, b int, check bool) {
	d.nextID++
	id := d.nextID
	d.flight[id] = flying{n, time.Now(), check}
	d.stats.Probes++
	if d.o.Late != nil {
		d.o.Late.Add(1)
	}
	go func() {
		if d.o.Late != nil {
			defer d.o.Late.Done()
		}
		var dates []time.Time
		err := d.fetch(ctx, a, b, func(_ int, v []byte) {
			if t, err := nzbbuild.ParseDate(string(v)); err == nil {
				dates = append(dates, t)
			}
		})
		select {
		case d.results <- dateResult{id, n, a, b, dates, err}:
		case <-d.finished:
			if d.o.Cache != nil && err == nil && len(dates) > 0 {
				d.o.Cache.Add(d.o.Group, []DatePoint{{n, median(dates)}})
			}
		}
	}()
}

func median(ds []time.Time) time.Time {
	sort.Slice(ds, func(a, b int) bool { return ds[a].Before(ds[b]) })
	return ds[len(ds)/2]
}

func (d *dateSearch) apply(r dateResult) {
	delete(d.flight, r.id)
	check := r.b-r.a+1 >= probeWindow || (r.a == d.first && r.b == d.last)
	if d.checked[r.n] && !check {
		return // a hedged single probe of a point checked meanwhile
	}
	if r.err != nil {
		d.lastErr = r.err
		if d.fails[r.n]++; d.fails[r.n] >= 2 && d.copies(r.n, check) == 0 {
			if _, ok := d.known[r.n]; ok {
				d.checked[r.n] = true // cannot check it: keep what we have
			} else {
				d.noDate[r.n] = true
			}
		}
		return
	}
	if len(r.dates) == 0 {
		if d.probed[r.n] {
			return // another copy found a date
		}
		delete(d.known, r.n) // a cached point that expired
		d.noDate[r.n] = true
		return
	}
	d.known[r.n] = median(r.dates)
	d.probed[r.n] = true
	if check {
		d.checked[r.n] = true
	}
}

// bracket: lo is the last known point before t, hi the first at or after it.
func (d *dateSearch) bracket(t time.Time) (int, int) {
	keys := make([]int, 0, len(d.known))
	for n := range d.known {
		keys = append(keys, n)
	}
	sort.Ints(keys)
	lo, hi := d.first, d.last
	for _, n := range keys {
		if !d.known[n].Before(t) {
			hi = n
			break
		}
		lo = n
	}
	return lo, hi
}

// narrow: the bracket is small enough (its ends may still need a check).
func (d *dateSearch) narrow(t time.Time, lo, hi int) bool {
	dlo, okLo := d.known[lo]
	dhi, okHi := d.known[hi]
	return hi-lo <= d.o.MinSpan || (okLo && okHi && dhi.Sub(dlo) <= d.o.Tolerance) ||
		(lo == d.first && okLo && !dlo.Before(t)) || (hi == d.last && okHi && dhi.Before(t))
}

// toCheck returns the ends of t's bracket that still need a check: once the bracket is
// narrow or close to it (16 x MinSpan), so the check runs while the last probes narrow it.
func (d *dateSearch) toCheck(t time.Time, lo, hi int) []int {
	if !d.narrow(t, lo, hi) && hi-lo > 16*d.o.MinSpan {
		return nil
	}
	var out []int
	for _, n := range []int{lo, hi} {
		if _, ok := d.known[n]; ok && !d.checked[n] {
			out = append(out, n)
		}
	}
	return out
}

func (d *dateSearch) done(t time.Time) bool {
	lo, hi := d.bracket(t)
	if len(d.toCheck(t, lo, hi)) > 0 {
		return false
	}
	if d.narrow(t, lo, hi) {
		return true
	}
	// nothing more to probe in it (a gap without dates) and nothing in flight there
	return d.candidate(t, lo, hi) == 0 && d.inside(lo, hi, true) == 0
}

func (d *dateSearch) allDone() bool {
	for _, f := range d.flight { // the group's ends bound every bracket: wait for them
		if f.check && (f.n == d.first || f.n == d.endKey) && !d.probed[f.n] && !d.noDate[f.n] {
			return false
		}
	}
	for _, t := range d.targets {
		if !d.done(t) {
			return false
		}
	}
	return true
}

// fresh: a probe in flight that still holds its place.
func (d *dateSearch) fresh(f flying) bool { return time.Since(f.start) < d.o.hedgeAfter }

// copies counts the probes in flight for article n (checks or single probes); a fresh one
// counts as maxCopies, so nothing is sent next to it yet.
func (d *dateSearch) copies(n int, check bool) int {
	c := 0
	for _, f := range d.flight {
		if f.n == n && f.check == check {
			if d.fresh(f) {
				return maxCopies
			}
			c++
		}
	}
	return c
}

// maxCopies: probes of one article at the same time (the first plus hedges).
const maxCopies = 3

// inside counts the probes in flight within lo..hi (only fresh ones if freshOnly).
func (d *dateSearch) inside(lo, hi int, freshOnly bool) int {
	c := 0
	for _, f := range d.flight {
		if f.n > lo && f.n < hi && (!freshOnly || d.fresh(f)) {
			c++
		}
	}
	return c
}

// candidate returns the next article to probe inside lo..hi for t, 0 if none: the
// interpolated position of t first, then the middles of the widest gaps between known
// points, articles without a date and fresh probes in flight.
func (d *dateSearch) candidate(t time.Time, lo, hi int) int {
	cuts := []int{lo, hi}
	for n := range d.known {
		if n > lo && n < hi {
			cuts = append(cuts, n)
		}
	}
	for n := range d.noDate {
		if n > lo && n < hi {
			cuts = append(cuts, n)
		}
	}
	for _, f := range d.flight {
		if f.n > lo && f.n < hi && d.fresh(f) {
			cuts = append(cuts, f.n)
		}
	}
	sort.Ints(cuts)
	minGap := max(1, d.o.MinSpan/4, (hi-lo)/(4*d.o.Workers))
	ok := func(c int) bool {
		if c <= lo || c >= hi {
			return false
		}
		if d.copies(c, false) >= maxCopies {
			return false
		}
		i := sort.SearchInts(cuts, c)
		return (i == len(cuts) || cuts[i]-c >= minGap) && (i == 0 || c-cuts[i-1] >= minGap)
	}
	dlo, okLo := d.known[lo]
	dhi, okHi := d.known[hi]
	if okLo && okHi && dhi.After(dlo) {
		f := min(1, max(0, float64(t.Sub(dlo))/float64(dhi.Sub(dlo))))
		if c := lo + int(f*float64(hi-lo)); ok(c) {
			return c
		}
	}
	best, width := 0, 0
	for i := 1; i < len(cuts); i++ {
		if w := cuts[i] - cuts[i-1]; w > width {
			if c := cuts[i-1] + w/2; ok(c) {
				best, width = c, w
			}
		}
	}
	return best
}

// fill gives every free connection a probe.
func (d *dateSearch) fill(ctx context.Context) {
	w := d.workers()
	limit := w + w/2 // room for hedging next to slow probes
	for len(d.flight) < limit {
		freshN := 0
		for _, f := range d.flight {
			if d.fresh(f) {
				freshN++
			}
		}
		if freshN >= w {
			return
		}
		// 0. a second copy of a slow probe of a group end
		started := false
		for _, n := range []int{d.first, d.endKey} {
			if !d.probed[n] && !d.noDate[n] && d.copies(n, true) > 0 && d.copies(n, true) < maxCopies {
				d.launch(ctx, n, n, min(d.last, n+probeWindow-1), true)
				started = true
				break
			}
		}
		if started {
			continue
		}
		// 1. checks of bracket ends
		for _, t := range d.targets {
			lo, hi := d.bracket(t)
			for _, n := range d.toCheck(t, lo, hi) {
				if d.copies(n, true) < maxCopies {
					a := max(d.first, n-probeWindow/2)
					b := min(d.last, a+probeWindow-1)
					d.launch(ctx, n, a, b, true)
					d.stats.Checks++
					started = true
					break
				}
			}
			if started {
				break
			}
		}
		if started {
			continue
		}
		// 2. the open bracket with the most room per probe in flight
		best, room := 0, -1.0
		for _, t := range d.targets {
			lo, hi := d.bracket(t)
			if d.narrow(t, lo, hi) {
				continue
			}
			c := d.candidate(t, lo, hi)
			if c == 0 {
				continue
			}
			if r := float64(hi-lo) / float64(1+d.inside(lo, hi, true)); r > room {
				best, room = c, r
			}
		}
		if best == 0 {
			return
		}
		d.launch(ctx, best, best, best, false)
	}
}

// mapGaps returns up to n articles in the parts of the group (of mapPoints) without a
// known point.
func (d *dateSearch) mapGaps(n int) []int {
	span := d.last - d.first
	if span < mapPoints*d.o.MinSpan {
		return nil
	}
	covered := make([]bool, mapPoints)
	for a := range d.known {
		covered[min(mapPoints-1, (a-d.first)*mapPoints/span)] = true
	}
	var out []int
	for i := range mapPoints {
		if !covered[i] && len(out) < n {
			out = append(out, d.first+span*(2*i+1)/(2*mapPoints))
		}
	}
	return out
}

// consistent returns the probed points that fit their probed neighbours (a single date that
// contradicts them is kept out of the cache).
func (d *dateSearch) consistent() []DatePoint {
	var pts []DatePoint
	for n := range d.probed {
		pts = append(pts, DatePoint{n, d.known[n]})
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].Article < pts[j].Article })
	var out []DatePoint
	for i, pt := range pts {
		if d.checked[pt.Article] ||
			((i == 0 || !pt.Date.Before(pts[i-1].Date)) && (i == len(pts)-1 || !pt.Date.After(pts[i+1].Date))) {
			out = append(out, pt)
		}
	}
	return out
}

// cachedNeighbours returns, per target, the cached points just before and at/after it
// (zero if there is none on that side).
func cachedNeighbours(points []DatePoint, first, last int, targets []time.Time) (lo, hi []DatePoint) {
	var pts []DatePoint
	for _, p := range points {
		if p.Article > first && p.Article < last && !p.Date.IsZero() {
			pts = append(pts, p)
		}
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].Article < pts[j].Article })
	lo, hi = make([]DatePoint, len(targets)), make([]DatePoint, len(targets))
	for i, t := range targets {
		for _, p := range pts { // the same rule as bracket: the first point at/after t
			if !p.Date.Before(t) {
				hi[i] = p
				break
			}
			lo[i] = p
		}
	}
	return lo, hi
}
