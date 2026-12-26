package search

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// FetchFunc reads the lines of articles first..last in ascending order and calls line for
// each. It returns nil when the whole range has been read. It must stop soon after ctx
// is cancelled.
type FetchFunc func(ctx context.Context, first, last int, line func(num int, value []byte)) error

// ScanOptions control Scan. Zero values take the defaults.
type ScanOptions struct {
	First, Last int
	// Ranges, if set, are read instead of First..Last in chunks: one request each, in the
	// given order (e.g. the article ranges holding the hits).
	Ranges [][2]int
	// Center: chunks are read in order of their distance to it (the article at the date of
	// the post). 0 = newest first.
	Center int
	// Chunk: articles per request (default 5,000; measured best on a large provider).
	Chunk int
	// Workers: requests at the same time, usually the pool's connections (default 1).
	Workers int
	// HedgeAfter: a chunk that has received nothing for this long gets another copy, which
	// starts after the last line received; the n-th copy waits n times as long (default 4 s).
	HedgeAfter time.Duration
	// IdleHedge: when no new chunk is left, a waiting worker takes over a silent chunk after
	// this time (default 1 s): at the end of a scan, all wait for the slowest chunk.
	IdleHedge time.Duration
	// MaxCopies of one chunk at the same time (default 3).
	MaxCopies int
	// Retries: a chunk whose copies failed this often without reading anything is given up
	// (default 3; first split in pieces that get as many tries each); the scan goes on
	// without it.
	Retries int

	// Battleship probing: before scanning outward, workers read ProbeWindow lines at each
	// of Probes (a coarse grid first, then finer ones). Large posts span many articles, so
	// a probe lands in one long before the outward scan gets there. The first probe line
	// for which Match returns true re-orders the chunks not started yet by their distance
	// to it and ends probing. All workers probe the first ProbeCoarse positions; after that
	// KeepProbing of them go on with the rest and the others scan. Probe lines are not
	// passed to the sink (the scan reads them again).
	Probes      []int
	ProbeCoarse int
	ProbeWindow int // default 100
	KeepProbing int // default max(4, Workers/5)

	// Match, if set, marks the lines looked for. A matching line reaches the sink at once,
	// the others in batches; probes look for it; and the first one found re-orders the
	// chunks not started yet, so that those around it are read next.
	Match func(value []byte) bool
	// Settled, if set, is asked once everything within SettleMargin articles of the
	// matching lines has been read; true ends the scan (chunk mode only).
	Settled      func() bool
	SettleMargin int

	// OnRead, if set, is called with the number of articles just read (from several
	// goroutines, each article counted once; not for probes).
	OnRead func(n int)
}

func (o *ScanOptions) defaults() {
	if o.Chunk <= 0 {
		o.Chunk = 5000
	}
	if o.Workers <= 0 {
		o.Workers = 1
	}
	if o.HedgeAfter <= 0 {
		o.HedgeAfter = 4 * time.Second
	}
	if o.IdleHedge <= 0 {
		o.IdleHedge = time.Second
	}
	if o.MaxCopies <= 0 {
		o.MaxCopies = 3
	}
	if o.Retries <= 0 {
		o.Retries = 3
	}
	if o.ProbeWindow <= 0 {
		o.ProbeWindow = 100
	}
	if o.KeepProbing <= 0 {
		o.KeepProbing = max(4, o.Workers/5)
	}
	o.KeepProbing = min(o.KeepProbing, o.Workers)
	if o.Match == nil || o.Ranges != nil {
		o.Probes = nil
	}
}

// ScanStats count what a scan did.
type ScanStats struct {
	Chunks, ChunksDone, ChunksFailed int
	Copies, Hedges                   int // requests sent; extra copies among them
	Lines                            int // lines delivered (each article once)
	FailedArticles                   int
	Stopped                          bool // the scan ended early (by the sink, or settled)
	Settled                          bool // it ended because Settled said so
	Split                            int  // chunks split into pieces after failing
	Probes                           int  // probe requests sent
	ProbeHit                         int  // article of the first probe hit (0 = none)
	ProbeHitAfter                    time.Duration
}

// ErrScanFailed: more than half of the chunks were given up.
var ErrScanFailed = errors.New("search: most of the range could not be read")

type chunk struct {
	first, last int
	seen        []uint64 // delivered articles, one bit each
	copies      []*copyRun
	sentAt      time.Time // when the last copy was sent
	lastData    time.Time
	fails       int
	done        bool
	queued      bool     // in the retry queue
	piece       bool     // part of a chunk that kept failing (not split again)
	pieces      []*chunk // what it was split into
	pending     int      // batches handed to the sink and not finished yet
}

// read: every article of the chunk went through the sink.
func (c *chunk) read() bool {
	for _, p := range c.pieces {
		if !p.read() {
			return false
		}
	}
	return c.done && c.pending == 0
}

// batch holds lines of one request until they are handed on together: taking the scan's
// lock for every line would let the connections wait for each other.
type batch struct {
	nums []int
	ends []int // end of each line in data
	hit  []bool
	data []byte
	at   time.Time // when the last batch was handed on
}

const (
	batchLines = 256
	batchWait  = 100 * time.Millisecond
)

func (b *batch) add(n int, v []byte, hit bool) {
	b.nums = append(b.nums, n)
	b.data = append(b.data, v...)
	b.ends = append(b.ends, len(b.data))
	b.hit = append(b.hit, hit)
}

func (b *batch) line(i int) []byte {
	from := 0
	if i > 0 {
		from = b.ends[i-1]
	}
	return b.data[from:b.ends[i]]
}

func (b *batch) reset() {
	b.nums, b.ends, b.hit, b.data = b.nums[:0], b.ends[:0], b.hit[:0], b.data[:0]
	b.at = time.Now()
}

// rescueParts: a chunk that keeps failing is split into this many pieces (at least
// rescueMin articles each), read again before new chunks. The server answers different
// bounds differently (another compressed stream, another backend request).
const (
	rescueParts = 4
	rescueMin   = 100
)

// split returns the unread rest from..last of c as pieces that keep its delivered bits.
func (c *chunk) split(from int) []*chunk {
	size := max(rescueMin, (c.last-from+rescueParts)/rescueParts)
	var out []*chunk
	for a := from; a <= c.last; a += size {
		b := min(a+size-1, c.last)
		p := &chunk{first: a, last: b, seen: make([]uint64, (b-a+64)/64), piece: true}
		for n := a; n <= b; n++ {
			if c.bit(n) {
				p.set(n)
			}
		}
		out = append(out, p)
	}
	return out
}

type copyRun struct {
	from, readTo int // the copy has read from..readTo (readTo = from-1: nothing yet)
	cancel       context.CancelFunc
}

// dist is the distance of the chunk's middle to article n.
func (c *chunk) dist(n int) int { return abs((c.first+c.last)/2 - n) }

func (c *chunk) bit(n int) bool {
	i := n - c.first
	return c.seen[i/64]&(1<<(i%64)) != 0
}

func (c *chunk) set(n int) {
	i := n - c.first
	c.seen[i/64] |= 1 << (i % 64)
}

// covered is the end of the part read without a gap from first, by all copies together;
// finished holds the ranges of copies that have ended.
func (c *chunk) covered(finished [][2]int) int {
	spans := finished
	for _, r := range c.copies {
		spans = append(spans, [2]int{r.from, r.readTo})
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i][0] < spans[j][0] })
	end := c.first - 1
	for _, s := range spans {
		if s[0] <= end+1 && s[1] > end {
			end = s[1]
		}
	}
	return end
}

// Scan reads First..Last in chunks with Workers requests at a time and calls sink for
// every article exactly once, from several goroutines at the same time; match tells
// whether opts.Match is true for it, and value is valid only during the call. When sink
// returns true, the scan stops at once.
func Scan(ctx context.Context, opts ScanOptions, fetch FetchFunc, sink func(num int, value []byte, match bool) (stop bool)) (ScanStats, error) {
	opts.defaults()
	var st ScanStats
	var chunks []*chunk
	if opts.Ranges != nil {
		for _, r := range opts.Ranges {
			if r[0] <= r[1] {
				chunks = append(chunks, &chunk{first: r[0], last: r[1], seen: make([]uint64, (r[1]-r[0]+64)/64)})
			}
		}
	}
	var byPos []*chunk // chunk mode: index (n-First)/Chunk
	if opts.Ranges == nil {
		for a := opts.First; a <= opts.Last; a += opts.Chunk {
			b := min(a+opts.Chunk-1, opts.Last)
			chunks = append(chunks, &chunk{first: a, last: b, seen: make([]uint64, (b-a+64)/64)})
		}
		byPos = append(byPos, chunks...)
	}
	if len(chunks) == 0 {
		return st, nil
	}
	chunkAt := func(n int) *chunk {
		if opts.Ranges != nil || n < opts.First || n > opts.Last {
			return nil
		}
		return byPos[(n-opts.First)/opts.Chunk]
	}
	if opts.Ranges != nil {
		// keep the given order
	} else if opts.Center == 0 {
		sort.Slice(chunks, func(i, j int) bool { return chunks[i].first > chunks[j].first })
	} else {
		sort.SliceStable(chunks, func(i, j int) bool { return chunks[i].dist(opts.Center) < chunks[j].dist(opts.Center) })
	}
	st.Chunks = len(chunks)

	ctx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()
	var (
		mu       sync.Mutex
		changed  = make(chan struct{})
		next     int
		retry    []*chunk
		finished = map[*chunk][][2]int{}
		doneN    int
		stopped  bool
		fatal    error

		probeNext int
		probeDone bool
		probing   = opts.Workers // workers still probing
		start     = time.Now()

		hitLo, hitHi int // first and last matching article (0 = none yet)
	)
	signal := func() { close(changed); changed = make(chan struct{}) } // holds mu

	finish := func(c *chunk) { // holds mu
		c.done = true
		doneN++
		for _, r := range c.copies {
			r.cancel()
		}
		delete(finished, c)
		c.seen = nil
		signal()
	}
	stop := func() { // holds mu
		stopped, st.Stopped = true, true
		cancelAll()
		signal()
	}
	// settle ends the scan when nothing more can be expected around the matching lines
	settle := func() { // holds mu
		if opts.Settled == nil || hitLo == 0 || stopped || opts.Ranges != nil || st.ChunksFailed > 0 {
			return
		}
		from := (max(opts.First, hitLo-opts.SettleMargin) - opts.First) / opts.Chunk
		to := (min(opts.Last, hitHi+opts.SettleMargin) - opts.First) / opts.Chunk
		for _, c := range byPos[from : to+1] {
			if !c.read() {
				return
			}
		}
		if opts.Settled() {
			st.Settled = true
			stop()
		}
	}
	// found notes a matching line. After the first one, the chunks around it are read next:
	// the outward scan alone would go on spending half of its requests on the other side of
	// the center. Chunks near the center keep their turn, in case the line belongs to
	// something else.
	found := func(n int) { // holds mu
		first := hitLo == 0
		if first || n < hitLo {
			hitLo = n
		}
		hitHi = max(hitHi, n)
		if !first || opts.Ranges != nil || st.ProbeHit != 0 {
			return
		}
		probeDone = true
		rest := chunks[next:]
		dist := func(c *chunk) int {
			if opts.Center == 0 {
				return c.dist(n)
			}
			return min(c.dist(n), c.dist(opts.Center))
		}
		sort.SliceStable(rest, func(i, j int) bool { return dist(rest[i]) < dist(rest[j]) })
	}

	// pick hands out the next request: a copy of a silent chunk first (stragglers near the
	// center may hold the missing part of the post), then a failed chunk, then a new one.
	pick := func() (c *chunk, from int, wait <-chan struct{}, over bool) {
		if stopped || doneN == len(chunks) || ctx.Err() != nil {
			return nil, 0, nil, true
		}
		now := time.Now()
		idle := next == len(chunks) && len(retry) == 0
		for _, x := range chunks[:next] {
			if x.done || len(x.copies) == 0 || len(x.copies) >= opts.MaxCopies {
				continue
			}
			last := x.sentAt
			if x.lastData.After(last) {
				last = x.lastData
			}
			quiet := now.Sub(last)
			wait := opts.HedgeAfter * time.Duration(len(x.copies))
			if idle {
				wait = min(wait, opts.IdleHedge*time.Duration(len(x.copies)))
			}
			if quiet > wait {
				if from := x.covered(finished[x]) + 1; from <= x.last {
					st.Hedges++
					return x, from, nil, false
				}
			}
		}
		if len(retry) > 0 {
			x := retry[0]
			retry = retry[1:]
			x.queued = false
			return x, x.covered(finished[x]) + 1, nil, false
		}
		if next < len(chunks) {
			x := chunks[next]
			next++
			return x, x.first, nil, false
		}
		return nil, 0, changed, false
	}

	// nextProbe hands out the next probe position to a probing worker (holds mu).
	nextProbe := func() (int, bool) {
		for {
			if stopped || probeDone || probeNext >= len(opts.Probes) || doneN == len(chunks) {
				return 0, false
			}
			if probeNext >= opts.ProbeCoarse && probing > opts.KeepProbing {
				probing-- // coarse grid done: this worker scans now
				return 0, false
			}
			p := opts.Probes[probeNext]
			probeNext++
			if c := chunkAt(p); c != nil && (c.done || !c.sentAt.IsZero()) {
				continue // the scan is already there
			}
			st.Probes++
			return p, true
		}
	}
	runProbe := func(p int) {
		pctx, cancel := context.WithCancel(ctx)
		defer cancel()
		hit := 0
		_ = fetch(pctx, p, min(p+opts.ProbeWindow-1, opts.Last), func(n int, v []byte) {
			if hit == 0 && opts.Match(v) {
				hit = n
				cancel()
			}
		})
		if hit == 0 {
			return
		}
		mu.Lock()
		if st.ProbeHit == 0 && hitLo == 0 {
			probeDone = true
			st.ProbeHit, st.ProbeHitAfter = hit, time.Since(start)
			rest := chunks[next:]
			sort.SliceStable(rest, func(i, j int) bool { return rest[i].dist(hit) < rest[j].dist(hit) })
			signal()
		}
		mu.Unlock()
	}

	worker := func() {
		prober := len(opts.Probes) > 0
		var b batch
		var fresh []int
		for {
			mu.Lock()
			if prober {
				if p, ok := nextProbe(); ok {
					mu.Unlock()
					runProbe(p)
					continue
				}
				prober = false
			}
			c, from, wait, over := pick()
			if over {
				mu.Unlock()
				return
			}
			if c == nil {
				mu.Unlock()
				select {
				case <-wait:
				case <-time.After(opts.IdleHedge / 4):
				case <-ctx.Done():
				}
				continue
			}
			cctx, cancel := context.WithCancel(ctx)
			run := &copyRun{from: from, readTo: from - 1, cancel: cancel}
			c.copies = append(c.copies, run)
			c.sentAt = time.Now()
			st.Copies++
			mu.Unlock()

			// deliver hands the batch on: the lock is held only to pick the lines no other
			// copy has delivered, the sink runs without it
			b.reset()
			deliver := func() {
				if len(b.nums) == 0 {
					return
				}
				defer b.reset()
				mu.Lock()
				if c.done || stopped {
					mu.Unlock()
					return
				}
				run.readTo = b.nums[len(b.nums)-1]
				c.lastData = time.Now()
				fresh = fresh[:0]
				for i, n := range b.nums {
					if c.bit(n) {
						continue
					}
					c.set(n)
					fresh = append(fresh, i)
					if b.hit[i] {
						found(n)
					}
				}
				st.Lines += len(fresh)
				c.pending++
				mu.Unlock()
				end := false
				for _, i := range fresh {
					if sink(b.nums[i], b.line(i), b.hit[i]) {
						end = true
						break
					}
				}
				if opts.OnRead != nil {
					opts.OnRead(len(fresh))
				}
				mu.Lock()
				c.pending--
				if end && !stopped {
					stop()
				} else if c.done {
					settle()
				}
				mu.Unlock()
			}
			err := fetch(cctx, from, c.last, func(n int, v []byte) {
				if n < from || n > c.last {
					return
				}
				hit := opts.Match != nil && opts.Match(v)
				b.add(n, v, hit)
				if hit || len(b.nums) >= batchLines || len(b.nums)%16 == 0 && time.Since(b.at) > batchWait {
					deliver()
				}
			})
			deliver()
			cancel()

			mu.Lock()
			for i, r := range c.copies {
				if r == run {
					c.copies = append(c.copies[:i], c.copies[i+1:]...)
					break
				}
			}
			switch {
			case c.done || stopped:
			case err == nil:
				finished[c] = append(finished[c], [2]int{from, c.last})
				if c.covered(finished[c]) >= c.last {
					finish(c)
					st.ChunksDone++
					settle()
				}
			default:
				finished[c] = append(finished[c], [2]int{from, run.readTo})
				if c.covered(finished[c]) >= c.last {
					finish(c)
					st.ChunksDone++
					settle()
					break
				}
				if run.readTo < from {
					// this copy read nothing. Counted for every copy, not only the last one
					// standing: with overlapping copies there is always another one running,
					// and a range the server never answers was never given up.
					c.fails++
				}
				switch {
				case c.fails >= opts.Retries && !c.piece && c.last-c.covered(finished[c]) > rescueMin:
					// read the rest again in pieces, before any new chunk
					pieces := c.split(c.covered(finished[c]) + 1)
					c.pieces = pieces
					st.Split++
					finish(c)
					chunks = append(chunks[:next:next], append(pieces, chunks[next:]...)...)
				case c.fails >= opts.Retries:
					st.ChunksFailed++
					st.FailedArticles += c.last - c.covered(finished[c])
					finish(c)
					if st.ChunksFailed*2 > len(chunks) && fatal == nil {
						fatal = ErrScanFailed
						stopped = true
						cancelAll()
					}
				case len(c.copies) == 0 && !c.queued && ctx.Err() == nil:
					c.queued = true
					retry = append(retry, c)
				}
			}
			signal()
			mu.Unlock()
		}
	}

	var wg sync.WaitGroup
	for range opts.Workers {
		wg.Add(1)
		go func() { defer wg.Done(); worker() }()
	}
	wg.Wait()
	if fatal != nil {
		return st, fatal
	}
	if !st.Stopped && ctx.Err() != nil {
		return st, ctx.Err()
	}
	return st, nil
}

// ProbeGrid returns probe positions outward from center: a coarse grid every spacing
// articles (coarse is its length), then grids of half the pitch down to minPitch, at most
// maxProbes in all.
func ProbeGrid(center, first, last, spacing, minPitch, maxProbes int) (out []int, coarse int) {
	if spacing <= 0 {
		return nil, 0
	}
	add := func(off int) bool {
		ok := false
		if center+off <= last {
			out = append(out, center+off)
			ok = true
		}
		if off > 0 && center-off >= first {
			out = append(out, center-off)
			ok = true
		}
		return ok
	}
	for j := 0; add(j * spacing); j++ {
		if len(out) >= maxProbes {
			return out, len(out)
		}
	}
	coarse = len(out)
	for pitch := spacing; pitch/2 >= minPitch; pitch /= 2 {
		for j := 0; add(j*pitch + pitch/2); j++ {
			if len(out) >= maxProbes {
				return out, coarse
			}
		}
	}
	return out, coarse
}
