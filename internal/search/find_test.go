package search

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tensai75/nzbparser"

	"github.com/Tensai75/nzb-monkey-go/internal/nntp"
	"github.com/Tensai75/nzb-monkey-go/internal/nzbbuild"
	"github.com/Tensai75/nzb-monkey-go/internal/pool"
	"github.com/Tensai75/nzb-monkey-go/internal/testkit"
)

var base = time.Unix(1_700_000_000, 0)

// testPost is a post of files x segments, one article every `every` articles from article
// `start` on.
type testPost struct {
	start, every, files, segments int
	counted                       bool
	gap                           int // articles between the files
	skip                          func(file, seg int) bool
}

// group has 10 articles per second.
func (p testPost) group(name string, last int) testkit.Group {
	perFile := p.segments*p.every + p.gap
	return testkit.Group{Name: name, First: 1, Last: last, Article: func(n int) testkit.Article {
		a := testkit.DefaultArticle(n)
		a.Date = base.Add(time.Duration(n) * 100 * time.Millisecond)
		k := n - p.start
		if k < 0 || k >= perFile*p.files || k%perFile >= p.segments*p.every || k%perFile%p.every != 0 {
			return a
		}
		file, seg := k/perFile+1, k%perFile/p.every+1
		if p.skip != nil && p.skip(file, seg) {
			return a
		}
		counter := ""
		if p.counted {
			counter = fmt.Sprintf("[%d/%d] - ", file, p.files)
		}
		a.Subject = fmt.Sprintf(`%s"wanted.part%02d.rar" yEnc (%d/%d)`, counter, file, seg, p.segments)
		a.MessageID = fmt.Sprintf("<wanted-%d-%d@testkit>", file, seg)
		return a
	}}
}

func setup(t testing.TB, o testkit.Options, conns int) (*pool.Pool, *testkit.Server) {
	s := testkit.Start(t, o)
	p := pool.New(pool.Config{MaxConns: conns, AbortGrace: 3 * time.Second,
		NNTP: nntp.Config{Addr: s.Addr(), Compress: true}})
	t.Cleanup(p.Close)
	return p, s
}

// request searches 10 hours around the article center.
func request(center int, groups ...string) FindRequest {
	at := base.Add(time.Duration(center) * 100 * time.Millisecond)
	return FindRequest{Header: "wanted", Groups: groups, Workers: 16, StopWhenComplete: true, Probing: true,
		From: at.Add(-10 * time.Hour), To: at.Add(10 * time.Hour), Center: at,
		scan: ScanOptions{HedgeAfter: 300 * time.Millisecond, IdleHedge: 100 * time.Millisecond}}
}

func check(t *testing.T, res FindResult, err error, files, segments int) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range res.Groups {
		if g.Err != nil {
			t.Fatal(g.Err)
		}
	}
	var got []string
	for _, n := range res.NZBs {
		ids := map[string]bool{}
		for _, f := range n.Files {
			for _, s := range f.Segments {
				ids[s.Id] = true
			}
		}
		if n.Files.Len() == files && n.Segments == segments && len(ids) == segments {
			return
		}
		got = append(got, fmt.Sprintf("%d files, %d segments", n.Files.Len(), n.Segments))
	}
	t.Fatalf("no NZB with %d files and %d segments, only %v", files, segments, got)
}

const window = 720_000 // articles in 20 hours

func TestFindServers(t *testing.T) {
	post := testPost{start: 560_000, every: 3, files: 4, segments: 50, counted: true}
	var hung atomic.Int32
	for name, o := range map[string]testkit.Options{
		"compressed":  {Faults: testkit.Faults{Compress4K: true}},
		"yenc":        {XZ: "yenc", YEncBlock: 1000, Faults: testkit.Faults{Compress4K: true}},
		"zlib":        {XZ: "zlib"},
		"no XHDR":     {NoXHDR: true},
		"few allowed": {MaxConns: 5},
		"hanging": {Faults: testkit.Faults{Stall: func(cmd string, first, last int) (int, bool) {
			// the first two requests for the start of the post stop in the middle
			return 10, cmd == "XHDR" && last-first > 200 && first <= 560_100 && last >= 560_100 && hung.Add(1) <= 2
		}}},
	} {
		t.Run(name, func(t *testing.T) {
			o.Groups = []testkit.Group{post.group("a.b.test", 1_000_000)}
			p, _ := setup(t, o, 16)
			res, err := Find(context.Background(), p, request(500_000, "a.b.test"))
			check(t, res, err, 4, 200)
			st := res.Groups[0].Result.Subjects
			// (while the hanging requests are waited for, a local server delivers all the rest)
			if !st.Stopped || name != "hanging" && st.Lines > window*2/3 {
				t.Errorf("did not stop early: %+v", st)
			}
		})
	}
}

// TestFindUncounted: the subjects do not say how many files there are, and the files lie
// apart. The first complete file must not end the search, yet it must not read everything.
func TestFindUncounted(t *testing.T) {
	post := testPost{start: 480_000, every: 2, files: 5, segments: 40, gap: 15_000}
	p, _ := setup(t, testkit.Options{Groups: []testkit.Group{post.group("a.b.test", 3_000_000)}}, 16)
	req := request(500_000, "a.b.test")
	req.From, req.To = base, base.Add(300_000*time.Second)
	res, err := Find(context.Background(), p, req)
	check(t, res, err, 5, 200)
	st := res.Groups[0].Result.Subjects
	if !st.Settled || st.Lines < settleMin*2 || st.Lines > 1_500_000 {
		t.Fatalf("%+v", st)
	}
}

func TestFindIncompleteReadsEverything(t *testing.T) {
	post := testPost{start: 560_000, every: 3, files: 4, segments: 50, counted: true,
		skip: func(f, s int) bool { return f == 2 && s == 9 }}
	p, _ := setup(t, testkit.Options{Groups: []testkit.Group{post.group("a.b.test", 1_000_000)}}, 16)
	res, err := Find(context.Background(), p, request(500_000, "a.b.test"))
	check(t, res, err, 4, 199)
	st := res.Groups[0].Result.Subjects
	if res.Complete || st.Stopped || st.Lines < window || st.Lines > window+2*dateMinSpan+10_000 {
		t.Fatalf("complete %v, %+v", res.Complete, st)
	}
	if nzbbuild.Complete(res.NZBs[0]) {
		t.Fatal("an incomplete NZB counts as complete")
	}
}

// TestFindKeepsConnections: stopping early must not cut the connections the overviews need.
func TestFindKeepsConnections(t *testing.T) {
	post := testPost{start: 510_000, every: 3, files: 4, segments: 500, counted: true}
	p, _ := setup(t, testkit.Options{MaxConns: 16, CutLinger: 2 * time.Second,
		Groups: []testkit.Group{post.group("a.b.test", 1_000_000)},
		Faults: testkit.Faults{Delay: 20 * time.Millisecond}}, 16)
	res, err := Find(context.Background(), p, request(500_000, "a.b.test"))
	check(t, res, err, 4, 2000)
	if s := p.Stats(); s.Dials > 16 || s.Discarded > 0 || s.Refused+s.Settling > 0 {
		t.Fatalf("connections were cut: %+v", s)
	}
}

func TestFindGroups(t *testing.T) {
	post := testPost{start: 520_000, every: 3, files: 4, segments: 50, counted: true}
	part := post
	part.skip = func(f, _ int) bool { return f == 3 }
	p, _ := setup(t, testkit.Options{Groups: []testkit.Group{part.group("a.b.part", 1_000_000), post.group("a.b.full", 1_000_000)}}, 16)
	req := request(500_000, "a.b.part", "a.b.none", "a.b.full")
	res, err := Find(context.Background(), p, req)
	if err != nil || !res.Complete {
		t.Fatalf("complete %v, err %v", res.Complete, err)
	}
	var best *nzbparser.Nzb
	for _, n := range res.NZBs {
		if nzbbuild.Complete(n) {
			best = n
		}
	}
	if best == nil || best.Segments != 200 {
		t.Fatalf("no complete NZB among %d", len(res.NZBs))
	}
	missing := false
	for _, g := range res.Groups {
		missing = missing || g.Plan.Group == "a.b.none" && errors.Is(g.Err, nntp.ErrNoGroup)
	}
	if !missing {
		t.Error("the unknown group was not reported")
	}
}

func TestFindCancel(t *testing.T) {
	p, _ := setup(t, testkit.Options{Groups: []testkit.Group{{Name: "a.b.test", First: 1, Last: 50_000_000}},
		Faults: testkit.Faults{Delay: 50 * time.Millisecond}}, 16)
	ctx, cancel := context.WithCancel(context.Background())
	var read atomic.Int64
	req := request(500_000, "a.b.test")
	req.From, req.To = base, base.Add(4_000_000*time.Second)
	req.Events.Read = func(n int) {
		if read.Add(int64(n)) > 20_000 {
			cancel()
		}
	}
	done := make(chan error, 1)
	go func() { _, err := Find(ctx, p, req); done <- err }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("still running")
	}
}

func TestGroupNameCannotAddCommands(t *testing.T) {
	p, s := setup(t, testkit.Options{Groups: []testkit.Group{{Name: "a.b.test", First: 1, Last: 1000}}}, 2)
	res, err := Find(context.Background(), p, request(500, "a.b.test\r\nSTAT 1"))
	if err != nil || res.Groups[0].Err == nil || !strings.Contains(res.Groups[0].Err.Error(), "line break") {
		t.Fatalf("err %v, %+v", err, res.Groups)
	}
	if s.Count("STAT") != 0 {
		t.Fatal("the command was sent")
	}
}

// TestScanDeliversOnce: whatever hangs, fails and overlaps, each article reaches the sink
// exactly once.
func TestScanDeliversOnce(t *testing.T) {
	const last = 200_000
	seen := make([]atomic.Int32, last+1)
	var calls atomic.Int64
	fetch := func(ctx context.Context, a, b int, line func(int, []byte)) error {
		k := calls.Add(1)
		for n := a; n <= b; n++ {
			if k%7 == 3 && n == a+(b-a)/2 { // hangs half way
				select {
				case <-ctx.Done():
				case <-time.After(100 * time.Millisecond):
				}
				return errors.New("hung")
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			line(n, []byte("x"))
		}
		return nil
	}
	var read atomic.Int64
	st, err := Scan(context.Background(), ScanOptions{First: 1, Last: last, Center: 70_000, Workers: 24,
		HedgeAfter: 20 * time.Millisecond, IdleHedge: 10 * time.Millisecond, Retries: 50,
		OnRead: func(n int) { read.Add(int64(n)) }}, fetch,
		func(n int, _ []byte, _ bool) bool { seen[n].Add(1); return false })
	if err != nil || st.Lines != last || read.Load() != last {
		t.Fatalf("err %v, read %d, %+v", err, read.Load(), st)
	}
	for n := 1; n <= last; n++ {
		if seen[n].Load() != 1 {
			t.Fatalf("article %d delivered %d times", n, seen[n].Load())
		}
	}
}
