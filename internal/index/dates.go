package index

// Date cache: article number -> date per server and group, one point per day, kept between
// searches so the date lookup can start next to the dates in the link instead of galloping
// in from the newest article. The search checks every point it uses again, so stale or
// wrong entries cost time, never a wrong result. Nothing is deleted automatically.
//
// File: <dir>/<server>/<group>.txt, one "article unixtime" per line, sorted by article
// (a plain text format).

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Tensai75/nzb-monkey-go/internal/search"
)

// DateCache is a search.DateCache in files. It is safe for concurrent use, also by several
// programs at once (writes merge what another one wrote in the meantime).
type DateCache struct {
	dir    string
	mu     sync.Mutex
	groups map[string]map[int64]search.DatePoint // group -> day -> point
	// Err, if set, gets errors writing the cache (the search goes on without it).
	Err func(error)
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

// NewDateCache returns the cache for a server under dir.
func NewDateCache(dir, server string) *DateCache {
	return &DateCache{
		dir:    filepath.Join(dir, unsafeName.ReplaceAllString(strings.ToLower(server), "_")),
		groups: map[string]map[int64]search.DatePoint{},
	}
}

func (c *DateCache) path(group string) string {
	return filepath.Join(c.dir, unsafeName.ReplaceAllString(group, "_")+".txt")
}

func dayOf(p search.DatePoint) int64 { return p.Date.Unix() / 86400 }

func (c *DateCache) read(group string) map[int64]search.DatePoint {
	days := map[int64]search.DatePoint{}
	f, err := os.Open(c.path(group))
	if err != nil {
		return days
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) != 2 {
			continue
		}
		n, err1 := strconv.Atoi(fields[0])
		ts, err2 := strconv.ParseInt(fields[1], 10, 64)
		if err1 != nil || err2 != nil || n <= 0 {
			continue
		}
		p := search.DatePoint{Article: n, Date: time.Unix(ts, 0)}
		days[dayOf(p)] = p
	}
	return days
}

func (c *DateCache) load(group string) map[int64]search.DatePoint {
	if days, ok := c.groups[group]; ok {
		return days
	}
	days := c.read(group)
	c.groups[group] = days
	return days
}

// Points returns the cached points of a group.
func (c *DateCache) Points(group string) []search.DatePoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	days := c.load(group)
	out := make([]search.DatePoint, 0, len(days))
	for _, p := range days {
		out = append(out, p)
	}
	return out
}

// Add keeps one point per day (the newest observation wins: it was just checked on the
// server) and writes the file, merged with what another program may have written since.
func (c *DateCache) Add(group string, points []search.DatePoint) {
	c.mu.Lock()
	defer c.mu.Unlock()
	days := c.load(group)
	for d, p := range c.read(group) {
		if _, ok := days[d]; !ok {
			days[d] = p
		}
	}
	for _, p := range points {
		if p.Article > 0 && !p.Date.IsZero() {
			days[dayOf(p)] = p
		}
	}
	if err := c.write(group, days); err != nil && c.Err != nil {
		c.Err(err)
	}
}

func (c *DateCache) write(group string, days map[int64]search.DatePoint) error {
	pts := make([]search.DatePoint, 0, len(days))
	for _, p := range days {
		pts = append(pts, p)
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].Article < pts[j].Article })
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(c.dir, ".tmp-*")
	if err != nil {
		return err
	}
	w := bufio.NewWriter(tmp)
	for _, p := range pts {
		fmt.Fprintf(w, "%d %d\n", p.Article, p.Date.Unix())
	}
	err = w.Flush()
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), c.path(group))
}
