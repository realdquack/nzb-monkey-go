package match

import (
	"bytes"
	"strconv"
	"sync"
	"unicode"
	"unicode/utf8"
)

// Normalize makes header and subject comparable: ASCII lower case, non-ASCII bytes
// dropped, runs of whitespace collapsed to one space, trimmed. Posting tools often drop
// umlauts and typographic characters: "Hörbuch-Sammlung – 2023" is posted as
// "Hrbuch-Sammlung  2023"; both become "hrbuch-sammlung 2023". dst is reused.
func Normalize(src, dst []byte) []byte {
	dst = dst[:0]
	space := false
	for _, c := range src {
		if c >= 0x80 {
			continue
		}
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			space = true
			continue
		}
		if space && len(dst) > 0 {
			dst = append(dst, ' ')
		}
		space = false
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
}

// Matcher tells whether a subject contains the header (after normalisation). It is safe
// for concurrent use.
type Matcher struct {
	needle []byte
	raw    bool // compare in plain lower case, without Normalize
	bufs   sync.Pool
}

// NewMatcher prepares a matcher for header. Normalize drops everything that is not ASCII,
// which is fine for a few umlauts but leaves nothing (or only a year) of a header in another
// script; such a header is compared as it is, ignoring case.
func NewMatcher(header string) *Matcher {
	m := &Matcher{needle: Normalize([]byte(header), nil)}
	letters, dropped := 0, 0
	for _, r := range header {
		if unicode.IsLetter(r) {
			letters++
			if r >= utf8.RuneSelf {
				dropped++
			}
		}
	}
	if dropped*3 > letters {
		m.raw, m.needle = true, bytes.ToLower(bytes.TrimSpace([]byte(header)))
	}
	m.bufs.New = func() any { b := make([]byte, 0, 256); return &b }
	return m
}

// Match reports whether subject contains the header.
func (m *Matcher) Match(subject []byte) bool {
	if len(m.needle) == 0 {
		return false
	}
	if m.raw {
		return bytes.Contains(bytes.ToLower(subject), m.needle)
	}
	bp := m.bufs.Get().(*[]byte)
	*bp = Normalize(subject, *bp)
	ok := bytes.Contains(*bp, m.needle)
	m.bufs.Put(bp)
	return ok
}

// Completeness tracks whether hits already form a complete post, judged by the counters
// in their subjects ([file/files] and (segment/segments)). All answers are kept up to date
// by Add, so asking after every hit costs nothing even for posts with thousands of files.
// Not safe for concurrent use.
type Completeness struct {
	posts     map[string]*post
	complete  int  // posts with every file and segment
	open      int  // files with missing segments, over all posts
	uncounted int  // segments in subjects without a file counter
	unknown   bool // a subject without a segment counter was added
}

type post struct {
	counted    bool // totalFiles comes from the subjects
	totalFiles int
	numbered   int // files seen with a number of 1 or more ([0/n] is an extra)
	finished   int // files with all segments
	segments   int
	files      map[string]*file
}

type file struct {
	total int
	segs  map[int]struct{}
}

// isComplete: a post of a single article does not count, it may be a lone .nfo or a
// text message next to the real post.
func (p *post) isComplete() bool {
	return p.counted && p.numbered >= p.totalFiles && p.finished == len(p.files) && p.segments > 1
}

// NewCompleteness returns an empty tracker.
func NewCompleteness() *Completeness { return &Completeness{posts: map[string]*post{}} }

// Add records one hit.
func (c *Completeness) Add(s Subject) {
	if !s.SegmentCounter {
		c.unknown = true
	}
	key := s.Header + "\x00" + strconv.Itoa(s.TotalFiles) + "\x00" + strconv.FormatBool(s.FileCounter)
	p := c.posts[key]
	if p == nil {
		p = &post{counted: s.FileCounter, totalFiles: s.TotalFiles, files: map[string]*file{}}
		c.posts[key] = p
	}
	was := p.isComplete()
	fk := s.Filename + "\x00" + strconv.Itoa(s.File)
	f := p.files[fk]
	if f == nil {
		f = &file{total: s.TotalSegments, segs: map[int]struct{}{}}
		p.files[fk] = f
		if s.File > 0 {
			p.numbered++
		}
		c.open++
	}
	if _, dup := f.segs[s.Segment]; !dup {
		f.segs[s.Segment] = struct{}{}
		p.segments++
		if !p.counted {
			c.uncounted++
		}
		if len(f.segs) == f.total {
			p.finished++
			c.open--
		}
	}
	if is := p.isComplete(); is != was {
		if is {
			c.complete++
		} else {
			c.complete--
		}
	}
}

// Progress returns the complete files and the total files of the most complete post
// (total 0: the subjects do not tell).
func (c *Completeness) Progress() (files, total int) {
	for _, p := range c.posts {
		if !p.counted {
			continue
		}
		n := p.finished
		if total == 0 || n*total > files*p.totalFiles || (n*total == files*p.totalFiles && p.totalFiles > total) {
			files, total = n, p.totalFiles
		}
	}
	return files, total
}

// Complete reports whether one post has all its files with all their segments.
func (c *Completeness) Complete() bool { return c.complete > 0 }

// minSettled: fewer segments than this without file counters never settle a search.
const minSettled = 10

// Settled reports whether the hits could be a whole post although their subjects do not
// say how many files it has: every file seen is complete. The search may then end once it
// has found nothing more for a good distance around the hits.
func (c *Completeness) Settled() bool {
	return c.open == 0 && !c.unknown && c.uncounted >= minSettled
}
