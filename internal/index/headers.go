package index

// Header index: remembers for the base name of a post (the file name without part,
// volume and archive suffixes, or the subject without counters) one article number where
// it was seen, per server and group. A later search for that header starts right there
// instead of looking up the date and scanning. Only names seen at least twice are kept: in
// obfuscated groups most articles carry a random subject of their own, which no header
// search can find anyway (measured: 60-80 MB per group and year instead of tens of GB).
//
// Storage: <dir>/<server>/<group>/<block>.ix2, one file per 10 M article numbers, records
// of 6 bytes sorted by hash, so a lookup is a binary search per file: 4 bytes of the name's
// FNV-64a hash and 2 bytes for the position inside the block in steps of 256 articles. A
// wrong hit (another name with the same 32 bits, about 0.4 % of the lookups for a year of
// a busy group) only costs a normal search.

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Tensai75/nzb-monkey-go/internal/match"
)

const (
	indexBlock  = 10_000_000 // article numbers per index file
	indexRecord = 6
	indexStep   = 256 // precision of the stored position
	indexExt    = ".ix2"
)

func recKey(h uint64) uint32 { return uint32(h >> 32) }

// normName: normalised like the header match (mangled umlauts, extra spaces).
func normName(s string) string {
	return strings.TrimSpace(string(match.Normalize([]byte(s), nil)))
}

// subjectKeys returns the names a subject is indexed under: the base name of the quoted
// file name, and the text before it (the post's own header, e.g. "xyz - [01/14] -"), or
// without a quoted name the subject without counters.
func subjectKeys(subject string) []string {
	var keys []string
	if open, from, to, ok := quoted(subject); ok {
		if k := normName(stripSuffixes(subject[from:to])); len(k) >= 4 {
			keys = append(keys, k)
		}
		prefix := strings.Trim(removeFileCounters(subject[:open]), " -[]")
		if k := normName(prefix); len(k) >= 4 {
			keys = append(keys, k)
		}
		return keys
	}
	s := removeSegCounters(subject)
	s = removeFileCounters(s)
	s = removeYenc(s)
	if k := normName(strings.Trim(s, " -")); len(k) >= 4 {
		keys = append(keys, k)
	}
	return keys
}

// headerKeys: the names a header from a link is looked up under.
func headerKeys(header string) []string {
	ks := subjectKeys(header)
	if len(ks) == 0 {
		return nil
	}
	k := normName(stripSuffixes(header))
	for _, x := range ks {
		if x == k {
			return ks
		}
	}
	return append(ks, k)
}

func keyHash(k string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(k))
	return h.Sum64()
}

// HeaderIndex is the header index of one server. It is safe for concurrent use.
type HeaderIndex struct {
	dir      string
	maxBytes int64
	mu       sync.Mutex
	size     int64 // bytes on disk, -1 = not counted yet
}

// NewHeaderIndex returns the index of a server under dir; it stops growing at maxMB
// megabytes (0 = no limit).
func NewHeaderIndex(dir, server string, maxMB int) *HeaderIndex {
	return &HeaderIndex{
		dir:      filepath.Join(dir, unsafeName.ReplaceAllString(strings.ToLower(server), "_")),
		maxBytes: int64(maxMB) << 20,
		size:     -1,
	}
}

func (x *HeaderIndex) groupDir(group string) string {
	return filepath.Join(x.dir, unsafeName.ReplaceAllString(group, "_"))
}

func (x *HeaderIndex) sizeLocked() int64 {
	if x.size < 0 {
		x.size = 0
		filepath.WalkDir(x.dir, func(_ string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				if fi, err := d.Info(); err == nil {
					x.size += fi.Size()
				}
			}
			return nil
		})
	}
	return x.size
}

// Lookup returns every article number stored for the header in the group, ascending.
func (x *HeaderIndex) Lookup(group, header string) []int {
	files, _ := filepath.Glob(filepath.Join(x.groupDir(group), "*"+indexExt))
	var out []int
	for _, k := range headerKeys(header) {
		h := recKey(keyHash(k))
		for _, f := range files {
			block, err := strconv.Atoi(strings.TrimSuffix(filepath.Base(f), indexExt))
			if err != nil {
				continue
			}
			for _, off := range lookupFile(f, h) {
				out = append(out, block*indexBlock+off*indexStep+indexStep/2)
			}
		}
	}
	sort.Ints(out)
	return out
}

// lookupFile returns the stored positions (in indexStep units) of hash h.
func lookupFile(path string, h uint32) []int {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil
	}
	n := int(fi.Size() / indexRecord)
	var rec [indexRecord]byte
	at := func(i int) (uint32, int, bool) {
		if _, err := f.ReadAt(rec[:], int64(i)*indexRecord); err != nil {
			return 0, 0, false
		}
		return binary.LittleEndian.Uint32(rec[:4]), int(binary.LittleEndian.Uint16(rec[4:])), true
	}
	i := sort.Search(n, func(i int) bool {
		k, _, ok := at(i)
		return !ok || k >= h
	})
	var out []int
	for ; i < n; i++ {
		k, a, ok := at(i)
		if !ok || k != h {
			break
		}
		out = append(out, a)
	}
	return out
}

// add stores hash -> article entries, merged into the block files (a newer observation of
// the same name in the same block replaces the older one: it may have seen more of the
// post). It returns how many names were new; nothing is written once the index has
// reached its size limit.
func (x *HeaderIndex) add(group string, entries map[uint64]int) (added int, full bool, err error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	blocks := map[int]map[uint32]uint16{}
	for h, a := range entries {
		b := a / indexBlock
		if blocks[b] == nil {
			blocks[b] = map[uint32]uint16{}
		}
		blocks[b][recKey(h)] = uint16(a % indexBlock / indexStep)
	}
	dir := x.groupDir(group)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, false, err
	}
	for b, add := range blocks {
		if x.maxBytes > 0 && x.sizeLocked() >= x.maxBytes {
			return added, true, nil
		}
		path := filepath.Join(dir, strconv.Itoa(b)+indexExt)
		old, _ := os.ReadFile(path)
		recs := map[uint32]uint16{}
		for i := 0; i+indexRecord <= len(old); i += indexRecord {
			recs[binary.LittleEndian.Uint32(old[i:])] = binary.LittleEndian.Uint16(old[i+4:])
		}
		n, changed := 0, false
		for h, a := range add {
			was, ok := recs[h]
			if !ok {
				n++
			}
			if !ok || was != a {
				recs[h] = a
				changed = true
			}
		}
		if !changed {
			continue
		}
		keys := make([]uint32, 0, len(recs))
		for h := range recs {
			keys = append(keys, h)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		var buf bytes.Buffer
		buf.Grow(len(keys) * indexRecord)
		var rec [indexRecord]byte
		for _, h := range keys {
			binary.LittleEndian.PutUint32(rec[:4], h)
			binary.LittleEndian.PutUint16(rec[4:], recs[h])
			buf.Write(rec[:])
		}
		if err := writeFile(dir, path, buf.Bytes()); err != nil {
			return added, false, err
		}
		x.size += int64(buf.Len() - len(old))
		added += n
	}
	return added, false, nil
}

func writeFile(dir, path string, data []byte) error {
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	_, err = tmp.Write(data)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		os.Remove(tmp.Name())
	}
	return err
}

// Collector gathers the names of the subjects a scan reads and stores those seen at least
// twice when flushed, at the middle of the articles they were seen in: a later scan
// starting there reaches both ends of the post soonest. It flushes on its own when it
// holds too many names, to bound the memory. It is safe for concurrent use.
type Collector struct {
	ix    *HeaderIndex
	group string
	limit int
	mu    sync.Mutex
	seen  map[uint64]entry
	added int
	full  bool
	err   error
}

type entry struct {
	lo, hi int
	count  uint32
}

// Collector returns a collector for a scan of group.
func (x *HeaderIndex) Collector(group string) *Collector {
	return &Collector{ix: x, group: group, limit: 1_000_000, seen: map[uint64]entry{}}
}

// Add records the subject of article num.
func (c *Collector) Add(num int, subject []byte) {
	keys := subjectKeys(string(subject))
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range keys {
		h := keyHash(k)
		e := c.seen[h]
		if e.count == 0 || num < e.lo {
			e.lo = num
		}
		if num > e.hi {
			e.hi = num
		}
		e.count++
		c.seen[h] = e
	}
	if len(c.seen) >= c.limit {
		c.flushLocked()
	}
}

// Flush stores what was collected. It returns the names added so far, whether the size
// limit was reached, and the first write error.
func (c *Collector) Flush() (added int, full bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flushLocked()
	return c.added, c.full, c.err
}

func (c *Collector) flushLocked() {
	entries := map[uint64]int{}
	for h, e := range c.seen {
		if e.count >= 2 {
			entries[h] = e.lo + (e.hi-e.lo)/2
		}
	}
	c.seen = map[uint64]entry{}
	if len(entries) == 0 || c.full {
		return
	}
	n, full, err := c.ix.add(c.group, entries)
	c.added += n
	c.full = c.full || full
	if c.err == nil {
		c.err = err
	}
}

// Collect is Collector in the form the search uses.
func (x *HeaderIndex) Collect(group string) (add func(int, []byte), flush func() error) {
	c := x.Collector(group)
	return c.Add, func() error { _, _, err := c.Flush(); return err }
}
