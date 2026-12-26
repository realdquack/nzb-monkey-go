package index

import (
	"fmt"
	"testing"
	"time"

	"github.com/Tensai75/nzb-monkey-go/internal/search"
)

func TestHeaderIndex(t *testing.T) {
	dir := t.TempDir()
	add, flush := NewHeaderIndex(dir, "news.example.com", 10).Collect("a.b.test")
	for i := range 100 {
		add(59_820_000_000+i*10, fmt.Appendf(nil, `[%d/5] - "Some.Post.part%02d.rar" yEnc (%d/20)`, i/20+1, i/20+1, i%20+1))
	}
	add(5, []byte(`"seen.only.once.rar" yEnc (1/1)`))
	if err := flush(); err != nil {
		t.Fatal(err)
	}
	ix := NewHeaderIndex(dir, "news.example.com", 10) // as in the next search
	got := ix.Lookup("a.b.test", "some.post")
	if len(got) != 1 || got[0] < 59_820_000_000 || got[0] > 59_820_001_300 {
		t.Fatalf("found at %v", got)
	}
	if got := ix.Lookup("a.b.test", "seen.only.once"); len(got) != 0 {
		t.Fatalf("a name seen once was stored: %v", got)
	}
	if got := ix.Lookup("a.b.other", "some.post"); len(got) != 0 {
		t.Fatalf("found in another group: %v", got)
	}
}

func TestDateCache(t *testing.T) {
	dir := t.TempDir()
	day := time.Unix(1_700_000_000, 0)
	NewDateCache(dir, "host").Add("a.b.test", []search.DatePoint{{Article: 10, Date: day}, {Article: 99, Date: day.Add(48 * time.Hour)}})
	if got := NewDateCache(dir, "host").Points("a.b.test"); len(got) != 2 {
		t.Fatalf("%v", got)
	}
}
