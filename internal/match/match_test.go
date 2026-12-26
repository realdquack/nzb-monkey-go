package match

import (
	"fmt"
	"testing"
)

func TestMatcher(t *testing.T) {
	for _, c := range []struct {
		header, subject string
		want            bool
	}{
		{"Some.Post", `[1/3] - "some.post.part1.rar" yEnc (1/20)`, true},
		{"Some.Post", `[1/3] - "other.post.part1.rar" yEnc (1/20)`, false},
		{"Hörbuch-Sammlung – 2023", `Hrbuch-Sammlung  2023 [1/3] (1/2)`, true},
		{"Hörbuch-Sammlung – 2023", `Hörbuch-Sammlung – 2023 [1/3] (1/2)`, true},
		// nothing but "2023" would be left of these after dropping non-ASCII characters
		{"Фильм 2023", `Фильм 2023 [1/3] (1/2)`, true},
		{"Фильм 2023", `ФИЛЬМ 2023 [1/3] (1/2)`, true},
		{"Фильм 2023", `Something else 2023 [1/3] (1/2)`, false},
		{"фильм", `"фильм.rar" (1/2)`, true},
		{"", "anything", false},
	} {
		if got := NewMatcher(c.header).Match([]byte(c.subject)); got != c.want {
			t.Errorf("%q in %q: %v", c.header, c.subject, got)
		}
	}
}

func addPost(c *Completeness, format string, files, segments int, skip func(f, s int) bool) {
	for f := 1; f <= files; f++ {
		for s := 1; s <= segments; s++ {
			if skip == nil || !skip(f, s) {
				c.Add(ParseSubject(fmt.Sprintf(format, f, s)))
			}
		}
	}
}

func TestCompleteness(t *testing.T) {
	const counted = `post [%[1]d/3] - "post.part%[1]d.rar" yEnc (%[2]d/20)`
	c := NewCompleteness()
	addPost(c, counted, 3, 20, func(f, s int) bool { return f == 2 && s == 7 })
	if f, n := c.Progress(); c.Complete() || c.Settled() || f != 2 || n != 3 {
		t.Fatalf("one segment missing: complete %v, settled %v, %d/%d", c.Complete(), c.Settled(), f, n)
	}
	addPost(c, counted, 3, 20, nil) // again: duplicates change nothing
	if f, n := c.Progress(); !c.Complete() || f != 3 || n != 3 {
		t.Fatalf("not complete: %d/%d", f, n)
	}

	// without a file counter the first complete file is not the whole post
	const uncounted = `"post.part%[1]d.rar" yEnc (%[2]d/20)`
	c = NewCompleteness()
	addPost(c, uncounted, 1, 20, nil)
	if c.Complete() || !c.Settled() {
		t.Fatalf("uncounted: complete %v, settled %v", c.Complete(), c.Settled())
	}
	addPost(c, uncounted, 2, 20, func(f, s int) bool { return f == 2 && s > 5 })
	if c.Complete() || c.Settled() {
		t.Fatal("settled with an open file")
	}

	// a lone article is no reason to stop
	c = NewCompleteness()
	c.Add(ParseSubject(`post [1/1] - "post.nfo" yEnc (1/1)`))
	if c.Complete() || c.Settled() {
		t.Fatal("a single article ended the search")
	}
	c = NewCompleteness()
	c.Add(ParseSubject(`Re: post`))
	if c.Complete() || c.Settled() {
		t.Fatal("a message without counters ended the search")
	}
}
