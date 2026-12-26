package index

// Hand-written forms of the subject patterns (once regular expressions: they cost about
// 9 µs per subject, and every subject a search reads passes here). subject_test.go checks
// them against the expressions, which define the behaviour.

import (
	"regexp"
	"strings"
	"sync"
)

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

// isSpace: \s in RE2.
func isSpace(b byte) bool { return b == ' ' || b == '\t' || b == '\n' || b == '\f' || b == '\r' }

func isWord(b byte) bool { return isDigit(b) || b == '_' || (b|0x20 >= 'a' && b|0x20 <= 'z') }

// quoted: the first "…" with at least one character inside: start and end of the inner
// text, or ok false.
func quoted(s string) (open, from, to int, ok bool) {
	i := strings.IndexByte(s, '"')
	for i >= 0 {
		j := strings.IndexByte(s[i+1:], '"')
		if j < 0 {
			return 0, 0, 0, false
		}
		j += i + 1
		if j > i+1 {
			return i, i + 1, j, true
		}
		i = j
	}
	return 0, 0, 0, false
}

// hasSuffixFold: s ends with suf (ASCII letters in any case); the start of suf, or -1.
func hasSuffixFold(s, suf string) int {
	if len(s) < len(suf) || !strings.EqualFold(s[len(s)-len(suf):], suf) {
		return -1
	}
	return len(s) - len(suf)
}

// digitsBefore: the start of the run of digits ending at end (end itself if none).
func digitsBefore(s string, end int) int {
	i := end
	for i > 0 && isDigit(s[i-1]) {
		i--
	}
	return i
}

var plainSuffixes = []string{".par2", ".rar", ".7z", ".zip", ".nfo", ".sfv", ".srr", ".nzb", ".mkv",
	".mp4", ".avi", ".iso", ".bin", ".exe", ".jpg", ".png", ".txt"}

// suffixStart: where the earliest-starting archive or file suffix at the end of name
// begins, or -1 (the alternatives of the former nameSuffix expression).
func suffixStart(s string) int {
	best := -1
	take := func(i int) {
		if i >= 0 && (best < 0 || i < best) {
			best = i
		}
	}
	for _, x := range plainSuffixes {
		take(hasSuffixFold(s, x))
	}
	n := len(s)
	d := digitsBefore(s, n)                     // trailing digits s[d:n]
	if p := hasSuffixFold(s, ".par2"); p >= 0 { // .vol<d>+<d>.par2
		if a := digitsBefore(s, p); a < p && a > 0 && s[a-1] == '+' {
			if b := digitsBefore(s, a-1); b < a-1 {
				take(hasSuffixFold(s[:b], ".vol"))
			}
		}
	}
	if r := hasSuffixFold(s, ".rar"); r >= 0 { // .part<d>.rar
		if a := digitsBefore(s, r); a < r {
			take(hasSuffixFold(s[:a], ".part"))
		}
	}
	if d < n && d > 0 && s[d-1] == '.' { // .(7z|zip|rar).<d>
		for _, x := range []string{".7z", ".zip", ".rar"} {
			take(hasSuffixFold(s[:d-1], x))
		}
	}
	if l := n - d; (l == 2 || l == 3) && d >= 2 && s[d-1]|0x20 == 'r' && s[d-2] == '.' { // .r<dd[d]>
		take(d - 2)
	}
	if n >= 4 && n-d >= 3 && s[n-4] == '.' { // .<ddd>
		take(n - 4)
	}
	return best
}

// nameSuffix is still used for names with the Kelvin sign or the long s, which the
// expression's case folding treats as k and s (rare; this keeps the names exactly as before).
var nameSuffix = sync.OnceValue(func() *regexp.Regexp {
	return regexp.MustCompile(`(?i)(\.vol\d+\+\d+\.par2|\.part\d+\.rar|\.(7z|zip|rar)\.\d+|\.r\d{2,3}|\.\d{3}|\.par2|\.rar|\.7z|\.zip|\.nfo|\.sfv|\.srr|\.nzb|\.mkv|\.mp4|\.avi|\.iso|\.bin|\.exe|\.jpg|\.png|\.txt)$`)
})

func stripSuffixes(name string) string {
	if strings.Contains(name, "\u212A") || strings.Contains(name, "\u017F") {
		for {
			n := nameSuffix().ReplaceAllString(name, "")
			if n == name {
				return n
			}
			name = n
		}
	}
	for {
		i := suffixStart(name)
		if i < 0 {
			return name
		}
		name = name[:i]
	}
}

// fileCounterAt: the end of a file counter ([1/14], (1 of 14), …) starting at i, or -1.
func fileCounterAt(s string, i int) int {
	if i >= len(s) || (s[i] != '[' && s[i] != '(') {
		return -1
	}
	j := i + 1
	skipSpace := func() {
		for j < len(s) && isSpace(s[j]) {
			j++
		}
	}
	digits := func() bool {
		k := j
		for j < len(s) && isDigit(s[j]) {
			j++
		}
		return j > k
	}
	skipSpace()
	if !digits() {
		return -1
	}
	skipSpace()
	switch {
	case j < len(s) && s[j] == '/':
		j++
	case strings.HasPrefix(s[j:], "of"):
		j += 2
	default:
		return -1
	}
	skipSpace()
	if !digits() {
		return -1
	}
	skipSpace()
	if j < len(s) && (s[j] == ']' || s[j] == ')') {
		return j + 1
	}
	return -1
}

func removeFileCounters(s string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(s); i++ {
		if e := fileCounterAt(s, i); e >= 0 {
			b.WriteString(s[last:i])
			last, i = e, e-1
		}
	}
	if last == 0 {
		return s
	}
	b.WriteString(s[last:])
	return b.String()
}

// segCounterAt: the end of a segment counter "(12/40)" starting at i, or -1.
func segCounterAt(s string, i int) int {
	if i >= len(s) || s[i] != '(' {
		return -1
	}
	j := i + 1
	k := j
	for j < len(s) && isDigit(s[j]) {
		j++
	}
	if j == k || j >= len(s) || s[j] != '/' {
		return -1
	}
	j++
	k = j
	for j < len(s) && isDigit(s[j]) {
		j++
	}
	if j == k || j >= len(s) || s[j] != ')' {
		return -1
	}
	return j + 1
}

// removeSegCounters removes segment counters with the white space before them.
func removeSegCounters(s string) string {
	var b strings.Builder
	last := 0
	for i := 0; i < len(s); i++ {
		e := segCounterAt(s, i)
		if e < 0 {
			continue
		}
		start := i
		for start > last && isSpace(s[start-1]) {
			start--
		}
		b.WriteString(s[last:start])
		last, i = e, e-1
	}
	if last == 0 {
		return s
	}
	b.WriteString(s[last:])
	return b.String()
}

// removeYenc removes the word "yenc" in any case.
func removeYenc(s string) string {
	var b strings.Builder
	last := 0
	for i := 0; i+4 <= len(s); i++ {
		if !strings.EqualFold(s[i:i+4], "yenc") || (i > 0 && isWord(s[i-1])) || (i+4 < len(s) && isWord(s[i+4])) {
			continue
		}
		b.WriteString(s[last:i])
		last, i = i+4, i+3
	}
	if last == 0 {
		return s
	}
	b.WriteString(s[last:])
	return b.String()
}
