package match

// The subject parser is ported from github.com/Tensai75/subjectparser (MIT, Tensai75),
// unchanged in what it returns; the regular expressions are compiled once.

import (
	"regexp"
	"strconv"
	"strings"
)

// Subject is a parsed subject line.
type Subject struct {
	Subject       string // full subject
	Header        string // text before the file name (or the base file name)
	Filename      string // file name with extension
	Basefilename  string // file name without extension(s)
	File          int    // X in [X/Y]
	TotalFiles    int    // Y in [X/Y]
	Segment       int    // X in (X/Y)
	TotalSegments int    // Y in (X/Y)
	// FileCounter, SegmentCounter: the subject really has that counter. Without one the
	// numbers above are assumed to be 1 of 1, which says nothing about the rest of the post.
	FileCounter, SegmentCounter bool
}

var (
	reCounters = regexp.MustCompile(`(?i)(?:(?P<remainder>.*?) *(?:(?P<files>(?:"?\[|[<[]? *)(?P<file>\d+) */ *(?P<totalfiles>\d+) *(?:\]"?|[>\]])?)|(?P<segments>"?\((?P<segment>\d+) */ *(?P<totalsegments>\d+)\)"?))|.*$)`)
	reFileOf   = regexp.MustCompile(`(?i)(?:(?P<remainder1>.*?) *(?P<files>(?:\[|[<[]? *(?:file|datei)?) *(?P<file>\d+) *(?:of|von) *(?P<totalfiles>\d+) *(?:\]|[>\]])?)(?P<remainder2>.*$))`)
	reQuoted   = regexp.MustCompile(`(?i)^(?P<header>.*?)?[- ]*"+(?P<filename>(?P<basefilename>.*?)(?:\.(?P<extension>(?:7z\.)?(?:vol\d+\+\d+\.par2?|part\d+\.[^ "\.]*|[^ "\.]*\.\d+|[^ "\.]*)))?)"+`)
	reBare     = regexp.MustCompile(`(?i)^(?P<filename>(?P<basefilename>.*?)\.(?P<extension>(?:vol\d+\+\d+\.par2?|part\d+\.[^ "\.]*|[^ "\.]*\.\d+|[^ "\.]*))(?:[" ]|$))`)
)

// ParseSubject splits a subject into header, file name and counters.
func ParseSubject(s string) Subject {
	subject := Subject{Subject: strings.TrimSpace(s)}
	var remainder string
	matches := namedMatches(reCounters, subject.Subject)
	if matches != nil {
		for i := len(matches) - 1; i >= 0; i-- {
			m := matches[i]
			if subject.File == 0 && subject.Segment == 0 {
				if m["files"] != "" {
					subject.File, _ = strconv.Atoi(m["file"])
					subject.TotalFiles, _ = strconv.Atoi(m["totalfiles"])
				} else if m["segments"] != "" {
					subject.Segment, _ = strconv.Atoi(m["segment"])
					subject.TotalSegments, _ = strconv.Atoi(m["totalsegments"])
				}
			} else if subject.TotalFiles == 0 || subject.TotalSegments == 0 {
				if m["files"] != "" {
					if subject.TotalFiles != 0 {
						subject.Segment = subject.File
						subject.TotalSegments = subject.TotalFiles
					}
					if subject.TotalSegments == 0 {
						subject.Segment, _ = strconv.Atoi(m["file"])
						subject.TotalSegments, _ = strconv.Atoi(m["totalfiles"])
					} else {
						subject.File, _ = strconv.Atoi(m["file"])
						subject.TotalFiles, _ = strconv.Atoi(m["totalfiles"])
					}
				} else if m["segments"] != "" {
					if subject.TotalSegments != 0 {
						subject.File, _ = strconv.Atoi(m["segment"])
						subject.TotalFiles, _ = strconv.Atoi(m["totalsegments"])
					} else {
						subject.Segment, _ = strconv.Atoi(m["segment"])
						subject.TotalSegments, _ = strconv.Atoi(m["totalsegments"])
					}
				}
			}
		}
		for i := 0; i < len(matches); i++ {
			remainder = strings.TrimSpace(remainder + " " + strings.TrimSpace(matches[i]["remainder"]))
		}
	} else {
		remainder = subject.Subject
	}
	subject.SegmentCounter = subject.TotalSegments != 0
	if !subject.SegmentCounter {
		subject.Segment, subject.TotalSegments = 1, 1
	}
	subject.FileCounter = subject.TotalFiles != 0
	if subject.TotalFiles == 0 {
		m := namedMatches(reFileOf, remainder)
		if m != nil && m[0]["files"] != "" {
			subject.File, _ = strconv.Atoi(m[0]["file"])
			subject.TotalFiles, _ = strconv.Atoi(m[0]["totalfiles"])
			subject.FileCounter = subject.TotalFiles != 0
			remainder = strings.TrimSpace(strings.TrimSpace(m[0]["remainder1"]) + " " + strings.TrimSpace(m[0]["remainder2"]))
		} else {
			subject.File, subject.TotalFiles = 1, 1
		}
	}
	if m := namedMatches(reQuoted, remainder); m != nil {
		subject.Header = strings.Trim(m[0]["header"], " -")
		subject.Filename = strings.Trim(m[0]["filename"], " -")
		subject.Basefilename = strings.Trim(m[0]["basefilename"], " -")
	} else if m := namedMatches(reBare, remainder); m != nil {
		subject.Filename = strings.Trim(m[0]["filename"], " -")
		subject.Basefilename = strings.Trim(m[0]["basefilename"], " -")
	} else if subject.TotalFiles == 1 {
		subject.Filename = strings.Trim(remainder, " -")
		subject.Basefilename = strings.Trim(remainder, " -")
	}
	if subject.Header == "" && subject.Basefilename != "" {
		subject.Header = subject.Basefilename
	}
	return subject
}

func namedMatches(re *regexp.Regexp, s string) []map[string]string {
	all := re.FindAllStringSubmatch(s, -1)
	if all == nil {
		return nil
	}
	names := re.SubexpNames()
	out := make([]map[string]string, len(all))
	for i, match := range all {
		out[i] = make(map[string]string, len(names))
		for j, v := range match {
			if names[j] != "" {
				out[i][names[j]] = v
			}
		}
	}
	return out
}
