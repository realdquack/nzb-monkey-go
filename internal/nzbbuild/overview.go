package nzbbuild

import (
	"errors"
	"strconv"
	"strings"
	"time"
)

// Overview is one parsed XOVER line.
type Overview struct {
	Number    int
	Subject   string
	From      string
	Date      time.Time // zero if the field cannot be parsed
	MessageID string
	Bytes     int
	Lines     int
}

// ErrOverview: the line is not a valid overview line.
var ErrOverview = errors.New("nzb: bad overview line")

// ParseOverview parses an XOVER line (number, subject, from, date, message-id,
// references, bytes, lines, ...).
func ParseOverview(line string) (Overview, error) {
	f := strings.SplitN(strings.TrimSpace(line), "\t", 9)
	if len(f) < 8 {
		return Overview{}, ErrOverview
	}
	var o Overview
	var err error
	if o.Number, err = strconv.Atoi(f[0]); err != nil {
		return Overview{}, ErrOverview
	}
	o.Subject, o.From, o.MessageID = f[1], f[2], f[4]
	o.Date, _ = ParseDate(f[3]) // a broken date is not fatal
	if f[6] != "" {
		if o.Bytes, err = strconv.Atoi(f[6]); err != nil {
			return Overview{}, ErrOverview
		}
	}
	if f[7] != "" {
		if o.Lines, err = strconv.Atoi(f[7]); err != nil {
			return Overview{}, ErrOverview
		}
	}
	return o, nil
}

// Date layouts of RFC 5322, section 3.3 (as in Go's net/mail, BSD licence, The Go
// Authors), tried in order.
var dateLayouts = func() []string {
	var out []string
	for _, dow := range []string{"", "Mon, "} {
		for _, day := range []string{"2", "02"} {
			for _, year := range []string{"2006", "06"} {
				for _, sec := range []string{":05", ""} {
					for _, zone := range []string{"-0700", "MST", "-0700 (MST)"} {
						out = append(out, dow+day+" Jan "+year+" 15:04"+sec+" "+zone)
					}
				}
			}
		}
	}
	return out
}()

// ParseDate parses an article date. A trailing comment like "-0800 (UTC)" is dropped: it
// would make time.Parse prefer the zone name over the numeric offset.
func ParseDate(date string) (time.Time, error) {
	date = strings.TrimSpace(date)
	if i := strings.LastIndex(date, " ("); i > 0 && strings.HasSuffix(date, ")") {
		date = date[:i]
	}
	for _, layout := range dateLayouts {
		if t, err := time.Parse(layout, date); err == nil {
			return t, nil
		}
	}
	return time.Time{}, errors.New("nzb: date cannot be parsed")
}
