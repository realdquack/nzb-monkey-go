package main

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Tensai75/nzb-monkey-go/internal/testkit"
)

func TestDirectSearch(t *testing.T) {
	const first = 300_000
	base := time.Unix(1_700_000_000, 0)
	server := testkit.Start(t, testkit.Options{User: "u", Pass: "p", MaxConns: 8, Groups: []testkit.Group{{
		Name: "alt.binaries.test", First: 1, Last: 600_000, Article: func(n int) testkit.Article {
			a := testkit.DefaultArticle(n)
			a.Date = base.Add(time.Duration(n) * 200 * time.Millisecond)
			if k := n - first; k >= 0 && k < 60 {
				a.Subject = fmt.Sprintf(`[%d/3] - "wanted.part%d.rar" yEnc (%d/20)`, k/20+1, k/20+1, k%20+1)
			}
			return a
		}}}})
	host, port, _ := net.SplitHostPort(server.Addr())

	oldConf, oldArgs, oldResults, oldTemp := conf, args, results, tempPath
	t.Cleanup(func() {
		conf, args, results, tempPath = oldConf, oldArgs, oldResults, oldTemp
		nzbHandled, nzbHandledErr = false, nil
		delete(targets, "test")
		progress.reset()
	})
	t.Setenv("HOME", t.TempDir()) // for the cache
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("LocalAppData", t.TempDir())
	tempPath = t.TempDir()

	var pushed []string
	targets["test"] = Target{name: "test", push: func(nzb string, _ string) error {
		pushed = append(pushed, nzb)
		return nil
	}}
	portNumber, _ := strconv.Atoi(port)
	conf = Configuration{}
	conf.General.Targets = []string{"test"}
	conf.Directsearch = DirectSearch{Host: host, Port: portNumber, Username: "u", Password: "p", Connections: 8,
		Hours: 8, ForwardHours: 8, OneInstanceOnly: true, StopWhenComplete: true, Compression: true, Cache: true, CacheMaxMB: 10}
	args.Header, args.Title = "wanted", "wanted"
	args.Groups = []string{"alt.binaries.test"}
	args.UnixDate, args.IsTimestamp = base.Unix()+first/5-3600, true

	for run := range 2 { // the second one uses the cache
		pushed, nzbHandled = nil, false
		if err := nzbdirectsearch(SearchEngine{}, "Direct search"); err != nil {
			t.Fatal(err)
		}
		if len(pushed) != 1 || strings.Count(pushed[0], "<segment ") != 60 || !nzbHandled {
			t.Fatalf("run %d: %d NZBs, handled %v", run+1, len(pushed), nzbHandled)
		}
		if s := progress.snapshot(); s.Group != "alt.binaries.test" || s.Phase != "Downloading headers" {
			t.Fatalf("progress %+v", s)
		}
	}

	conf.Directsearch.Password = "wrong"
	pushed, nzbHandled = nil, false
	nzbdirectsearch(SearchEngine{}, "Direct search")
	if len(pushed) != 0 || nzbHandled {
		t.Fatal("found something with a wrong password")
	}
}
