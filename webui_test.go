package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tensai75/nzbparser"
)

func TestApplyConfigValuesPreservesFile(t *testing.T) {
	raw := strings.ReplaceAll(defaultConfig(), "\n", "\r\n")
	updated, err := applyConfigValues(raw, map[string]map[string]string{
		"GENERAL":  {"target": "SABNZBD", "debug": "true"},
		"SABNZBD":  {"port": "9090", "nzbkey": `ab"c`},
		"EASYNEWS": {"password": " spaced "},
		"MISSING":  {"key": "ignored"},
	})
	if err != nil {
		t.Fatal(err)
	}

	before, after := strings.Split(raw, "\n"), strings.Split(updated, "\n")
	if len(before) != len(after) {
		t.Fatalf("line count changed from %d to %d", len(before), len(after))
	}
	changed := map[string]bool{}
	for i := range before {
		if before[i] != after[i] {
			changed[strings.TrimSpace(after[i])] = true
		}
	}
	for _, want := range []string{`target = "SABNZBD"`, `debug = true`, `port = 9090`, "nzbkey = `ab\"c`", `password = " spaced "`} {
		if !changed[want] {
			t.Errorf("expected changed line %q, got %v", want, changed)
		}
	}
	if len(changed) != 5 {
		t.Errorf("expected 5 changed lines, got %v", changed)
	}

	c, err := parseConfig([]byte(updated), t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if c.General.Target != "SABNZBD" || !c.General.Debug || c.Sabnzbd.Port != 9090 || c.Sabnzbd.Nzbkey != `ab"c` || c.Easynews.Password != " spaced " {
		t.Errorf("unexpected parsed values: %+v %+v %+v", c.General, c.Sabnzbd, c.Easynews)
	}
	if c.Webui.Port != 7999 || c.Webui.Host != "127.0.0.1" {
		t.Errorf("unexpected web interface defaults: %+v", c.Webui)
	}

	for _, invalid := range []string{"a\nb", "a\"b`c"} {
		if _, err := applyConfigValues(raw, map[string]map[string]string{"GENERAL": {"target": invalid}}); err == nil {
			t.Errorf("expected error for value %q", invalid)
		}
	}
}

func TestParseConfigForm(t *testing.T) {
	sections := parseConfigForm(defaultConfig())
	find := func(section, key string) configKey {
		for _, s := range sections {
			if s.Name == section {
				for _, k := range s.Keys {
					if k.Name == key {
						return k
					}
				}
			}
		}
		t.Fatalf("key %s.%s not found", section, key)
		return configKey{}
	}
	for _, tc := range []struct{ section, key, typ, value string }{
		{"GENERAL", "target", "text", "EXECUTE"},
		{"GENERAL", "categorize", "select", "off"},
		{"GENERAL", "debug", "bool", "false"},
		{"SABNZBD", "port", "number", "8080"},
		{"SABNZBD", "nzbkey", "password", ""},
		{"DIRECTSEARCH", "password", "password", ""},
		{"WEBUI", "api_key", "password", ""},
	} {
		k := find(tc.section, tc.key)
		if k.Type != tc.typ || k.Value != tc.value {
			t.Errorf("%s.%s: got type %q value %q, want %q %q", tc.section, tc.key, k.Type, k.Value, tc.typ, tc.value)
		}
	}
	if help := find("GENERAL", "success_wait_time").Help; !strings.Contains(help, "Seconds to wait") {
		t.Errorf("unexpected help text %q", help)
	}
}

const testNzb = `<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
 <file poster="p" date="1700000000" subject="test [1/1] - &quot;test.bin&quot; yEnc (1/1)">
  <groups><group>alt.binaries.test</group></groups>
  <segments><segment bytes="100" number="1">abc@test</segment></segments>
 </file>
</nzb>`

// setupWebUITest replaces the search engines and targets with fakes and returns a running web interface
func setupWebUITest(t *testing.T, settings WebUI, engine func(header string) error) (*webUI, *httptest.Server, *[]string) {
	t.Helper()
	dir := t.TempDir()
	confPath = filepath.Join(dir, "config.txt")
	cfg := strings.Replace(defaultConfig(), "nzbindex = 1\n", "nzbindex = 1\nfake = 1\n", 1)
	for _, e := range []string{"nzbindex = 1", "nzbking = 2", "binsearch = 3", "easynews = 4", "directsearch = 5"} {
		cfg = strings.Replace(cfg, e, e[:strings.Index(e, "=")]+"= 0", 1)
	}
	if err := os.WriteFile(confPath, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	pushed := []string{}
	origEngines, origTargets := searchEngines, targets
	searchEngines = SearchEngines{"fake": {name: "Fake", search: func(SearchEngine, string) error { return engine(args.Header) }}}
	targets = Targets{"EXECUTE": {name: "Fake target", push: func(nzb, category string) error {
		mu.Lock()
		defer mu.Unlock()
		pushed = append(pushed, fmt.Sprintf("%s|%s|%s", args.Title, args.Password, args.Category))
		return nil
	}}}
	t.Cleanup(func() { searchEngines, targets = origEngines, origTargets })

	if err := loadConfig(); err != nil {
		t.Fatal(err)
	}
	interactive = false
	w := &webUI{queue: newJobQueue(10), settings: settings}
	logHook = w.queue.appendLog
	t.Cleanup(func() { logHook = nil })
	go w.worker()
	server := httptest.NewServer(w.routes())
	t.Cleanup(server.Close)
	return w, server, &pushed
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestWebUIQueue(t *testing.T) {
	release := make(chan struct{})
	w, server, pushed := setupWebUITest(t, WebUI{}, func(header string) error {
		switch header {
		case "found":
			nzb, err := nzbparser.ParseString(testNzb)
			if err != nil {
				return err
			}
			processResult(nzb, "Fake")
			return nil
		case "slow":
			// simulate a long scan with progress until the job is cancelled
			progress.startPhase("Scanning messages", 1000)
			progress.add(250)
			close(release)
			<-searchCtx.Done()
			return searchCtx.Err()
		}
		return errors.New("no results found")
	})

	body := `{"nzblnks": ["nzblnk://?t=First&h=found&p=secret", "", "nzblnk://?h=missing", "nzblnk://?h=slow", "http://example.com", "nzblnk://?t=nothing"], "category": "movies"}`
	res, err := http.Post(server.URL+"/api/queue", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var queued struct {
		Queued []struct{ ID int64 }
		Errors []string
	}
	json.NewDecoder(res.Body).Decode(&queued)
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted || len(queued.Queued) != 3 || len(queued.Errors) != 2 {
		t.Fatalf("unexpected response %d: %+v", res.StatusCode, queued)
	}

	// the slow job reports its progress in the status
	<-release
	var status statusResponse
	waitFor(t, "progress of slow job", func() bool {
		res, err := http.Get(server.URL + "/api/status")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		status = statusResponse{}
		json.NewDecoder(res.Body).Decode(&status)
		return status.Current != nil && status.Current.Progress != nil && status.Current.Progress.Current == 250
	})
	if p := status.Current.Progress; p.Total != 1000 || p.Percent != 25 || p.Engine != "Fake" || !p.Determinate {
		t.Errorf("unexpected progress %+v", p)
	}
	if len(status.History) != 2 || status.History[0].Status != jobFailed || status.History[1].Status != jobDone {
		t.Fatalf("unexpected history %+v", status.History)
	}
	if got := *pushed; len(got) != 1 || got[0] != "First|secret|movies" {
		t.Errorf("unexpected pushed NZB files %v", got)
	}

	// plain text webhook while a job is running
	res, err = http.Post(server.URL+"/api/queue?apikey=x", "text/plain", strings.NewReader("nzblnk://?t=Plain&h=plain\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("plain text webhook: status %d", res.StatusCode)
	}

	// cancel the running job
	req, _ := http.NewRequest(http.MethodDelete, fmt.Sprintf("%s/api/jobs/%d", server.URL, status.Current.ID), nil)
	if res, err = http.DefaultClient.Do(req); err != nil || res.StatusCode != http.StatusNoContent {
		t.Fatalf("cancel failed: %v %v", err, res)
	}
	waitFor(t, "all jobs to finish", func() bool {
		s := w.queue.status()
		return s.Current == nil && len(s.Queue) == 0 && len(s.History) == 4
	})
	s := w.queue.status()
	if s.History[1].Status != jobCancelled || s.History[0].Title != "Plain" || s.History[0].Status != jobFailed {
		t.Errorf("unexpected history after cancel %+v", s.History)
	}

	job, ok := w.queue.get(s.History[3].ID)
	if !ok || !strings.Contains(fmt.Sprint(job.Log), "Using NZB file from Fake") {
		t.Errorf("expected log of first job, got %+v", job.Log)
	}
}

func TestWebUIConfigEndpoint(t *testing.T) {
	_, server, _ := setupWebUITest(t, WebUI{}, func(string) error { return nil })

	put := func(body string, contentType string) (int, map[string]any) {
		req, _ := http.NewRequest(http.MethodPut, server.URL+"/api/config", strings.NewReader(body))
		req.Header.Set("Content-Type", contentType)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var data map[string]any
		json.NewDecoder(res.Body).Decode(&data)
		return res.StatusCode, data
	}

	if code, _ := put(`{"values": {"GENERAL": {"success_wait_time": "7"}}}`, "text/plain"); code != http.StatusUnsupportedMediaType {
		t.Errorf("expected 415 for text/plain, got %d", code)
	}
	if code, data := put(`{"values": {"GENERAL": {"target": "NOPE"}}}`, "application/json"); code != http.StatusBadRequest {
		t.Errorf("expected invalid target to be rejected, got %d %v", code, data)
	}
	if code, data := put(`{"values": {"GENERAL": {"success_wait_time": "7"}}}`, "application/json"); code != http.StatusOK {
		t.Fatalf("save failed: %d %v", code, data)
	}
	saved, _ := os.ReadFile(confPath)
	if !strings.Contains(string(saved), "success_wait_time = 7\n") {
		t.Errorf("value not saved")
	}
	if code, data := put(`{"raw": "[GENERAL\nbroken"}`, "application/json"); code != http.StatusBadRequest {
		t.Errorf("expected broken raw config to be rejected, got %d %v", code, data)
	}
}

func TestWebUIAuth(t *testing.T) {
	handler := (&webUI{queue: newJobQueue(10), settings: WebUI{Username: "user", Password: "pw", ApiKey: "key"}}).routes()
	open := (&webUI{queue: newJobQueue(10)}).routes()

	for _, tc := range []struct {
		name    string
		handler http.Handler
		setup   func(r *http.Request)
		want    int
	}{
		{"no credentials", handler, func(r *http.Request) {}, http.StatusUnauthorized},
		{"wrong password", handler, func(r *http.Request) { r.SetBasicAuth("user", "nope") }, http.StatusUnauthorized},
		{"basic auth", handler, func(r *http.Request) { r.SetBasicAuth("user", "pw") }, http.StatusOK},
		{"api key header", handler, func(r *http.Request) { r.Header.Set("X-Api-Key", "key") }, http.StatusOK},
		{"api key query", handler, func(r *http.Request) { r.URL.RawQuery = "apikey=key" }, http.StatusOK},
		{"cross origin", handler, func(r *http.Request) { r.SetBasicAuth("user", "pw"); r.Header.Set("Origin", "http://evil.example") }, http.StatusForbidden},
		{"same origin", handler, func(r *http.Request) { r.SetBasicAuth("user", "pw"); r.Header.Set("Origin", "http://"+r.Host) }, http.StatusOK},
		{"open local", open, func(r *http.Request) { r.Host = "127.0.0.1:7999" }, http.StatusOK},
		{"open localhost", open, func(r *http.Request) { r.Host = "localhost:7999" }, http.StatusOK},
		{"open rebinding", open, func(r *http.Request) { r.Host = "evil.example:7999" }, http.StatusForbidden},
		{"hostname with auth", handler, func(r *http.Request) { r.Host = "nas.local:7999"; r.SetBasicAuth("user", "pw") }, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/status", nil)
			tc.setup(req)
			rec := httptest.NewRecorder()
			tc.handler.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("got %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
			}
			if tc.name == "no credentials" && rec.Header().Get("WWW-Authenticate") == "" {
				t.Error("missing WWW-Authenticate header")
			}
		})
	}
}

func TestInspectNzblnk(t *testing.T) {
	title, header, err := inspectNzblnk("NZBLNK://?t=My+Title&h=abc")
	if err != nil || title != "My Title" || header != "abc" {
		t.Errorf("got %q %q %v", title, header, err)
	}
	if _, _, err := inspectNzblnk("nzblnk://?t=x"); err == nil {
		t.Error("expected error for missing header")
	}
}
