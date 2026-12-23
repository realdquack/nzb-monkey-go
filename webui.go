package main

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed webui/index.html
var webuiIndex []byte

const (
	jobQueued    = "queued"
	jobRunning   = "running"
	jobDone      = "done"
	jobFailed    = "failed"
	jobCancelled = "cancelled"

	maxJobLogLines     = 2000
	statusLogLines     = 300
	maxRequestBodySize = 1 << 20
)

type LogLine struct {
	Time time.Time `json:"time"`
	Type string    `json:"type"`
	Text string    `json:"text"`
}

type Job struct {
	ID       int64             `json:"id"`
	Nzblnk   string            `json:"nzblnk"`
	Title    string            `json:"title"`
	Header   string            `json:"header"`
	Category string            `json:"category,omitempty"`
	Status   string            `json:"status"`
	Error    string            `json:"error,omitempty"`
	Added    time.Time         `json:"added"`
	Started  *time.Time        `json:"started,omitempty"`
	Finished *time.Time        `json:"finished,omitempty"`
	Log      []LogLine         `json:"log,omitempty"`
	Progress *ProgressSnapshot `json:"progress,omitempty"`

	cancel context.CancelFunc
}

// view returns a copy of the job for JSON output with at most logLines log lines (-1 = all)
func (j *Job) view(logLines int) Job {
	c := *j
	c.cancel = nil
	switch {
	case logLines == 0:
		c.Log = nil
	case logLines > 0 && len(j.Log) > logLines:
		c.Log = slices.Clone(j.Log[len(j.Log)-logLines:])
	default:
		c.Log = slices.Clone(j.Log)
	}
	return c
}

// jobQueue holds the queued, running and finished jobs. Jobs are processed one at a time
// because the search uses global state (arguments, configuration, results).
type jobQueue struct {
	mu         sync.Mutex
	nextID     int64
	queue      []*Job
	current    *Job
	history    []*Job // newest first
	maxHistory int
	wake       chan struct{}
}

func newJobQueue(maxHistory int) *jobQueue {
	if maxHistory <= 0 {
		maxHistory = 50
	}
	return &jobQueue{nextID: 1, maxHistory: maxHistory, wake: make(chan struct{}, 1)}
}

func (q *jobQueue) add(nzblnk, title, header, category string) Job {
	q.mu.Lock()
	job := &Job{
		ID:       q.nextID,
		Nzblnk:   nzblnk,
		Title:    title,
		Header:   header,
		Category: category,
		Status:   jobQueued,
		Added:    time.Now(),
	}
	q.nextID++
	q.queue = append(q.queue, job)
	view := job.view(0)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return view
}

// next blocks until a job is queued and marks it as running
func (q *jobQueue) next() (*Job, context.Context) {
	for {
		q.mu.Lock()
		if len(q.queue) > 0 {
			job := q.queue[0]
			q.queue = q.queue[1:]
			now := time.Now()
			ctx, cancel := context.WithCancel(context.Background())
			job.Status, job.Started, job.cancel = jobRunning, &now, cancel
			q.current = job
			q.mu.Unlock()
			return job, ctx
		}
		q.mu.Unlock()
		<-q.wake
	}
}

// finish moves the running job to the history
func (q *jobQueue) finish(job *Job, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	job.Finished = &now
	job.cancel()
	job.cancel = nil
	switch {
	case job.Status == jobCancelled:
	case err == nil:
		job.Status = jobDone
	case errors.Is(err, context.Canceled):
		job.Status = jobCancelled
	default:
		job.Status, job.Error = jobFailed, err.Error()
	}
	q.current = nil
	q.history = append([]*Job{job}, q.history...)
	if len(q.history) > q.maxHistory {
		q.history = q.history[:q.maxHistory]
	}
}

// appendLog adds a log line to the running job
func (q *jobQueue) appendLog(logType, text string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.current == nil || text == "" {
		return
	}
	q.current.Log = append(q.current.Log, LogLine{Time: time.Now(), Type: logType, Text: text})
	if len(q.current.Log) > maxJobLogLines {
		q.current.Log = slices.Delete(q.current.Log, 0, len(q.current.Log)-maxJobLogLines)
	}
}

// remove deletes a queued or finished job, or cancels the running job
func (q *jobQueue) remove(id int64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.current != nil && q.current.ID == id {
		q.current.Status = jobCancelled
		q.current.cancel()
		return true
	}
	match := func(j *Job) bool { return j.ID == id }
	if i := slices.IndexFunc(q.queue, match); i >= 0 {
		q.queue = slices.Delete(q.queue, i, i+1)
		return true
	}
	if i := slices.IndexFunc(q.history, match); i >= 0 {
		q.history = slices.Delete(q.history, i, i+1)
		return true
	}
	return false
}

func (q *jobQueue) clearHistory() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.history = nil
}

func (q *jobQueue) get(id int64) (Job, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.current != nil && q.current.ID == id {
		view := q.current.view(-1)
		snapshot := progress.snapshot()
		view.Progress = &snapshot
		return view, true
	}
	for _, list := range [][]*Job{q.queue, q.history} {
		for _, j := range list {
			if j.ID == id {
				return j.view(-1), true
			}
		}
	}
	return Job{}, false
}

type statusResponse struct {
	Version string `json:"version"`
	Current *Job   `json:"current"`
	Queue   []Job  `json:"queue"`
	History []Job  `json:"history"`
}

func (q *jobQueue) status() statusResponse {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := statusResponse{Version: appVersion, Queue: []Job{}, History: []Job{}}
	if q.current != nil {
		view := q.current.view(statusLogLines)
		snapshot := progress.snapshot()
		view.Progress = &snapshot
		s.Current = &view
	}
	for _, j := range q.queue {
		s.Queue = append(s.Queue, j.view(0))
	}
	for _, j := range q.history {
		s.History = append(s.History, j.view(0))
	}
	return s
}

// webUI is the web interface server
type webUI struct {
	queue    *jobQueue
	settings WebUI // settings at startup, changes require a restart
	baseArgs Args  // command line arguments that apply to every job
}

func startWebUI() {
	interactive = false

	w := &webUI{
		queue:    newJobQueue(conf.Webui.History),
		settings: conf.Webui,
		baseArgs: Args{Config: args.Config, Debug: args.Debug},
	}
	logHook = w.queue.appendLog
	go w.worker()

	addr := args.Listen
	if addr == "" {
		addr = net.JoinHostPort(w.settings.Host, strconv.Itoa(w.settings.Port))
	}

	fmt.Println()
	Log.Info("Starting web interface on %s", blue("http://"+addr))
	if w.settings.Username == "" && w.settings.Password == "" && w.settings.ApiKey == "" {
		if host, _, err := net.SplitHostPort(addr); err == nil {
			if ip := net.ParseIP(host); host == "" || (ip != nil && !ip.IsLoopback()) {
				Log.Warn("The web interface is reachable from other devices without authentication. Set a username and password in the [WEBUI] section!")
			}
		}
	}

	server := &http.Server{
		Addr:              addr,
		Handler:           w.routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	if err := server.ListenAndServe(); err != nil {
		Log.Error("Web interface: %s", err.Error())
		exit(1)
	}
}

// worker processes the queued jobs one after the other
func (w *webUI) worker() {
	for {
		job, ctx := w.queue.next()
		fmt.Println()
		fmt.Printf("   %s\n", yellow(fmt.Sprintf("Starting job #%d: %s", job.ID, job.Title)))
		err := w.runJob(job, ctx)
		w.queue.finish(job, err)
	}
}

func (w *webUI) runJob(job *Job, ctx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("internal error: %v", r)
			Log.Error(err.Error())
		}
	}()

	progress.reset()
	searchCtx = ctx

	args.Args = w.baseArgs
	args.Nzblnk, args.Category = job.Nzblnk, job.Category

	// reload the configuration so changes made in the web interface apply to the next job
	if err := loadConfig(); err != nil {
		Log.Error(err.Error())
		return err
	}
	if err := prepareArgs(&args.Args); err != nil {
		Log.Error(err.Error())
		return err
	}
	return search()
}

func (w *webUI) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", w.handleIndex)
	mux.HandleFunc("GET /api/status", w.handleStatus)
	mux.HandleFunc("POST /api/queue", w.handleEnqueue)
	mux.HandleFunc("GET /api/jobs/{id}", w.handleGetJob)
	mux.HandleFunc("DELETE /api/jobs/{id}", w.handleDeleteJob)
	mux.HandleFunc("DELETE /api/history", w.handleClearHistory)
	mux.HandleFunc("GET /api/config", w.handleGetConfig)
	mux.HandleFunc("PUT /api/config", w.handlePutConfig)
	return w.protect(mux)
}

// protect checks the authentication and rejects cross site requests
func (w *webUI) protect(next http.Handler) http.Handler {
	basicAuth := w.settings.Username != "" || w.settings.Password != ""
	noAuth := !basicAuth && w.settings.ApiKey == ""
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		// browsers send an Origin header with cross site requests: only allow our own pages
		if origin := r.Header.Get("Origin"); origin != "" {
			if u, err := url.Parse(origin); err != nil || u.Host != r.Host {
				jsonError(rw, http.StatusForbidden, "cross-origin requests are not allowed")
				return
			}
		}
		// without authentication only accept local host names to prevent DNS rebinding attacks
		if noAuth && !isIPOrLocalhost(r.Host) {
			jsonError(rw, http.StatusForbidden, "access by host name requires a username and password in the [WEBUI] section of the configuration")
			return
		}
		if noAuth || w.authorized(r) {
			rw.Header().Set("X-Content-Type-Options", "nosniff")
			rw.Header().Set("X-Frame-Options", "DENY")
			next.ServeHTTP(rw, r)
			return
		}
		// the page itself is public if only an API key is set (the page then asks for it)
		if !basicAuth && r.Method == http.MethodGet && r.URL.Path == "/" {
			next.ServeHTTP(rw, r)
			return
		}
		if basicAuth {
			rw.Header().Set("WWW-Authenticate", `Basic realm="NZB Monkey Go", charset="UTF-8"`)
		}
		jsonError(rw, http.StatusUnauthorized, "unauthorized")
	})
}

func (w *webUI) authorized(r *http.Request) bool {
	equal := func(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }
	if key := w.settings.ApiKey; key != "" {
		given := r.Header.Get("X-Api-Key")
		if given == "" {
			given = r.URL.Query().Get("apikey")
		}
		if given != "" && equal(given, key) {
			return true
		}
	}
	if w.settings.Username != "" || w.settings.Password != "" {
		if user, pass, ok := r.BasicAuth(); ok {
			// evaluate both to avoid leaking which one was wrong through timing
			userOK, passOK := equal(user, w.settings.Username), equal(pass, w.settings.Password)
			return userOK && passOK
		}
	}
	return false
}

func isIPOrLocalhost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	return strings.EqualFold(host, "localhost") || net.ParseIP(host) != nil
}

func (w *webUI) handleIndex(rw http.ResponseWriter, r *http.Request) {
	rw.Header().Set("Content-Type", "text/html; charset=utf-8")
	rw.Header().Set("Cache-Control", "no-cache")
	rw.Write(webuiIndex)
}

func (w *webUI) handleStatus(rw http.ResponseWriter, r *http.Request) {
	writeJSON(rw, http.StatusOK, w.queue.status())
}

func (w *webUI) handleGetJob(rw http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		jsonError(rw, http.StatusBadRequest, "invalid job id")
		return
	}
	job, ok := w.queue.get(id)
	if !ok {
		jsonError(rw, http.StatusNotFound, "job not found")
		return
	}
	writeJSON(rw, http.StatusOK, job)
}

func (w *webUI) handleDeleteJob(rw http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		jsonError(rw, http.StatusBadRequest, "invalid job id")
		return
	}
	if !w.queue.remove(id) {
		jsonError(rw, http.StatusNotFound, "job not found")
		return
	}
	rw.WriteHeader(http.StatusNoContent)
}

func (w *webUI) handleClearHistory(rw http.ResponseWriter, r *http.Request) {
	w.queue.clearHistory()
	rw.WriteHeader(http.StatusNoContent)
}

// handleEnqueue adds one or more NZBLNKs to the queue. Accepted are
//   - JSON: {"nzblnk": "...", "nzblnks": ["...", ...], "category": "..."}
//   - form values or query parameters: nzblnk (repeatable) and category
//   - plain text: one NZBLNK per line
func (w *webUI) handleEnqueue(rw http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(rw, r.Body, maxRequestBodySize)

	var links []string
	category := r.URL.Query().Get("category")
	links = append(links, r.URL.Query()["nzblnk"]...)

	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	switch mediaType {
	case "application/json":
		var body struct {
			Nzblnk   string   `json:"nzblnk"`
			Nzblnks  []string `json:"nzblnks"`
			Category string   `json:"category"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			jsonError(rw, http.StatusBadRequest, "invalid JSON: "+err.Error())
			return
		}
		links = append(links, body.Nzblnk)
		links = append(links, body.Nzblnks...)
		if body.Category != "" {
			category = body.Category
		}
	case "application/x-www-form-urlencoded", "multipart/form-data":
		if err := r.ParseMultipartForm(maxRequestBodySize); err != nil && !errors.Is(err, http.ErrNotMultipart) {
			jsonError(rw, http.StatusBadRequest, "invalid form data: "+err.Error())
			return
		}
		links = append(links, r.PostForm["nzblnk"]...)
		if c := r.PostForm.Get("category"); c != "" {
			category = c
		}
	case "text/plain", "":
		data, err := io.ReadAll(r.Body)
		if err != nil {
			jsonError(rw, http.StatusBadRequest, err.Error())
			return
		}
		links = append(links, string(data))
	default:
		jsonError(rw, http.StatusUnsupportedMediaType, "unsupported content type: "+mediaType)
		return
	}

	type queued struct {
		ID    int64  `json:"id"`
		Title string `json:"title"`
	}
	response := struct {
		Queued []queued `json:"queued"`
		Errors []string `json:"errors,omitempty"`
	}{Queued: []queued{}}

	for _, value := range links {
		for line := range strings.Lines(value) {
			link := strings.TrimSpace(line)
			if link == "" {
				continue
			}
			title, header, err := inspectNzblnk(link)
			if err != nil {
				response.Errors = append(response.Errors, fmt.Sprintf("%s: %s", link, err.Error()))
				continue
			}
			job := w.queue.add(link, title, header, strings.TrimSpace(category))
			response.Queued = append(response.Queued, queued{ID: job.ID, Title: job.Title})
			fmt.Printf("   Queued job #%d: %s\n", job.ID, job.Title)
		}
	}

	if len(response.Queued) == 0 {
		if len(response.Errors) == 0 {
			response.Errors = append(response.Errors, "no NZBLNK provided")
		}
		writeJSON(rw, http.StatusBadRequest, response)
		return
	}
	writeJSON(rw, http.StatusAccepted, response)
}

// inspectNzblnk validates a NZBLNK and returns its title and header
func inspectNzblnk(link string) (title string, header string, err error) {
	if !strings.HasPrefix(strings.ToLower(link), "nzblnk:") {
		return "", "", errors.New("not a NZBLNK URI")
	}
	u, err := url.Parse(link)
	if err != nil {
		return "", "", errors.New("invalid NZBLNK URI")
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return "", "", errors.New("invalid NZBLNK URI")
	}
	header = strings.TrimSpace(query.Get("h"))
	if header == "" {
		return "", "", errors.New("missing 'h' parameter")
	}
	title = strings.TrimSpace(query.Get("t"))
	if title == "" {
		title = header
	}
	return title, header, nil
}

type configResponse struct {
	Path     string          `json:"path"`
	Raw      string          `json:"raw"`
	Sections []configSection `json:"sections"`
	Warnings []string        `json:"warnings,omitempty"`
}

func (w *webUI) handleGetConfig(rw http.ResponseWriter, r *http.Request) {
	raw, err := os.ReadFile(confPath)
	if err != nil {
		jsonError(rw, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(rw, http.StatusOK, configResponse{
		Path:     confPath,
		Raw:      string(raw),
		Sections: parseConfigForm(string(raw)),
	})
}

// handlePutConfig saves the configuration, either as raw file content or as changed values
// ({"values": {"SECTION": {"key": "value"}}}) that are written into the existing file.
func (w *webUI) handlePutConfig(rw http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(rw, r.Body, maxRequestBodySize)
	if mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mediaType != "application/json" {
		jsonError(rw, http.StatusUnsupportedMediaType, "content type must be application/json")
		return
	}
	var body struct {
		Raw    *string                      `json:"raw"`
		Values map[string]map[string]string `json:"values"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		jsonError(rw, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}

	current, err := os.ReadFile(confPath)
	if err != nil {
		jsonError(rw, http.StatusInternalServerError, err.Error())
		return
	}
	var updated string
	switch {
	case body.Raw != nil:
		updated = *body.Raw
	case body.Values != nil:
		if updated, err = applyConfigValues(string(current), body.Values); err != nil {
			jsonError(rw, http.StatusBadRequest, err.Error())
			return
		}
	default:
		jsonError(rw, http.StatusBadRequest, "either raw or values must be provided")
		return
	}

	// validate before saving
	var warnings []string
	if _, err := parseConfig([]byte(updated), func(format string, a ...any) {
		warnings = append(warnings, fmt.Sprintf(format, a...))
	}); err != nil {
		jsonError(rw, http.StatusBadRequest, err.Error())
		return
	}

	if err := writeFileAtomic(confPath, []byte(updated)); err != nil {
		jsonError(rw, http.StatusInternalServerError, "unable to save configuration: "+err.Error())
		return
	}
	fmt.Printf("   Configuration saved via web interface\n")

	writeJSON(rw, http.StatusOK, configResponse{
		Path:     confPath,
		Raw:      updated,
		Sections: parseConfigForm(updated),
		Warnings: warnings,
	})
}

// writeFileAtomic replaces the file at path, keeping its permissions
func writeFileAtomic(path string, data []byte) error {
	mode := os.FileMode(0644)
	if info, err := os.Stat(path); err == nil {
		mode = info.Mode().Perm()
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp.Name(), mode); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func writeJSON(rw http.ResponseWriter, status int, v any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.Header().Set("Cache-Control", "no-store")
	rw.WriteHeader(status)
	json.NewEncoder(rw).Encode(v)
}

func jsonError(rw http.ResponseWriter, status int, message string) {
	writeJSON(rw, status, map[string]string{"error": message})
}
