package main

import (
	"sync"
	"sync/atomic"
	"time"
)

// scanProgress tracks the progress of the running search so it can be shown in the web interface.
// add is called for every scanned message and is therefore lock free.
type scanProgress struct {
	mu      sync.Mutex
	engine  string
	group   string
	phase   string
	started time.Time
	total   atomic.Int64
	current atomic.Int64
}

// ProgressSnapshot is the JSON representation of the search progress.
type ProgressSnapshot struct {
	Engine      string  `json:"engine"`
	Group       string  `json:"group,omitempty"`
	Phase       string  `json:"phase,omitempty"`
	Current     int64   `json:"current"`
	Total       int64   `json:"total"`
	Percent     float64 `json:"percent"`
	Elapsed     float64 `json:"elapsed"`     // seconds since the start of the phase
	Rate        float64 `json:"rate"`        // average iterations per second in this phase
	Remaining   float64 `json:"remaining"`   // estimated seconds left, 0 if unknown
	Determinate bool    `json:"determinate"` // false if no meaningful progress can be shown
}

var progress scanProgress

// reset clears the progress at the start of a new search
func (p *scanProgress) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.engine, p.group, p.phase = "", "", ""
	p.started = time.Now()
	p.total.Store(0)
	p.current.Store(0)
}

// setEngine is called when a search engine starts searching
func (p *scanProgress) setEngine(engine string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.engine, p.group, p.phase = engine, "", ""
	p.started = time.Now()
	p.total.Store(0)
	p.current.Store(0)
}

// setGroup is called when the direct search starts searching in a group
func (p *scanProgress) setGroup(group string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.group, p.phase = group, ""
	p.total.Store(0)
	p.current.Store(0)
}

// startPhase starts a phase with a known number of iterations
func (p *scanProgress) startPhase(phase string, total int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.phase = phase
	p.started = time.Now()
	p.current.Store(0)
	p.total.Store(total)
}

func (p *scanProgress) add(n int64) {
	p.current.Add(n)
}

func (p *scanProgress) snapshot() ProgressSnapshot {
	p.mu.Lock()
	s := ProgressSnapshot{
		Engine: p.engine,
		Group:  p.group,
		Phase:  p.phase,
	}
	started := p.started
	p.mu.Unlock()

	s.Current = p.current.Load()
	s.Total = p.total.Load()
	if !started.IsZero() {
		s.Elapsed = time.Since(started).Seconds()
	}
	if s.Total > 0 {
		s.Determinate = true
		// the message scanner may read a few more lines than estimated
		if s.Current > s.Total {
			s.Current = s.Total
		}
		s.Percent = float64(s.Current) / float64(s.Total) * 100
		if s.Elapsed > 0 {
			s.Rate = float64(s.Current) / s.Elapsed
		}
		if s.Rate > 0 {
			s.Remaining = float64(s.Total-s.Current) / s.Rate
		}
	}
	return s
}
