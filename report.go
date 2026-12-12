package main

import "sync"

type Report struct {
	TotalEvents    int
	TotalErrors    int
	EventsByType   map[string]int
	EventsByRegion map[string]int
	mu             sync.Mutex
}

func NewReport() *Report {
	return &Report{
		EventsByType:   make(map[string]int),
		EventsByRegion: make(map[string]int),
	}
}

func (r *Report) AddEvent(e Event) {
	r.TotalEvents++
	r.EventsByType[e.EventType]++
	r.EventsByRegion[e.Region]++
}

func (r *Report) AddEventSafe(e Event) {
	r.mu.Lock()
	r.TotalEvents++
	r.EventsByType[e.EventType]++
	r.EventsByRegion[e.Region]++
	r.mu.Unlock()
}

func (r *Report) AddError() {
	r.TotalErrors++
}

func (r *Report) AddErrorSafe() {
	r.mu.Lock()
	r.TotalErrors++
	r.mu.Unlock()
}
