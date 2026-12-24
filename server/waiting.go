package server

import (
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/sankrantisrikar/workflow-engine/store"
)

// waiting is the queue of workers that found no task. A wake-up is only a hint to look
// again: a missed one costs at most one tick, and a needless one costs one query.
type waiting struct {
	mu    sync.Mutex
	bells []chan struct{}
}

func (w *waiting) add() chan struct{} {
	bell := make(chan struct{})
	w.mu.Lock()
	w.bells = append(w.bells, bell)
	w.mu.Unlock()
	return bell
}

// leave removes a worker that stops waiting. If its bell has already rung, the hint goes to
// the next worker.
func (w *waiting) leave(bell chan struct{}) {
	w.mu.Lock()
	i := slices.Index(w.bells, bell)
	if i >= 0 {
		w.bells = slices.Delete(w.bells, i, i+1)
	}
	w.mu.Unlock()
	if i < 0 {
		w.wake(1)
	}
}

// wake rings the first n bells.
func (w *waiting) wake(n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n = min(n, len(w.bells))
	for _, bell := range w.bells[:n] {
		close(bell)
	}
	w.bells = slices.Delete(w.bells, 0, n)
}

// Refusal is a message from a worker that no longer held the task.
type Refusal struct {
	At     int64       `json:"at"`
	Worker string      `json:"worker"`
	Action string      `json:"action"`
	Lease  store.Lease `json:"lease"`
}

const keptRefusals = 50

// seen remembers what workers did, for people to look at. Nothing depends on it, so it is
// not stored.
type seen struct {
	mu       sync.Mutex
	workers  map[string]int64
	refusals []Refusal
}

func (s *seen) worker(name string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.workers == nil {
		s.workers = map[string]int64{}
	}
	s.workers[name] = now.UnixMilli()
}

func (s *seen) refusal(r Refusal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refusals = append(s.refusals, r)
	if extra := len(s.refusals) - keptRefusals; extra > 0 {
		s.refusals = slices.Delete(s.refusals, 0, extra)
	}
}

func (s *seen) copy() (map[string]int64, []Refusal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	workers := map[string]int64{}
	maps.Copy(workers, s.workers)
	return workers, append([]Refusal{}, s.refusals...)
}
