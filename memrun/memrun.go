// Package memrun is the baseline: a plain runner that keeps everything in memory. It has the
// same graphs, handlers and retry limits, but no history, no leases and no way back after a
// crash. The benchmark compares against it.
package memrun

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/store"
	"github.com/sankrantisrikar/workflow-engine/worker"
)

// Runner runs workflows on goroutines.
type Runner struct {
	handlers map[string]worker.Handler
	mu       sync.Mutex
	more     *sync.Cond // The queue got longer.
	over     *sync.Cond // The last run ended.
	queue    []step
	open     int
	stopped  bool
	workers  sync.WaitGroup
	// Failed counts runs that used up their attempts.
	Failed int
}

type run struct {
	id      string
	input   json.RawMessage
	tasks   []flow.Task
	missing map[string]int // Needs that are not done yet, by task.
	left    int
	results map[string]json.RawMessage
	failed  bool
}

type step struct {
	run     *run
	task    flow.Task
	attempt int
}

// New starts the given number of workers. With 0 the runs only queue up until Work is called.
func New(workers int, handlers map[string]worker.Handler) *Runner {
	r := &Runner{handlers: handlers}
	r.more, r.over = sync.NewCond(&r.mu), sync.NewCond(&r.mu)
	r.Work(workers)
	return r
}

// Work adds workers.
func (r *Runner) Work(workers int) {
	for range workers {
		r.workers.Go(r.work)
	}
}

// Start queues a run.
func (r *Runner) Start(id string, d flow.Definition, input json.RawMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := &run{id: id, input: input, tasks: d.Tasks, missing: map[string]int{}, left: len(d.Tasks), results: map[string]json.RawMessage{}}
	r.open++
	for _, t := range d.Tasks {
		n.missing[t.ID] = len(t.Needs)
		if len(t.Needs) == 0 {
			r.push(step{n, t, 1})
		}
	}
}

func (r *Runner) push(s step) {
	r.queue = append(r.queue, s)
	r.more.Signal()
}

// Wait returns when all runs are over, and stops the workers.
func (r *Runner) Wait() {
	r.mu.Lock()
	for r.open > 0 {
		r.over.Wait()
	}
	r.stopped = true
	r.more.Broadcast()
	r.mu.Unlock()
	r.workers.Wait()
}

func (r *Runner) work() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		for len(r.queue) == 0 && !r.stopped {
			r.more.Wait()
		}
		if r.stopped {
			return
		}
		s := r.queue[0]
		r.queue = r.queue[1:]
		job := store.Job{Run: s.run.id, Task: s.task.ID, Kind: s.task.Kind, Attempt: s.attempt,
			Key: s.run.id + "/" + s.task.ID, Input: s.run.input, Results: map[string]json.RawMessage{}}
		for _, need := range s.task.Needs {
			job.Results[need] = s.run.results[need]
		}
		r.mu.Unlock()
		output, err := r.handlers[s.task.Kind](context.Background(), job)
		text, _ := json.Marshal(output)
		r.mu.Lock()
		r.finish(s, text, err)
	}
}

func (r *Runner) finish(s step, output json.RawMessage, err error) {
	n := s.run
	switch {
	case n.failed:
		return
	case err != nil && s.attempt < s.task.MaxAttempts:
		r.push(step{n, s.task, s.attempt + 1})
		return
	case err != nil:
		n.failed = true
		r.Failed++
		r.end()
		return
	}
	n.results[s.task.ID] = output
	n.left--
	if n.left == 0 {
		r.end()
		return
	}
	for _, t := range n.tasks {
		for _, need := range t.Needs {
			if need == s.task.ID {
				n.missing[t.ID]--
				if n.missing[t.ID] == 0 {
					r.push(step{n, t, 1})
				}
			}
		}
	}
}

func (r *Runner) end() {
	r.open--
	if r.open == 0 {
		r.over.Broadcast()
	}
}
