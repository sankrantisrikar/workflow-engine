// Package audit checks a finished or running history against the promises of the engine.
// It reads only events and shares no code with the rules in package engine, so a mistake
// there does not hide itself here.
package audit

import (
	"fmt"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
)

type task struct {
	spec     flow.Task
	attempts int
	open     int64 // Token of the attempt that has not ended, or 0.
	done     bool
	retryAt  int64
	until    int64
}

// History returns the first broken promise, or nil.
func History(d flow.Definition, events []engine.Event) error {
	tasks := map[string]*task{}
	for _, spec := range d.Tasks {
		tasks[spec.ID] = &task{spec: spec}
	}
	var over bool
	var last engine.Event
	for i, e := range events {
		wrong := func(format string, args ...any) error {
			return fmt.Errorf("event %d (%s %s): %s", e.Seq, e.Kind, e.Task, fmt.Sprintf(format, args...))
		}
		if e.Seq != int64(i+1) {
			return wrong("it is at position %d", i+1)
		}
		if (i == 0) != (e.Kind == engine.RunStarted) {
			return wrong("a run starts once, with its first event")
		}
		if i == 0 && (e.Workflow != d.Name || e.Version != d.Version) {
			return wrong("the run belongs to %s version %d", e.Workflow, e.Version)
		}
		if e.At < last.At {
			return wrong("time goes backwards")
		}
		if over {
			return wrong("the run was already over")
		}
		last = e

		switch e.Kind {
		case engine.RunStarted:
			continue
		case engine.RunCompleted:
			over = true
			for id, t := range tasks {
				if !t.done {
					return wrong("%s is not done", id)
				}
			}
			continue
		case engine.RunFailed, engine.RunCancelled:
			over = true
			continue
		}

		t := tasks[e.Task]
		if t == nil {
			return wrong("version %d has no such task", d.Version)
		}
		if t.done {
			return wrong("the task was already done")
		}
		if e.Kind == engine.TaskStarted {
			for _, need := range t.spec.Needs {
				if !tasks[need].done {
					return wrong("it needs %s, which is not done", need)
				}
			}
			t.attempts++
			switch {
			case t.open != 0:
				return wrong("attempt with token %d has not ended: two workers hold the task", t.open)
			case t.attempts > t.spec.MaxAttempts:
				return wrong("more than %d attempts", t.spec.MaxAttempts)
			case e.Attempt != t.attempts:
				return wrong("attempt %d is numbered %d", t.attempts, e.Attempt)
			case e.At < t.retryAt:
				return wrong("it starts before its retry delay is over")
			case e.LeaseUntil > e.TimeoutAt:
				return wrong("the lease is longer than the timeout")
			}
			t.open, t.until = e.Token, e.LeaseUntil
			continue
		}

		// Everything else must come from the attempt that is open.
		if t.open == 0 || e.Token != t.open {
			return wrong("token %d is not the current lease (%d)", e.Token, t.open)
		}
		byTime := e.Reason == engine.ReasonLease || e.Reason == engine.ReasonTimeout
		if !byTime && e.At >= t.until {
			return wrong("accepted at %d, but the lease ended at %d", e.At, t.until)
		}
		if byTime && e.At < t.until {
			return wrong("closed at %d, but the lease ends at %d", e.At, t.until)
		}
		switch e.Kind {
		case engine.LeaseExtended:
			t.until = e.LeaseUntil
		case engine.TaskCompleted:
			t.open, t.done = 0, true
		case engine.AttemptFailed:
			t.open, t.retryAt = 0, e.RetryAt
		default:
			return wrong("unknown event")
		}
	}
	return nil
}

// Over says whether the run has ended.
func Over(events []engine.Event) bool {
	switch events[len(events)-1].Kind {
	case engine.RunCompleted, engine.RunFailed, engine.RunCancelled:
		return true
	}
	return false
}
