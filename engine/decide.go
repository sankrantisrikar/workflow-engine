package engine

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/sankrantisrikar/workflow-engine/flow"
)

var (
	// ErrLeaseLost means: this worker no longer holds the task. It must drop its result.
	ErrLeaseLost = errors.New("the lease is lost")
	// ErrNotReady means: the task cannot start now.
	ErrNotReady = errors.New("the task is not ready")
	// ErrRunOver means: the run has already ended in another way.
	ErrRunOver = errors.New("the run is already over")
)

// Start begins a new run. The version in the first event is the one the run keeps.
func Start(id string, def flow.Definition, input json.RawMessage, now int64) *Run {
	r := newRun(id, def)
	r.record(Event{At: now, Kind: RunStarted, Workflow: def.Name, Version: def.Version, Input: input})
	return r
}

// clamp keeps time from going backwards inside a run, for example after a clock correction.
func (r *Run) clamp(now int64) int64 { return max(now, r.LastAt) }

// Expire closes every attempt whose time is over. All other commands call it first, so a
// lease ends at its time and not when the scheduler happens to look.
func (r *Run) Expire(now int64) {
	now = r.clamp(now)
	for _, t := range r.Tasks {
		if t.Status != Running {
			continue
		}
		switch {
		case now >= t.TimeoutAt:
			r.endAttempt(t, now, ReasonTimeout, "", false)
		case now >= t.LeaseUntil:
			r.endAttempt(t, now, ReasonLease, "", false)
		}
	}
}

// Claim gives the task to a worker until now+lease. The token of the new lease is in the
// task's state.
func (r *Run) Claim(task, worker string, now, lease int64) error {
	now = r.clamp(now)
	r.Expire(now)
	t := r.byID[task]
	if t == nil || t.Status != Ready || t.ReadyAt > now {
		return ErrNotReady
	}
	timeout := now + t.Spec.TimeoutMs
	r.record(Event{At: now, Kind: TaskStarted, Task: task, Attempt: t.Attempt + 1, Worker: worker,
		LeaseUntil: min(now+lease, timeout), TimeoutAt: timeout})
	return nil
}

// holder returns the task if this token is its current lease.
func (r *Run) holder(task string, token int64) (*Task, error) {
	t := r.byID[task]
	if t == nil || t.Status != Running || t.Token != token {
		return nil, ErrLeaseLost
	}
	return t, nil
}

// Extend moves the end of the lease, but never past the timeout of the attempt.
func (r *Run) Extend(task string, token, now, lease int64) error {
	now = r.clamp(now)
	r.Expire(now)
	t, err := r.holder(task, token)
	if err != nil {
		return err
	}
	r.record(Event{At: now, Kind: LeaseExtended, Task: task, Attempt: t.Attempt, Token: token, Worker: t.Worker,
		LeaseUntil: min(now+lease, t.TimeoutAt)})
	return nil
}

// Complete stores the result of a task. A repeated request with the token that completed
// the task succeeds and changes nothing, because the first answer may have been lost.
func (r *Run) Complete(task string, token int64, output json.RawMessage, now int64) error {
	now = r.clamp(now)
	r.Expire(now)
	if t := r.byID[task]; t != nil && t.Status == Done && t.Token == token {
		return nil
	}
	t, err := r.holder(task, token)
	if err != nil {
		return err
	}
	r.record(Event{At: now, Kind: TaskCompleted, Task: task, Attempt: t.Attempt, Token: token, Worker: t.Worker, Output: output})
	for _, other := range r.Tasks {
		if other.Status != Done {
			return nil
		}
	}
	r.record(Event{At: now, Kind: RunCompleted})
	return nil
}

// Fail ends an attempt with an error. A permanent error is not tried again.
func (r *Run) Fail(task string, token int64, message string, permanent bool, now int64) error {
	now = r.clamp(now)
	r.Expire(now)
	t, err := r.holder(task, token)
	if err != nil {
		return err
	}
	r.endAttempt(t, now, ReasonError, message, permanent)
	return nil
}

// Cancel ends the run at once. Busy workers learn it when they next report.
func (r *Run) Cancel(now int64) error {
	now = r.clamp(now)
	r.Expire(now)
	switch r.Status {
	case Cancelled:
		return nil
	case Running:
		r.record(Event{At: now, Kind: RunCancelled})
		return nil
	}
	return ErrRunOver
}

// endAttempt plans the next attempt, or fails the run when none is left.
func (r *Run) endAttempt(t *Task, now int64, reason, message string, permanent bool) {
	e := Event{At: now, Kind: AttemptFailed, Task: t.Spec.ID, Attempt: t.Attempt, Token: t.Token, Worker: t.Worker,
		Reason: reason, Message: message}
	last := permanent || t.Attempt >= t.Spec.MaxAttempts
	if !last {
		e.RetryAt = now
		// A lost worker says nothing about the task itself, so only errors and timeouts wait.
		if reason != ReasonLease {
			e.RetryAt += t.Spec.Delay(t.Attempt, r.ID)
		}
	}
	r.record(e)
	if last {
		r.record(Event{At: now, Kind: RunFailed, Task: t.Spec.ID,
			Message: fmt.Sprintf("%s failed on attempt %d of %d: %s", t.Spec.ID, t.Attempt, t.Spec.MaxAttempts, reason)})
	}
}
