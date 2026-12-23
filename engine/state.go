package engine

import (
	"encoding/json"
	"fmt"

	"github.com/sankrantisrikar/workflow-engine/flow"
)

// Status of a run or a task.
type Status string

const (
	Waiting   Status = "waiting" // Another task must finish first.
	Ready     Status = "ready"   // Can start at ReadyAt. That is in the future during a retry delay.
	Running   Status = "running"
	Done      Status = "done"
	Failed    Status = "failed"
	Cancelled Status = "cancelled"
)

// Task is the current state of one task.
type Task struct {
	Spec       flow.Task       `json:"-"`
	Status     Status          `json:"status"`
	Attempt    int             `json:"attempt"`
	Token      int64           `json:"token,omitempty"` // The newest lease. An older one has no rights.
	Worker     string          `json:"worker,omitempty"`
	LeaseUntil int64           `json:"lease_until,omitempty"`
	TimeoutAt  int64           `json:"timeout_at,omitempty"`
	ReadyAt    int64           `json:"ready_at,omitempty"`
	Output     json.RawMessage `json:"output,omitempty"`
}

// Run is the state of one run, calculated from its events.
type Run struct {
	ID       string
	Workflow string
	Version  int
	Status   Status
	Input    json.RawMessage
	LastSeq  int64
	LastAt   int64

	Tasks []*Task // In the order of the definition.
	byID  map[string]*Task
	fresh []Event // Recorded since the last Replay, not stored yet.
}

// Replay calculates the state of a run from its history. The definition must be the version
// that the first event names.
func Replay(id string, def flow.Definition, history []Event) (*Run, error) {
	if len(history) == 0 || history[0].Kind != RunStarted {
		return nil, fmt.Errorf("run %s: the history does not begin with %s", id, RunStarted)
	}
	if first := history[0]; first.Workflow != def.Name || first.Version != def.Version {
		return nil, fmt.Errorf("run %s was started with %s version %d, not %s version %d",
			id, first.Workflow, first.Version, def.Name, def.Version)
	}
	r := newRun(id, def)
	for _, e := range history {
		if e.Seq != r.LastSeq+1 {
			return nil, fmt.Errorf("run %s: event %d follows event %d", id, e.Seq, r.LastSeq)
		}
		if err := r.apply(e); err != nil {
			return nil, fmt.Errorf("run %s, event %d: %w", id, e.Seq, err)
		}
	}
	return r, nil
}

func newRun(id string, def flow.Definition) *Run {
	r := &Run{ID: id, Workflow: def.Name, Version: def.Version, byID: map[string]*Task{}}
	for _, spec := range def.Tasks {
		t := &Task{Spec: spec, Status: Waiting}
		r.Tasks = append(r.Tasks, t)
		r.byID[spec.ID] = t
	}
	return r
}

// Task returns the task with this name, or nil.
func (r *Run) Task(id string) *Task { return r.byID[id] }

// Fresh returns the events that must be stored.
func (r *Run) Fresh() []Event { return r.fresh }

// record adds an event and changes the state through the same code that Replay uses.
// So the state in memory cannot differ from the state after a restart.
func (r *Run) record(e Event) {
	e.Seq = r.LastSeq + 1
	if e.Kind == TaskStarted {
		e.Token = e.Seq
	}
	if err := r.apply(e); err != nil {
		panic(err) // A rule in decide.go produced an event for a task that does not exist.
	}
	r.fresh = append(r.fresh, e)
}

func (r *Run) apply(e Event) error {
	r.LastSeq, r.LastAt = e.Seq, e.At
	switch e.Kind {
	case RunStarted:
		r.Status, r.Input = Running, e.Input
		r.unlock(e.At)
		return nil
	case RunCompleted:
		r.Status = Done
		return nil
	case RunFailed:
		r.close(Failed)
		return nil
	case RunCancelled:
		r.close(Cancelled)
		return nil
	}

	t := r.byID[e.Task]
	if t == nil {
		return fmt.Errorf("task %q is not in %s version %d", e.Task, r.Workflow, r.Version)
	}
	switch e.Kind {
	case TaskStarted:
		t.Status, t.Attempt, t.Token, t.Worker = Running, e.Attempt, e.Token, e.Worker
		t.LeaseUntil, t.TimeoutAt = e.LeaseUntil, e.TimeoutAt
	case LeaseExtended:
		t.LeaseUntil = e.LeaseUntil
	case TaskCompleted:
		t.Status, t.Output = Done, e.Output
		r.unlock(e.At)
	case AttemptFailed:
		t.Status, t.ReadyAt = Ready, e.RetryAt
		if e.RetryAt == 0 {
			t.Status = Failed
		}
	default:
		return fmt.Errorf("unknown event %q", e.Kind)
	}
	return nil
}

// unlock makes every task ready whose needs are now all done.
func (r *Run) unlock(at int64) {
	for _, t := range r.Tasks {
		if t.Status == Waiting && r.needsDone(t) {
			t.Status, t.ReadyAt = Ready, at
		}
	}
}

func (r *Run) needsDone(t *Task) bool {
	for _, need := range t.Spec.Needs {
		if r.byID[need].Status != Done {
			return false
		}
	}
	return true
}

// close ends the run and every task that has not ended yet.
func (r *Run) close(status Status) {
	r.Status = status
	for _, t := range r.Tasks {
		if t.Status != Done && t.Status != Failed {
			t.Status = Cancelled
		}
	}
}
