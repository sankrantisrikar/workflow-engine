// Package engine holds the rules of a run. It is pure: time comes in as a parameter, and
// nothing here reads a clock, a file or the network. That is what makes it testable.
package engine

import "encoding/json"

// Kind says what happened.
type Kind string

const (
	RunStarted    Kind = "run_started"
	TaskStarted   Kind = "task_started" // A worker got a lease.
	LeaseExtended Kind = "lease_extended"
	TaskCompleted Kind = "task_completed"
	AttemptFailed Kind = "attempt_failed"
	RunCompleted  Kind = "run_completed"
	RunFailed     Kind = "run_failed"
	RunCancelled  Kind = "run_cancelled"
)

// Reasons for AttemptFailed.
const (
	ReasonError   = "error"
	ReasonLease   = "lease_expired"
	ReasonTimeout = "timeout"
)

// Event is one line of a run's history. Events are added, never changed.
// All times are milliseconds since 1970.
type Event struct {
	Seq  int64 `json:"seq"` // 1, 2, 3 ... within the run.
	At   int64 `json:"at"`
	Kind Kind  `json:"kind"`

	// RunStarted
	Workflow string          `json:"workflow,omitempty"`
	Version  int             `json:"version,omitempty"`
	Input    json.RawMessage `json:"input,omitempty"`

	// Task events
	Task       string          `json:"task,omitempty"`
	Attempt    int             `json:"attempt,omitempty"`
	Token      int64           `json:"token,omitempty"` // Seq of the TaskStarted event that gave the lease.
	Worker     string          `json:"worker,omitempty"`
	LeaseUntil int64           `json:"lease_until,omitempty"`
	TimeoutAt  int64           `json:"timeout_at,omitempty"`
	Output     json.RawMessage `json:"output,omitempty"`
	Reason     string          `json:"reason,omitempty"`
	Message    string          `json:"message,omitempty"`
	RetryAt    int64           `json:"retry_at,omitempty"` // Zero: no attempt is left.
}
