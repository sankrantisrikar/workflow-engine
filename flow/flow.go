// Package flow describes a workflow: which tasks it has, what each one waits for, and how
// often it may be tried.
package flow

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"regexp"
)

// Task is one step. All times are in milliseconds.
type Task struct {
	ID          string   `json:"id"`
	Kind        string   `json:"kind"`            // Which handler a worker uses.
	Needs       []string `json:"needs,omitempty"` // Tasks that must be done first.
	MaxAttempts int      `json:"max_attempts"`
	TimeoutMs   int64    `json:"timeout_ms"` // For one attempt.
	BackoffMs   int64    `json:"backoff_ms"` // Delay after the first failed attempt. It doubles each time.
	MaxDelayMs  int64    `json:"max_delay_ms"`
}

// Definition is one version of a workflow. A stored version never changes.
type Definition struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
	Tasks   []Task `json:"tasks"`
}

var validName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ValidName says whether a string can name a workflow, a run or a task. A slash is not
// allowed, so the idempotency key "run/task" cannot mean two things.
func ValidName(s string) bool { return validName.MatchString(s) }

// Parse reads a definition, fills in defaults and checks it.
func Parse(text []byte) (Definition, error) {
	var d Definition
	if err := json.Unmarshal(text, &d); err != nil {
		return d, fmt.Errorf("the definition is not valid JSON: %w", err)
	}
	d.fillDefaults()
	return d, d.Validate()
}

func (d *Definition) fillDefaults() {
	for i := range d.Tasks {
		t := &d.Tasks[i]
		if t.Kind == "" {
			t.Kind = t.ID
		}
		if t.MaxAttempts == 0 {
			t.MaxAttempts = 5
		}
		if t.TimeoutMs == 0 {
			t.TimeoutMs = 60_000
		}
		if t.BackoffMs == 0 {
			t.BackoffMs = 200
		}
		if t.MaxDelayMs == 0 {
			t.MaxDelayMs = 30_000
		}
	}
}

// Validate refuses a graph that could never finish.
func (d Definition) Validate() error {
	if !ValidName(d.Name) {
		return fmt.Errorf("workflow name %q must be 1 to 64 letters, digits, - or _", d.Name)
	}
	if d.Version < 1 {
		return errors.New("the version must be 1 or higher")
	}
	if len(d.Tasks) == 0 {
		return errors.New("a workflow needs at least one task")
	}
	known := map[string]bool{}
	for _, t := range d.Tasks {
		if !ValidName(t.ID) {
			return fmt.Errorf("task name %q must be 1 to 64 letters, digits, - or _", t.ID)
		}
		if known[t.ID] {
			return fmt.Errorf("two tasks are named %q", t.ID)
		}
		known[t.ID] = true
		if t.MaxAttempts < 1 || t.TimeoutMs < 1 || t.BackoffMs < 1 || t.MaxDelayMs < 1 {
			return fmt.Errorf("task %q: attempts, timeout and delays must be positive", t.ID)
		}
	}
	for _, t := range d.Tasks {
		seen := map[string]bool{}
		for _, need := range t.Needs {
			if !known[need] {
				return fmt.Errorf("task %q needs %q, which does not exist", t.ID, need)
			}
			if seen[need] {
				return fmt.Errorf("task %q needs %q twice", t.ID, need)
			}
			seen[need] = true
		}
	}
	return d.checkCycle()
}

// checkCycle removes tasks whose needs are met until nothing changes. What is left waits
// for itself.
func (d Definition) checkCycle() error {
	done := map[string]bool{}
	for progress := true; progress; {
		progress = false
		for _, t := range d.Tasks {
			if !done[t.ID] && all(t.Needs, done) {
				done[t.ID] = true
				progress = true
			}
		}
	}
	for _, t := range d.Tasks {
		if !done[t.ID] {
			return fmt.Errorf("task %q waits for itself through a cycle", t.ID)
		}
	}
	return nil
}

func all(names []string, set map[string]bool) bool {
	for _, n := range names {
		if !set[n] {
			return false
		}
	}
	return true
}

// Delay is the wait after a failed attempt (1 is the first). It doubles up to MaxDelayMs.
// Half of it depends on a hash of salt, so tasks that failed together come back apart.
func (t Task) Delay(attempt int, salt string) int64 {
	delay := t.BackoffMs
	for i := 1; i < attempt && delay < t.MaxDelayMs; i++ {
		delay *= 2
	}
	delay = min(delay, t.MaxDelayMs)
	h := fnv.New32a()
	fmt.Fprintf(h, "%s/%s/%d", salt, t.ID, attempt)
	half := delay / 2
	return delay - half + int64(h.Sum32())%(half+1)
}
