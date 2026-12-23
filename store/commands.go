package store

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
)

// Job is a task that a worker may do now.
type Job struct {
	Run      string `json:"run"`
	Workflow string `json:"workflow"`
	Version  int    `json:"version"`
	Task     string `json:"task"`
	Kind     string `json:"kind"`
	Attempt  int    `json:"attempt"`
	Token    int64  `json:"token"`
	// Durations, not times, because the worker's clock may differ from the server's.
	LeaseMs   int64 `json:"lease_ms"`
	TimeoutMs int64 `json:"timeout_ms"`
	// Key is the same for every attempt. Send it with each effect, so that a receiver can
	// recognise a repetition.
	Key     string                     `json:"idempotency_key"`
	Input   json.RawMessage            `json:"input,omitempty"`   // Of the run.
	Results map[string]json.RawMessage `json:"results,omitempty"` // Of the tasks this one needed.
}

// Lease names one attempt. Only the newest token of a task is accepted.
type Lease struct {
	Run   string `json:"run"`
	Task  string `json:"task"`
	Token int64  `json:"token"`
}

// Lease returns the part of the job that a worker must show again.
func (j Job) Lease() Lease { return Lease{j.Run, j.Task, j.Token} }

// Define stores a new version. Storing the same content again is fine. Changing a stored
// version is refused, because runs depend on it.
func (t *Tx) Define(d flow.Definition) error {
	if err := d.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(d)
	if err != nil {
		return err
	}
	old, err := t.Definition(d.Name, d.Version)
	if err == nil {
		if stored, _ := json.Marshal(old); string(stored) != string(body) {
			return fmt.Errorf("workflow %q version %d: %w", d.Name, d.Version, ErrConflict)
		}
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	return t.write("add definition", `INSERT INTO definitions (name, version, body) VALUES (?, ?, ?)`, d.Name, d.Version, body)
}

// Start begins a run. The caller chooses the ID, so a repeated request finds the first run
// instead of starting a second one. Version 0 means the highest.
func (t *Tx) Start(id, workflow string, version int, input json.RawMessage, now int64) error {
	if !flow.ValidName(id) {
		return fmt.Errorf("run name %q must be 1 to 64 letters, digits, - or _", id)
	}
	input, err := normal(input)
	if err != nil {
		return err
	}
	switch history, err := t.History(id); {
	case err == nil:
		first := history[0]
		if first.Workflow != workflow || (version != 0 && first.Version != version) || string(first.Input) != string(input) {
			return fmt.Errorf("run %q: %w", id, ErrConflict)
		}
		return nil
	case !errors.Is(err, ErrNotFound):
		return err
	}
	d, err := t.Definition(workflow, version)
	if err != nil {
		return err
	}
	return t.save(engine.Start(id, d, input, now), nil)
}

// normal removes differences in spacing, so that the same input compares as equal.
func normal(input json.RawMessage) (json.RawMessage, error) {
	if len(input) == 0 {
		return nil, nil
	}
	text, err := json.Marshal(input)
	if err != nil {
		return nil, fmt.Errorf("the input is not valid JSON: %w", err)
	}
	return text, nil
}

// Claim gives the oldest ready task of the given kinds to a worker. The answer is nil when
// nothing is ready.
func (t *Tx) Claim(worker string, kinds []string, now, lease int64) (*Job, error) {
	wanted, err := json.Marshal(kinds)
	if err != nil {
		return nil, err
	}
	for {
		var run, task string
		err := t.query(func(scan func(...any) error) error { return scan(&run, &task) },
			`SELECT run_id, task FROM open_tasks
			 WHERE status = 'ready' AND due <= ? AND kind IN (SELECT value FROM json_each(?))
			 ORDER BY due, run_id, task LIMIT 1`, now, string(wanted))
		if err != nil || run == "" {
			return nil, err
		}
		var job *Job
		err = t.change(run, func(r *engine.Run) error {
			if err := r.Claim(task, worker, now, lease); err != nil {
				return err
			}
			job = newJob(r, task)
			return nil
		})
		// Not ready any more: closing an expired attempt has just failed the whole run.
		// Its tasks have left the table, so the next round finds another one.
		if !errors.Is(err, engine.ErrNotReady) {
			return job, err
		}
	}
}

func newJob(r *engine.Run, task string) *Job {
	t := r.Task(task)
	job := &Job{Run: r.ID, Workflow: r.Workflow, Version: r.Version, Task: task, Kind: t.Spec.Kind,
		Attempt: t.Attempt, Token: t.Token, LeaseMs: t.LeaseUntil - r.LastAt, TimeoutMs: t.TimeoutAt - r.LastAt,
		Key: r.ID + "/" + task, Input: r.Input, Results: map[string]json.RawMessage{}}
	for _, need := range t.Spec.Needs {
		job.Results[need] = r.Task(need).Output
	}
	return job
}

// Extend keeps a lease alive.
func (t *Tx) Extend(l Lease, now, lease int64) error {
	return t.change(l.Run, func(r *engine.Run) error { return r.Extend(l.Task, l.Token, now, lease) })
}

// Complete stores the result of a task.
func (t *Tx) Complete(l Lease, output json.RawMessage, now int64) error {
	return t.change(l.Run, func(r *engine.Run) error { return r.Complete(l.Task, l.Token, output, now) })
}

// Fail ends an attempt with an error.
func (t *Tx) Fail(l Lease, message string, permanent bool, now int64) error {
	return t.change(l.Run, func(r *engine.Run) error { return r.Fail(l.Task, l.Token, message, permanent, now) })
}

// Cancel ends a run.
func (t *Tx) Cancel(run string, now int64) error {
	return t.change(run, func(r *engine.Run) error { return r.Cancel(now) })
}

// Expire closes attempts whose time is over, in at most limit runs. It returns how many
// runs it looked at.
func (t *Tx) Expire(now int64, limit int) (int, error) {
	var runs []string
	err := t.query(func(scan func(...any) error) error {
		var run string
		err := scan(&run)
		runs = append(runs, run)
		return err
	}, `SELECT DISTINCT run_id FROM open_tasks WHERE status = 'running' AND due <= ? LIMIT ?`, now, limit)
	for _, run := range runs {
		if err == nil {
			err = t.change(run, func(r *engine.Run) error { r.Expire(now); return nil })
		}
	}
	return len(runs), err
}

// ReadyCount returns how many tasks could start now.
func (t *Tx) ReadyCount(now int64) (n int, err error) {
	err = t.query(func(scan func(...any) error) error { return scan(&n) },
		`SELECT count(*) FROM open_tasks WHERE status = 'ready' AND due <= ?`, now)
	return n, err
}

// change loads a run, lets the engine decide, and stores the new events. It stores them
// also when the command is refused: the engine may have closed an expired attempt first.
func (t *Tx) change(run string, command func(*engine.Run) error) error {
	r, err := t.Load(run)
	if err != nil {
		return err
	}
	before := indexRows(r)
	refused := command(r)
	if err := t.save(r, before); err != nil {
		return err
	}
	return refused
}

// save appends the new events and updates the lookup tables where they changed.
func (t *Tx) save(r *engine.Run, before map[string]indexRow) error {
	events := r.Fresh()
	for _, e := range events {
		body, err := json.Marshal(e)
		if err != nil {
			return t.fail(err)
		}
		if err := t.write("append "+string(e.Kind), `INSERT INTO events (run_id, seq, body) VALUES (?, ?, ?)`, r.ID, e.Seq, body); err != nil {
			return err
		}
		if e.Kind == engine.RunStarted {
			t.write("add run", `INSERT INTO runs (run_id, workflow, version, status, started_at) VALUES (?, ?, ?, ?, ?)`,
				r.ID, r.Workflow, r.Version, r.Status, e.At)
		}
	}
	if len(events) > 0 && r.Status != engine.Running {
		t.write("update run", `UPDATE runs SET status = ? WHERE run_id = ?`, r.Status, r.ID)
	}
	return t.saveIndex(r, before)
}

type indexRow struct {
	Kind   string
	Status engine.Status
	Due    int64
}

// indexRows returns what open_tasks must hold for this run.
func indexRows(r *engine.Run) map[string]indexRow {
	rows := map[string]indexRow{}
	for _, task := range r.Tasks {
		switch task.Status {
		case engine.Ready:
			rows[task.Spec.ID] = indexRow{task.Spec.Kind, task.Status, task.ReadyAt}
		case engine.Running:
			rows[task.Spec.ID] = indexRow{task.Spec.Kind, task.Status, task.LeaseUntil}
		}
	}
	return rows
}

func (t *Tx) saveIndex(r *engine.Run, before map[string]indexRow) error {
	after := indexRows(r)
	for _, task := range r.Tasks { // Definition order, so that a simulation repeats exactly.
		id := task.Spec.ID
		old, had := before[id]
		row, has := after[id]
		switch {
		case has && row != old:
			t.write("index task", `INSERT OR REPLACE INTO open_tasks (run_id, task, kind, status, due) VALUES (?, ?, ?, ?, ?)`,
				r.ID, id, row.Kind, row.Status, row.Due)
			if row.Status == engine.Ready {
				t.Readied++
			}
		case had && !has:
			t.write("unindex task", `DELETE FROM open_tasks WHERE run_id = ? AND task = ?`, r.ID, id)
		}
	}
	return t.broken
}
