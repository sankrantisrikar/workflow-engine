package sim

import (
	"fmt"
	"slices"

	"github.com/sankrantisrikar/workflow-engine/flow"
)

// model says what the engine should do, in the simplest way: a few structs that are changed
// in place. It keeps no history, has no database and cannot crash. The simulation gives the
// same commands to both and compares after each one.
type model struct {
	lease    int64
	versions []flow.Definition // Of the one workflow in the simulation.
	runs     []*modelRun       // Sorted by ID.
}

type modelRun struct {
	id     string
	def    flow.Definition
	status string
	last   int64 // Time of the last change.
	tasks  map[string]*modelTask
}

type modelTask struct {
	spec    flow.Task
	status  string
	attempt int
	worker  string
	token   int64 // Read from the engine after a claim. It must be higher than the one before.
	unknown bool  // The token of the newest claim was not read yet.
	until   int64
	timeout int64
	due     int64
}

const (
	accepted  = "accepted"
	leaseLost = "lease lost"
	runOver   = "run over"
	nothing   = "nothing ready"
)

// defineOnce adds a version. A repeated request changes nothing.
func (m *model) defineOnce(d flow.Definition) string {
	for _, known := range m.versions {
		if known.Version == d.Version {
			return accepted
		}
	}
	m.versions = append(m.versions, d)
	return accepted
}

// newest is the highest version number. That is not always the one that was stored last: a
// request that got no answer is repeated and can arrive after a later version.
func (m *model) newest() flow.Definition {
	return slices.MaxFunc(m.versions, func(a, b flow.Definition) int { return a.Version - b.Version })
}

func (m *model) run(id string) *modelRun {
	for _, r := range m.runs {
		if r.id == id {
			return r
		}
	}
	return nil
}

func (m *model) start(id string, now int64) string {
	if m.run(id) != nil {
		return accepted
	}
	r := &modelRun{id: id, def: m.newest(), status: "running", last: now, tasks: map[string]*modelTask{}}
	for _, spec := range r.def.Tasks {
		r.tasks[spec.ID] = &modelTask{spec: spec, status: "waiting"}
	}
	r.unlock(now)
	m.runs = append(m.runs, r)
	slices.SortFunc(m.runs, func(a, b *modelRun) int { return compare(a.id, b.id) })
	return accepted
}

func compare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (m *model) claim(worker string, now int64) string {
	for {
		run, task := m.oldestReady(now)
		if task == nil {
			return nothing
		}
		at := run.expire(now)
		if task.status != "ready" {
			continue // Closing another task's last attempt has failed the run.
		}
		task.status, task.worker, task.unknown = "running", worker, true
		task.attempt++
		task.timeout = at + task.spec.TimeoutMs
		task.until = min(at+m.lease, task.timeout)
		run.last = at
		return fmt.Sprintf("%s/%s attempt %d", run.id, task.spec.ID, task.attempt)
	}
}

// oldestReady picks by due time, then by run and task name.
func (m *model) oldestReady(now int64) (run *modelRun, task *modelTask) {
	for _, r := range m.runs {
		for _, t := range r.tasks {
			if t.status != "ready" || t.due > now {
				continue
			}
			if task == nil || t.due < task.due || (t.due == task.due && r == run && t.spec.ID < task.spec.ID) {
				run, task = r, t
			}
		}
	}
	return run, task
}

// expire closes attempts whose time is over and returns the time inside this run, which
// never goes back.
func (r *modelRun) expire(now int64) int64 {
	now = max(now, r.last)
	for _, spec := range r.def.Tasks {
		t := r.tasks[spec.ID]
		if t.status != "running" || now < min(t.until, t.timeout) {
			continue
		}
		wait := int64(0)
		if now >= t.timeout {
			wait = spec.Delay(t.attempt, r.id)
		}
		r.end(t, now, wait, t.attempt == spec.MaxAttempts)
	}
	return now
}

func (r *modelRun) end(t *modelTask, now, wait int64, last bool) {
	r.last = now
	if !last {
		t.status, t.due = "ready", now+wait
		return
	}
	t.status = "failed"
	r.stop("failed")
}

func (r *modelRun) stop(status string) {
	r.status = status
	for _, t := range r.tasks {
		if t.status == "waiting" || t.status == "ready" || t.status == "running" {
			t.status = "cancelled"
		}
	}
}

func (r *modelRun) unlock(now int64) {
	for _, t := range r.tasks {
		open := 0
		for _, need := range t.spec.Needs {
			if r.tasks[need].status != "done" {
				open++
			}
		}
		if t.status == "waiting" && open == 0 {
			t.status, t.due = "ready", now
		}
	}
}

func (m *model) expireAll(now int64) string {
	for _, r := range m.runs {
		r.expire(now)
	}
	return accepted
}

func (m *model) extend(run, task string, token, now int64) string {
	r := m.run(run)
	now = r.expire(now)
	t := r.tasks[task]
	if t.status != "running" || t.token != token {
		return leaseLost
	}
	t.until, r.last = min(now+m.lease, t.timeout), now
	return accepted
}

func (m *model) complete(run, task string, token, now int64) string {
	r := m.run(run)
	now = r.expire(now)
	t := r.tasks[task]
	switch {
	case t.token != token:
		return leaseLost
	case t.status == "done":
		return accepted
	case t.status != "running":
		return leaseLost
	}
	t.status, r.last = "done", now
	r.unlock(now)
	for _, other := range r.tasks {
		if other.status != "done" {
			return accepted
		}
	}
	r.status = "done"
	return accepted
}

func (m *model) fail(run, task string, token int64, permanent bool, now int64) string {
	r := m.run(run)
	now = r.expire(now)
	t := r.tasks[task]
	if t.status != "running" || t.token != token {
		return leaseLost
	}
	r.end(t, now, t.spec.Delay(t.attempt, r.id), permanent || t.attempt == t.spec.MaxAttempts)
	return accepted
}

func (m *model) cancel(run string, now int64) string {
	r := m.run(run)
	now = r.expire(now)
	switch r.status {
	case "cancelled":
		return accepted
	case "running":
		r.stop("cancelled")
		r.last = now
		return accepted
	}
	return runOver
}
