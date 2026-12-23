package store

import (
	"fmt"
	"maps"
	"slices"

	"github.com/sankrantisrikar/workflow-engine/engine"
)

// RunRow is one line of the list of runs.
type RunRow struct {
	ID        string        `json:"id"`
	Workflow  string        `json:"workflow"`
	Version   int           `json:"version"`
	Status    engine.Status `json:"status"`
	StartedAt int64         `json:"started_at"`
}

// Runs lists the newest runs first.
func (t *Tx) Runs(limit int) ([]RunRow, error) {
	list := []RunRow{}
	err := t.query(func(scan func(...any) error) error {
		var r RunRow
		if err := scan(&r.ID, &r.Workflow, &r.Version, &r.Status, &r.StartedAt); err != nil {
			return err
		}
		list = append(list, r)
		return nil
	}, `SELECT run_id, workflow, version, status, started_at FROM runs ORDER BY started_at DESC, run_id DESC LIMIT ?`, limit)
	return list, err
}

// CountRuns returns the number of runs by status.
func (t *Tx) CountRuns() (map[engine.Status]int, error) {
	counts := map[engine.Status]int{}
	err := t.query(func(scan func(...any) error) error {
		var status engine.Status
		var n int
		err := scan(&status, &n)
		counts[status] = n
		return err
	}, `SELECT status, count(*) FROM runs GROUP BY status`)
	return counts, err
}

// CheckIndex calculates both lookup tables again from the events and compares. A difference
// means a bug: the tables and the events always change together.
func (t *Tx) CheckIndex() error {
	stored := map[string]indexRow{}
	err := t.query(func(scan func(...any) error) error {
		var run, task string
		var row indexRow
		err := scan(&run, &task, &row.Kind, &row.Status, &row.Due)
		stored[run+"/"+task] = row
		return err
	}, `SELECT run_id, task, kind, status, due FROM open_tasks`)
	if err != nil {
		return err
	}
	runs, err := t.Runs(-1)
	if err != nil {
		return err
	}
	var withHistory int
	if err := t.query(func(scan func(...any) error) error { return scan(&withHistory) },
		`SELECT count(DISTINCT run_id) FROM events`); err != nil {
		return err
	}
	if withHistory != len(runs) {
		return fmt.Errorf("%d runs have a history, but %d are listed", withHistory, len(runs))
	}
	expected := map[string]indexRow{}
	for _, row := range runs {
		r, err := t.Load(row.ID)
		if err != nil {
			return err
		}
		if r.Status != row.Status || r.Version != row.Version || r.Workflow != row.Workflow {
			return fmt.Errorf("run %s is listed as %s, but its history says %s", row.ID, row.Status, r.Status)
		}
		for task, want := range indexRows(r) {
			expected[row.ID+"/"+task] = want
		}
	}
	for _, key := range slices.Sorted(maps.Keys(expected)) {
		if stored[key] != expected[key] {
			return fmt.Errorf("task %s is indexed as %+v, but its history says %+v", key, stored[key], expected[key])
		}
	}
	if len(stored) != len(expected) {
		return fmt.Errorf("%d tasks are indexed, but %d are open", len(stored), len(expected))
	}
	return nil
}
