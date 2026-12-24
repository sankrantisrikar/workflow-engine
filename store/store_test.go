package store

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
)

const lease = 100

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// do runs one command in its own transaction.
func do(t *testing.T, s *Store, command func(*Tx) error) error {
	t.Helper()
	var refused error
	if _, err := s.Update(func(tx *Tx) { refused = command(tx) }); err != nil {
		t.Fatal(err)
	}
	return refused
}

func must(t *testing.T, s *Store, command func(*Tx) error) {
	t.Helper()
	if err := do(t, s, command); err != nil {
		t.Fatal(err)
	}
}

func claim(t *testing.T, s *Store, worker string, now int64, kinds ...string) *Job {
	t.Helper()
	var job *Job
	must(t, s, func(tx *Tx) (err error) { job, err = tx.Claim(worker, kinds, now, lease); return err })
	return job
}

func define(t *testing.T, s *Store, text string) {
	t.Helper()
	d, err := flow.Parse([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	must(t, s, func(tx *Tx) error { return tx.Define(d) })
}

func start(t *testing.T, s *Store, id string, version int) {
	t.Helper()
	must(t, s, func(tx *Tx) error { return tx.Start(id, "w", version, nil, 0) })
}

const twoSteps = `{"name":"w","version":1,"tasks":[{"id":"a"},{"id":"b","needs":["a"]}]}`

func TestStateSurvivesAReopenedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.db")
	s := open(t, path)
	define(t, s, twoSteps)
	start(t, s, "r", 0)
	job := claim(t, s, "w1", 0, "a", "b")
	s.Close()

	s = open(t, path)
	must(t, s, func(tx *Tx) error { return tx.Complete(job.Lease(), json.RawMessage(`{"n":7}`), 10) })
	next := claim(t, s, "w2", 11, "a", "b")
	if next == nil || next.Task != "b" || string(next.Results["a"]) != `{"n":7}` || next.Key != "r/b" {
		t.Fatalf("the next job is %+v", next)
	}
	must(t, s, (*Tx).CheckIndex)
}

func TestHistoryCannotBeChangedOrDeleted(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "w.db"))
	define(t, s, twoSteps)
	start(t, s, "r", 0)
	for _, statement := range []string{`UPDATE events SET body = '{}'`, `DELETE FROM events`} {
		if _, err := s.db.Exec(statement); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: %v", statement, err)
		}
	}
}

func TestStartingTwiceGivesOneRun(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "w.db"))
	define(t, s, twoSteps)
	begin := func(input string) error {
		return do(t, s, func(tx *Tx) error { return tx.Start("r", "w", 0, json.RawMessage(input), 0) })
	}
	if err := errors.Join(begin(`{"n": 1}`), begin(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := begin(`{"n":2}`); !errors.Is(err, ErrConflict) {
		t.Fatalf("another input under the same ID: %v", err)
	}
	var history []engine.Event
	must(t, s, func(tx *Tx) (err error) { history, err = tx.History("r"); return err })
	if len(history) != 1 {
		t.Fatalf("%d events", len(history))
	}
}

func TestARunKeepsItsVersion(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "w.db"))
	define(t, s, twoSteps)
	start(t, s, "old", 0)
	define(t, s, `{"name":"w","version":2,"tasks":[{"id":"a"},{"id":"extra","needs":["a"]}]}`)
	start(t, s, "young", 0)
	for _, c := range []struct{ run, second string }{{"old", "b"}, {"young", "extra"}} {
		job := claim(t, s, "w", 1, "a", "b", "extra")
		if job.Run != c.run || job.Task != "a" {
			t.Fatalf("got %s/%s", job.Run, job.Task)
		}
		must(t, s, func(tx *Tx) error { return tx.Complete(job.Lease(), nil, 1) })
		var r *engine.Run
		must(t, s, func(tx *Tx) (err error) { r, err = tx.Load(c.run); return err })
		if r.Task(c.second) == nil || r.Task(c.second).Status != engine.Ready {
			t.Errorf("%s does not continue with %s", c.run, c.second)
		}
	}
}

func TestAStoredVersionCannotChange(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "w.db"))
	define(t, s, twoSteps)
	define(t, s, twoSteps)
	changed, _ := flow.Parse([]byte(`{"name":"w","version":1,"tasks":[{"id":"a"}]}`))
	if err := do(t, s, func(tx *Tx) error { return tx.Define(changed) }); !errors.Is(err, ErrConflict) {
		t.Fatalf("got %v", err)
	}
}

func TestAWorkerGetsOnlyItsKinds(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "w.db"))
	define(t, s, twoSteps)
	start(t, s, "r", 0)
	if job := claim(t, s, "w", 0, "b"); job != nil {
		t.Fatalf("got %+v", job)
	}
	if job := claim(t, s, "w", 0, "b", "a"); job == nil {
		t.Fatal("got nothing")
	}
}

// One refused command must not undo another one in the same transaction.
func TestCommandsInOneTransactionAreIndependent(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "w.db"))
	define(t, s, twoSteps)
	start(t, s, "r1", 0)
	start(t, s, "r2", 0)
	first, second := claim(t, s, "w1", 0, "a"), claim(t, s, "w2", 0, "a")
	var refused, accepted error
	readied, err := s.Update(func(tx *Tx) {
		stale := first.Lease()
		stale.Token--
		refused = tx.Complete(stale, nil, 5)
		accepted = tx.Complete(second.Lease(), nil, 5)
	})
	if err != nil || accepted != nil || !errors.Is(refused, engine.ErrLeaseLost) || readied != 1 {
		t.Fatal(err, accepted, refused, readied)
	}
	must(t, s, (*Tx).CheckIndex)
}

// A second server on the same file is a mistake, but it must not give out a task twice.
func TestTwoOpenStoresDoNotShareATask(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.db")
	s1, s2 := open(t, path), open(t, path)
	define(t, s1, twoSteps)
	start(t, s1, "r", 0)
	if job := claim(t, s1, "w1", 0, "a"); job == nil {
		t.Fatal("got nothing")
	}
	if job := claim(t, s2, "w2", 1, "a"); job != nil {
		t.Fatalf("two workers hold %s", job.Task)
	}
}

func TestCheckIndexFindsAWrongRow(t *testing.T) {
	for _, damage := range []string{
		`DELETE FROM open_tasks`,
		`UPDATE open_tasks SET due = due + 1`,
		`INSERT INTO open_tasks VALUES ('r', 'b', 'b', 'ready', 0)`,
		`UPDATE runs SET status = 'done'`,
		`DELETE FROM runs`,
	} {
		s := open(t, filepath.Join(t.TempDir(), "w.db"))
		define(t, s, twoSteps)
		start(t, s, "r", 0)
		must(t, s, (*Tx).CheckIndex)
		if _, err := s.db.Exec(damage); err != nil {
			t.Fatal(err)
		}
		if err := do(t, s, (*Tx).CheckIndex); err == nil {
			t.Errorf("not noticed: %s", damage)
		}
	}
}

// A refused result can still be the first thing that notices an expired lease.
func TestARefusedCommandStoresTheExpiredAttempt(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "w.db"))
	define(t, s, twoSteps)
	start(t, s, "r", 0)
	job := claim(t, s, "w", 0, "a")
	err := do(t, s, func(tx *Tx) error { return tx.Complete(job.Lease(), nil, lease) })
	if !errors.Is(err, engine.ErrLeaseLost) {
		t.Fatalf("got %v", err)
	}
	var history []engine.Event
	must(t, s, func(tx *Tx) (err error) { history, err = tx.History("r"); return err })
	if last := history[len(history)-1]; last.Kind != engine.AttemptFailed || last.Reason != engine.ReasonLease {
		t.Fatalf("the last event is %+v", last)
	}
}
