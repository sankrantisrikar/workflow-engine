// Package store keeps the history of all runs in SQLite and applies the engine's rules
// inside transactions.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sync"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
	_ "modernc.org/sqlite" // Registers the "sqlite" driver.
)

//go:embed schema.sql
var schema string

// ErrNotFound means that no run or workflow has this name.
var ErrNotFound = errors.New("not found")

// ErrConflict means that the name is taken by something different.
var ErrConflict = errors.New("already exists with different content")

// ErrDatabase means that the database refused. Nothing was stored, and the same command may
// work later.
var ErrDatabase = errors.New("database error")

// Options change how the file is written.
type Options struct {
	// NoSync skips the wait for the disk. Commits then survive a killed process, but not a
	// power cut. Used by tests and as a step in the benchmark.
	NoSync bool
	// Boundary is called before every write statement and around every commit that has
	// something to store. The simulation crashes the server there.
	Boundary func(place string)
}

// Store is one open database file.
type Store struct {
	db       *sql.DB
	boundary func(string)

	mu          sync.Mutex
	definitions map[string]flow.Definition // Stored versions never change, so they can stay here.
}

// Open opens or creates the file.
func Open(path string, o Options) (*Store, error) {
	sync := "FULL"
	if o.NoSync {
		sync = "OFF"
	}
	query := url.Values{"_txlock": {"immediate"}, "_pragma": {
		"busy_timeout(5000)", "journal_mode(WAL)", "synchronous(" + sync + ")",
		"fullfsync(1)", // On macOS a plain fsync returns before the data is on the drive.
	}}
	db, err := sql.Open("sqlite", "file:"+(&url.URL{Path: path}).EscapedPath()+"?"+query.Encode())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	s := &Store{db: db, boundary: o.Boundary, definitions: map[string]flow.Definition{}}
	if s.boundary == nil {
		s.boundary = func(string) {}
	}
	return s, nil
}

// Close closes the file.
func (s *Store) Close() error { return s.db.Close() }

// Tx is one transaction. After a database error every later statement is skipped, and
// Update rolls back.
type Tx struct {
	tx     *sql.Tx
	store  *Store
	broken error
	wrote  bool
	// Readied counts tasks that became ready. The server wakes that many workers.
	Readied int
}

// Update runs commands in one transaction. An error means that nothing was stored.
//
// Errors such as "the lease is lost" are not returned here. They belong to one command and
// do not undo the others.
func (s *Store) Update(commands func(*Tx)) (readied int, err error) {
	tx, err := s.db.BeginTx(context.Background(), nil)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrDatabase, err)
	}
	t := &Tx{tx: tx, store: s}
	defer func() { t.tx.Rollback() }() // Does nothing after a commit.
	commands(t)
	if t.broken != nil {
		return 0, t.broken
	}
	if !t.wrote {
		return 0, t.tx.Commit()
	}
	s.boundary("before commit")
	if err := t.tx.Commit(); err != nil {
		return 0, fmt.Errorf("%w: %w", ErrDatabase, err)
	}
	s.boundary("after commit")
	return t.Readied, nil
}

func (t *Tx) fail(err error) error {
	if t.broken == nil {
		t.broken = fmt.Errorf("%w: %w", ErrDatabase, err)
	}
	return t.broken
}

func (t *Tx) write(place, statement string, args ...any) error {
	if t.broken != nil {
		return t.broken
	}
	t.wrote = true
	t.store.boundary(place)
	if _, err := t.tx.Exec(statement, args...); err != nil {
		return t.fail(fmt.Errorf("%s: %w", place, err))
	}
	return nil
}

// query calls each once per row.
func (t *Tx) query(each func(scan func(...any) error) error, statement string, args ...any) error {
	if t.broken != nil {
		return t.broken
	}
	rows, err := t.tx.Query(statement, args...)
	if err != nil {
		return t.fail(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := each(rows.Scan); err != nil {
			return t.fail(err)
		}
	}
	if err := rows.Err(); err != nil {
		return t.fail(err)
	}
	return nil
}

// History returns the events of a run in order.
func (t *Tx) History(run string) ([]engine.Event, error) {
	var history []engine.Event
	err := t.query(func(scan func(...any) error) error {
		var body []byte
		if err := scan(&body); err != nil {
			return err
		}
		var e engine.Event
		if err := json.Unmarshal(body, &e); err != nil {
			return fmt.Errorf("run %s: %w", run, err)
		}
		history = append(history, e)
		return nil
	}, `SELECT body FROM events WHERE run_id = ? ORDER BY seq`, run)
	if err == nil && len(history) == 0 {
		err = fmt.Errorf("run %q: %w", run, ErrNotFound)
	}
	return history, err
}

// Load calculates the state of a run from its history.
func (t *Tx) Load(run string) (*engine.Run, error) {
	history, err := t.History(run)
	if err != nil {
		return nil, err
	}
	d, err := t.Definition(history[0].Workflow, history[0].Version)
	if err != nil {
		return nil, err
	}
	r, err := engine.Replay(run, d, history)
	if err != nil {
		return nil, t.fail(err)
	}
	return r, nil
}

// Definition returns one version, or the one with the highest number if version is 0.
func (t *Tx) Definition(name string, version int) (flow.Definition, error) {
	if version == 0 {
		err := t.query(func(scan func(...any) error) error { return scan(&version) },
			`SELECT coalesce(max(version), 0) FROM definitions WHERE name = ?`, name)
		if err != nil {
			return flow.Definition{}, err
		}
	}
	key := fmt.Sprintf("%s/%d", name, version)
	t.store.mu.Lock()
	d, ok := t.store.definitions[key]
	t.store.mu.Unlock()
	if ok {
		return d, nil
	}
	var body []byte
	err := t.query(func(scan func(...any) error) error { return scan(&body) },
		`SELECT body FROM definitions WHERE name = ? AND version = ?`, name, version)
	if err != nil {
		return d, err
	}
	if body == nil {
		return d, fmt.Errorf("workflow %q version %d: %w", name, version, ErrNotFound)
	}
	if err := json.Unmarshal(body, &d); err != nil {
		return d, t.fail(err)
	}
	t.store.remember(d)
	return d, nil
}

func (s *Store) remember(d flow.Definition) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.definitions[fmt.Sprintf("%s/%d", d.Name, d.Version)] = d
}
