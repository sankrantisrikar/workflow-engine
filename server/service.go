// Package server is the one process that opens the database. It answers workers and closes
// attempts whose time is over.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/store"
)

const (
	maxBatch   = 256
	expireRuns = 256 // Per look. More runs wait for the next look.
)

// ErrStopped means that the server is shutting down.
var ErrStopped = errors.New("the server is stopping")

// Options of a Service.
type Options struct {
	Lease time.Duration    // How long a worker may stay silent. Default 10 s.
	Tick  time.Duration    // How often to look for expired attempts and finished delays. Default 50 ms.
	Now   func() time.Time // Default time.Now.
}

// Service runs commands against the store. All methods can be used at the same time.
type Service struct {
	store    *store.Store
	options  Options
	requests chan request
	waiting  waiting
	seen     seen
	stop     chan struct{}
	done     sync.WaitGroup
}

type request struct {
	command func(tx *store.Tx, now int64)
	answer  chan error // Gets one value after the commit.
}

// New starts the writer and the timer. Close stops them. The store stays open.
func New(s *store.Store, o Options) *Service {
	if o.Lease == 0 {
		o.Lease = 10 * time.Second
	}
	if o.Tick == 0 {
		o.Tick = 50 * time.Millisecond
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	service := &Service{store: s, options: o, requests: make(chan request), stop: make(chan struct{})}
	service.done.Go(service.write)
	service.done.Go(service.tick)
	return service
}

// Close waits until the current transaction has ended.
func (s *Service) Close() {
	close(s.stop)
	s.done.Wait()
}

// write is the only goroutine that changes the database. While one commit waits for the
// disk, new commands queue up. They then share the next commit.
func (s *Service) write() {
	for {
		select {
		case first := <-s.requests:
			s.commit(s.collect(first))
		case <-s.stop:
			return
		}
	}
}

func (s *Service) collect(first request) []request {
	batch := []request{first}
	for len(batch) < maxBatch {
		select {
		case next := <-s.requests:
			batch = append(batch, next)
		default:
			return batch
		}
	}
	return batch
}

// commit answers nobody before the commit is on the disk.
func (s *Service) commit(batch []request) {
	readied, err := s.store.Update(func(tx *store.Tx) {
		for _, r := range batch {
			r.command(tx, s.options.Now().UnixMilli())
		}
	})
	for _, r := range batch {
		r.answer <- err
	}
	s.waiting.wake(readied)
}

// do runs a command and returns when it is stored.
func (s *Service) do(command func(tx *store.Tx, now int64) error) error {
	var refused error
	r := request{answer: make(chan error, 1), command: func(tx *store.Tx, now int64) { refused = command(tx, now) }}
	select {
	case s.requests <- r:
	case <-s.stop:
		return ErrStopped
	}
	if err := <-r.answer; err != nil {
		return err
	}
	return refused
}

// tick handles what happens without a request: an expired attempt or a finished delay.
func (s *Service) tick() {
	timer := time.NewTicker(s.options.Tick)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
		case <-s.stop:
			return
		}
		ready := 0
		err := s.do(func(tx *store.Tx, now int64) error {
			if _, err := tx.Expire(now, expireRuns); err != nil {
				return err
			}
			var err error
			ready, err = tx.ReadyCount(now)
			return err
		})
		if err != nil && !errors.Is(err, ErrStopped) {
			fmt.Fprintln(os.Stderr, "timer:", err)
		}
		s.waiting.wake(ready)
	}
}

func (s *Service) leaseMs() int64 { return s.options.Lease.Milliseconds() }

// Define stores a workflow version.
func (s *Service) Define(d flow.Definition) error {
	return s.do(func(tx *store.Tx, _ int64) error { return tx.Define(d) })
}

// Start begins a run, or finds it if it exists.
func (s *Service) Start(id, workflow string, version int, input json.RawMessage) error {
	return s.do(func(tx *store.Tx, now int64) error { return tx.Start(id, workflow, version, input, now) })
}

// Cancel ends a run.
func (s *Service) Cancel(run string) error {
	return s.do(func(tx *store.Tx, now int64) error { return tx.Cancel(run, now) })
}

// Claim gives a task to the worker. If none is ready it waits, at most until ctx ends, and
// then returns nil.
func (s *Service) Claim(ctx context.Context, worker string, kinds []string) (*store.Job, error) {
	for {
		s.seen.worker(worker, s.options.Now())
		// Queue first and look second. The other order could miss a task that becomes ready
		// in between.
		bell := s.waiting.add()
		var job *store.Job
		err := s.do(func(tx *store.Tx, now int64) (err error) {
			job, err = tx.Claim(worker, kinds, now, s.leaseMs())
			return err
		})
		if job != nil || err != nil {
			s.waiting.leave(bell)
			return job, err
		}
		select {
		case <-bell:
		case <-ctx.Done():
			s.waiting.leave(bell)
			return nil, nil
		case <-s.stop:
			return nil, ErrStopped
		}
	}
}

// Extend keeps a lease alive.
func (s *Service) Extend(_ context.Context, worker string, l store.Lease) error {
	err := s.do(func(tx *store.Tx, now int64) error { return tx.Extend(l, now, s.leaseMs()) })
	return s.noted(worker, "extend", l, err)
}

// Complete stores the result of a task.
func (s *Service) Complete(_ context.Context, worker string, l store.Lease, output json.RawMessage) error {
	err := s.do(func(tx *store.Tx, now int64) error { return tx.Complete(l, output, now) })
	return s.noted(worker, "complete", l, err)
}

// Fail ends an attempt with an error.
func (s *Service) Fail(_ context.Context, worker string, l store.Lease, message string, permanent bool) error {
	err := s.do(func(tx *store.Tx, now int64) error { return tx.Fail(l, message, permanent, now) })
	return s.noted(worker, "fail", l, err)
}

func (s *Service) noted(worker, action string, l store.Lease, err error) error {
	now := s.options.Now()
	s.seen.worker(worker, now)
	if errors.Is(err, engine.ErrLeaseLost) {
		s.seen.refusal(Refusal{At: now.UnixMilli(), Worker: worker, Action: action, Lease: l})
	}
	return err
}

// Run returns the history of a run and the definition it uses.
func (s *Service) Run(id string) (d flow.Definition, history []engine.Event, err error) {
	err = s.do(func(tx *store.Tx, _ int64) (err error) {
		if history, err = tx.History(id); err != nil {
			return err
		}
		d, err = tx.Definition(history[0].Workflow, history[0].Version)
		return err
	})
	return d, history, err
}

// Status is a view for people.
type Status struct {
	Now      int64                 `json:"now"`
	Counts   map[engine.Status]int `json:"counts"`
	Runs     []store.RunRow        `json:"runs"`
	Workers  map[string]int64      `json:"workers"`  // Last message of each worker. Not stored.
	Refusals []Refusal             `json:"refusals"` // The newest ones. Not stored.
}

// Status lists the newest runs and what the workers did.
func (s *Service) Status() (Status, error) {
	st := Status{Now: s.options.Now().UnixMilli()}
	err := s.do(func(tx *store.Tx, _ int64) (err error) {
		if st.Counts, err = tx.CountRuns(); err != nil {
			return err
		}
		st.Runs, err = tx.Runs(50)
		return err
	})
	st.Workers, st.Refusals = s.seen.copy()
	return st, err
}
