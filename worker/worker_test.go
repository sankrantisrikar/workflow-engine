package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/store"
)

// fake is an engine with one job. The tests run on a virtual clock (testing/synctest).
type fake struct {
	mu      sync.Mutex
	given   bool
	calls   []string
	extend  func() error
	results []error // Answers to Complete and Fail. After the last one: nil.
}

func (f *fake) note(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *fake) Claim(ctx context.Context, _ string, _ []string) (*store.Job, error) {
	if !f.given {
		f.given = true
		return &store.Job{Run: "r", Task: "t", Kind: "k", Token: 2, LeaseMs: 3000, TimeoutMs: 10_000}, nil
	}
	<-ctx.Done()
	return nil, nil
}

func (f *fake) Extend(context.Context, string, store.Lease) error {
	f.note("extend")
	if f.extend != nil {
		return f.extend()
	}
	return nil
}

func (f *fake) result(call string) error {
	f.note(call)
	if len(f.results) == 0 {
		return nil
	}
	err := f.results[0]
	f.results = f.results[1:]
	return err
}

func (f *fake) Complete(_ context.Context, _ string, _ store.Lease, output json.RawMessage) error {
	return f.result("complete " + string(output))
}

func (f *fake) Fail(_ context.Context, _ string, _ store.Lease, message string, permanent bool) error {
	if permanent {
		message += " (permanent)"
	}
	return f.result("fail " + message)
}

// runOne lets a worker do the one job and returns its calls to the engine.
func runOne(t *testing.T, f *fake, h Handler) []string {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		w := Worker{Name: "w", Engine: f, Handlers: map[string]Handler{"k": h}}
		w.Run(ctx)
	})
	return f.calls
}

func expect(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func work(d time.Duration, output any, err error) Handler {
	return func(context.Context, store.Job) (any, error) { time.Sleep(d); return output, err }
}

func TestTheLeaseIsExtendedWhileTheHandlerWorks(t *testing.T) {
	expect(t, runOne(t, &fake{}, work(3500*time.Millisecond, 1, nil)), "extend", "extend", "extend", "complete 1")
}

func TestALostLeaseCancelsTheHandler(t *testing.T) {
	f := &fake{extend: func() error { return engine.ErrLeaseLost }, results: []error{engine.ErrLeaseLost}}
	var took time.Duration
	calls := runOne(t, f, func(ctx context.Context, _ store.Job) (any, error) {
		start := time.Now()
		<-ctx.Done()
		took = time.Since(start)
		return nil, errors.New("stopped")
	})
	expect(t, calls, "extend", "fail stopped")
	if took != time.Second {
		t.Fatalf("the handler was cancelled after %v", took)
	}
}

func TestAServerThatIsDownDoesNotCancelTheHandler(t *testing.T) {
	f := &fake{extend: func() error { return errors.New("connection refused") }}
	expect(t, runOne(t, f, work(2500*time.Millisecond, 1, nil)), "extend", "extend", "complete 1")
}

func TestTheResultIsRepeatedUntilItIsAnswered(t *testing.T) {
	down := errors.New("connection refused")
	expect(t, runOne(t, &fake{results: []error{down, down}}, work(0, 1, nil)), "complete 1", "complete 1", "complete 1")
}

func TestAWorkerGivesUpAfterTheTimeout(t *testing.T) {
	f := &fake{}
	for range 1000 {
		f.results = append(f.results, errors.New("connection refused"))
	}
	if calls := runOne(t, f, work(0, 1, nil)); len(calls) < 90 || len(calls) > 110 {
		t.Fatalf("%d calls in the 10 seconds until the timeout", len(calls))
	}
}

func TestErrorsAndPanicsFailTheAttempt(t *testing.T) {
	expect(t, runOne(t, &fake{}, work(0, nil, errors.New("no"))), "fail no")
	expect(t, runOne(t, &fake{}, work(0, nil, Permanent(errors.New("declined")))), "fail declined (permanent)")
	expect(t, runOne(t, &fake{}, func(context.Context, store.Job) (any, error) { panic("oops") }), "fail the handler panicked: oops")
}

func TestTheHandlerStopsAtItsTimeout(t *testing.T) {
	f := &fake{}
	calls := runOne(t, f, func(ctx context.Context, _ store.Job) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	if last := calls[len(calls)-1]; last != "fail context deadline exceeded" {
		t.Fatalf("the last call is %q", last)
	}
}
