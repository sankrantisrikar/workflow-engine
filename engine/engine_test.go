package engine

import (
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/sankrantisrikar/workflow-engine/flow"
)

const lease = 100

// order is a -> (b, c) -> d. Two attempts each.
func order(t *testing.T) flow.Definition {
	t.Helper()
	d, err := flow.Parse([]byte(`{"name":"order","version":1,"tasks":[
		{"id":"a","max_attempts":2,"timeout_ms":250,"backoff_ms":40},
		{"id":"b","needs":["a"]},
		{"id":"c","needs":["a"]},
		{"id":"d","needs":["b","c"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func claim(t *testing.T, r *Run, task, worker string, now int64) int64 {
	t.Helper()
	if err := r.Claim(task, worker, now, lease); err != nil {
		t.Fatalf("claim %s at %d: %v", task, now, err)
	}
	return r.Task(task).Token
}

func want(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func finish(t *testing.T, r *Run, task string, now int64) {
	t.Helper()
	want(t, r.Complete(task, claim(t, r, task, "w", now), nil, now+1), nil)
}

func TestTasksRunInTheOrderOfTheGraph(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	want(t, r.Claim("b", "w", 0, lease), ErrNotReady)
	finish(t, r, "a", 0)
	finish(t, r, "b", 1)
	want(t, r.Claim("d", "w", 2, lease), ErrNotReady) // c is still open.
	finish(t, r, "c", 2)
	finish(t, r, "d", 3)
	if r.Status != Done {
		t.Fatalf("the run is %s", r.Status)
	}
}

func TestReplayGivesTheSameState(t *testing.T) {
	r := Start("r", order(t), json.RawMessage(`{"n":1}`), 0)
	first := claim(t, r, "a", "w1", 0)
	want(t, r.Extend("a", first, 50, lease), nil)
	want(t, r.Fail("a", first, "no", false, 60), nil)
	finish(t, r, "a", 200)
	claim(t, r, "b", "w2", 201)
	again, err := Replay("r", order(t), r.Fresh())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.Tasks, again.Tasks) || r.Status != again.Status || r.LastSeq != again.LastSeq {
		t.Fatal("the state after a restart differs from the state in memory")
	}
}

func TestReplayRefusesAnotherVersionAndGaps(t *testing.T) {
	d := order(t)
	r := Start("r", d, nil, 0)
	claim(t, r, "a", "w", 0)
	claimed := r.Fresh()
	other := d
	other.Version = 2
	if _, err := Replay("r", other, claimed); err == nil {
		t.Error("a run was replayed with a version it was not started with")
	}
	if _, err := Replay("r", d, []Event{claimed[0], {Seq: 3, Kind: RunCompleted}}); err == nil {
		t.Error("a history with a missing event was accepted")
	}
	if _, err := Replay("r", d, nil); err == nil {
		t.Error("an empty history was accepted")
	}
}

// The paused worker: it stops, loses its lease, and wakes up after another worker took over.
func TestAWorkerThatLostItsLeaseChangesNothing(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	old := claim(t, r, "a", "paused", 0)
	r.Expire(lease)
	current := claim(t, r, "a", "second", lease)
	if current <= old {
		t.Fatalf("the new token %d is not higher than %d", current, old)
	}
	events := len(r.Fresh())
	want(t, r.Complete("a", old, json.RawMessage(`"old"`), 120), ErrLeaseLost)
	want(t, r.Fail("a", old, "old", true, 121), ErrLeaseLost)
	want(t, r.Extend("a", old, 122, lease), ErrLeaseLost)
	if len(r.Fresh()) != events {
		t.Fatal("a refused request changed the history")
	}
	want(t, r.Complete("a", current, json.RawMessage(`"new"`), 123), nil)
	want(t, r.Complete("a", old, json.RawMessage(`"old"`), 124), ErrLeaseLost)
	if got := string(r.Task("a").Output); got != `"new"` {
		t.Fatalf("the output is %s", got)
	}
}

func TestALeaseEndsAtItsTimeEvenIfNobodyLooked(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	held := claim(t, r, "a", "w", 0)
	want(t, r.Complete("a", held, nil, lease), ErrLeaseLost)
	if e := r.Fresh()[len(r.Fresh())-1]; e.Kind != AttemptFailed || e.Reason != ReasonLease || e.RetryAt != lease {
		t.Fatalf("the last event is %+v", e)
	}

	r = Start("r", order(t), nil, 0)
	held = claim(t, r, "a", "w", 0)
	want(t, r.Complete("a", held, nil, lease-1), nil)
}

func TestCompletingTwiceIsAccepted(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	held := claim(t, r, "a", "w", 0)
	want(t, r.Complete("a", held, nil, 10), nil)
	events := len(r.Fresh())
	want(t, r.Complete("a", held, nil, 5000), nil) // The first answer was lost.
	if len(r.Fresh()) != events {
		t.Fatal("the repeated request added an event")
	}
}

func TestExtendingCannotPassTheTimeout(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	held := claim(t, r, "a", "w", 0)
	for _, now := range []int64{90, 180, 249} {
		want(t, r.Extend("a", held, now, lease), nil)
	}
	if until := r.Task("a").LeaseUntil; until != 250 {
		t.Fatalf("the lease ends at %d, the timeout is at 250", until)
	}
	want(t, r.Extend("a", held, 250, lease), ErrLeaseLost)
	if e := r.Fresh()[len(r.Fresh())-1]; e.Reason != ReasonTimeout || e.RetryAt < 270 || e.RetryAt > 290 {
		t.Fatalf("the last event is %+v", e)
	}
}

func TestRetriesAreLimited(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	want(t, r.Fail("a", claim(t, r, "a", "w", 0), "no", false, 1), nil)
	retry := r.Task("a").ReadyAt
	want(t, r.Claim("a", "w", retry-1, lease), ErrNotReady)
	want(t, r.Fail("a", claim(t, r, "a", "w", retry), "no", false, retry+1), nil)
	if r.Status != Failed || r.Task("a").Status != Failed || r.Task("d").Status != Cancelled {
		t.Fatalf("run %s, a %s, d %s", r.Status, r.Task("a").Status, r.Task("d").Status)
	}
}

func TestLostLeasesCountAsAttempts(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	claim(t, r, "a", "w", 0)
	claim(t, r, "a", "w", lease)
	r.Expire(2 * lease)
	if r.Status != Failed {
		t.Fatal("a task that kills every worker would run forever")
	}
}

func TestAPermanentErrorIsNotRetried(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	want(t, r.Fail("a", claim(t, r, "a", "w", 0), "card declined", true, 1), nil)
	if r.Status != Failed || r.Task("a").Attempt != 1 {
		t.Fatalf("run %s after %d attempts", r.Status, r.Task("a").Attempt)
	}
}

func TestCancelStopsABusyWorker(t *testing.T) {
	r := Start("r", order(t), nil, 0)
	held := claim(t, r, "a", "w", 0)
	want(t, r.Cancel(10), nil)
	want(t, r.Cancel(11), nil)
	want(t, r.Complete("a", held, nil, 12), ErrLeaseLost)
	want(t, r.Claim("a", "w", 500, lease), ErrNotReady)

	r = Start("r", order(t), nil, 0)
	want(t, r.Fail("a", claim(t, r, "a", "w", 0), "", true, 1), nil)
	want(t, r.Cancel(2), ErrRunOver)
}

func TestTimeDoesNotGoBackInsideARun(t *testing.T) {
	r := Start("r", order(t), nil, 1000)
	held := claim(t, r, "a", "w", 400) // The clock was corrected.
	want(t, r.Complete("a", held, nil, 300), nil)
	for _, e := range r.Fresh() {
		if e.At < 1000 {
			t.Fatalf("event %d is dated %d", e.Seq, e.At)
		}
	}
}

// The rules must not read a clock or do anything that a repeated run could not repeat.
func TestTheRulesArePure(t *testing.T) {
	allowed := map[string]bool{"encoding/json": true, "errors": true, "fmt": true,
		"github.com/sankrantisrikar/workflow-engine/flow": true}
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".go") || strings.HasSuffix(f.Name(), "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), f.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, i := range parsed.Imports {
			if name := strings.Trim(i.Path.Value, `"`); !allowed[name] {
				t.Errorf("%s imports %s", f.Name(), name)
			}
		}
	}
}
