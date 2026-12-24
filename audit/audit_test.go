package audit

import (
	"slices"
	"testing"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
)

// A checker that accepts everything would make the other tests worthless.
func TestTheAuditFindsEachBrokenPromise(t *testing.T) {
	d, err := flow.Parse([]byte(`{"name":"w","version":1,"tasks":[{"id":"a","max_attempts":2},{"id":"b","needs":["a"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	good := []engine.Event{
		{Seq: 1, At: 0, Kind: engine.RunStarted, Workflow: "w", Version: 1},
		{Seq: 2, At: 0, Kind: engine.TaskStarted, Task: "a", Attempt: 1, Token: 2, LeaseUntil: 100, TimeoutAt: 500},
		{Seq: 3, At: 100, Kind: engine.AttemptFailed, Task: "a", Attempt: 1, Token: 2, Reason: engine.ReasonLease, RetryAt: 120},
		{Seq: 4, At: 120, Kind: engine.TaskStarted, Task: "a", Attempt: 2, Token: 4, LeaseUntil: 220, TimeoutAt: 620},
		{Seq: 5, At: 150, Kind: engine.TaskCompleted, Task: "a", Attempt: 2, Token: 4},
		{Seq: 6, At: 150, Kind: engine.TaskStarted, Task: "b", Attempt: 1, Token: 6, LeaseUntil: 250, TimeoutAt: 650},
		{Seq: 7, At: 160, Kind: engine.TaskCompleted, Task: "b", Attempt: 1, Token: 6},
		{Seq: 8, At: 160, Kind: engine.RunCompleted},
	}
	if err := History(d, good); err != nil {
		t.Fatalf("a correct history is refused: %v", err)
	}
	for name, damage := range map[string]func([]engine.Event) []engine.Event{
		"missing event":             func(e []engine.Event) []engine.Event { return slices.Delete(e, 4, 5) },
		"other version":             func(e []engine.Event) []engine.Event { e[0].Version = 2; return e },
		"time goes back":            func(e []engine.Event) []engine.Event { e[6].At = 149; return e },
		"started before its need":   func(e []engine.Event) []engine.Event { e[1].Task = "b"; return e },
		"two holders":               func(e []engine.Event) []engine.Event { e[2] = e[3]; e[2].Seq = 3; return e },
		"started before its delay":  func(e []engine.Event) []engine.Event { e[2].RetryAt = 121; return e },
		"lease passes the timeout":  func(e []engine.Event) []engine.Event { e[5].LeaseUntil = 651; return e },
		"completed by an old token": func(e []engine.Event) []engine.Event { e[4].Token = 2; return e },
		"completed after the lease": func(e []engine.Event) []engine.Event { e[6].At, e[7].At = 250, 250; return e },
		"lease ended too early":     func(e []engine.Event) []engine.Event { e[1].LeaseUntil = 101; return e },
		"completed with open tasks": func(e []engine.Event) []engine.Event {
			e[5] = engine.Event{Seq: 6, At: 150, Kind: engine.RunCompleted}
			return e[:6]
		},
		"something after the end": func(e []engine.Event) []engine.Event {
			return append(e, engine.Event{Seq: 9, At: 160, Kind: engine.RunCancelled})
		},
		"unknown task":               func(e []engine.Event) []engine.Event { e[5].Task = "c"; return e },
		"wrong number of an attempt": func(e []engine.Event) []engine.Event { e[3].Attempt = 1; return e },
	} {
		if err := History(d, damage(slices.Clone(good))); err == nil {
			t.Errorf("not noticed: %s", name)
		}
	}
	d.Tasks[0].MaxAttempts = 1
	if err := History(d, good); err == nil {
		t.Error("not noticed: too many attempts")
	}
}
