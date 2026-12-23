package cluster_test

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/sankrantisrikar/workflow-engine/audit"
	"github.com/sankrantisrikar/workflow-engine/bank"
	"github.com/sankrantisrikar/workflow-engine/cluster"
	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/server"
	"github.com/sankrantisrikar/workflow-engine/shop"
	"github.com/sankrantisrikar/workflow-engine/store"
)

var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "workflow-cluster-")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "workflow")
	if text, err := exec.Command("go", "build", "-o", binary, "../cmd/workflow").CombinedOutput(); err != nil {
		panic(string(text))
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type fixture struct {
	*testing.T
	*cluster.Cluster
	bank *bank.Bank
}

var names = []string{"worker-1", "worker-2", "worker-3"}

func setup(t *testing.T, lease time.Duration) fixture {
	b := bank.New()
	web := httptest.NewServer(b.Handler())
	t.Cleanup(web.Close)
	c, err := cluster.Start(cluster.Options{Binary: binary, Dir: t.TempDir(), Bank: web.URL, Lease: lease})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	f := fixture{t, c, b}
	f.ok(c.Define(t.Context(), shop.Order(1)))
	for _, name := range names {
		f.ok(c.StartWorker(name))
	}
	return f
}

func (f fixture) ok(err error) {
	f.Helper()
	if err != nil {
		f.Fatal(err)
	}
}

func (f fixture) order(id string, in shop.Input) {
	f.Helper()
	text, _ := json.Marshal(in)
	f.ok(f.Start(f.Context(), server.StartRequest{ID: id, Workflow: "order", Input: text}))
}

func (f fixture) waitFor(what string, done func() bool) {
	f.Helper()
	for end := time.Now().Add(60 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if done() {
			return
		}
	}
	f.Fatalf("waited 60 s for: %s", what)
}

// events returns the history. It is empty while the server is down.
func (f fixture) events(run string) []engine.Event {
	view, _ := f.Client.Run(f.Context(), run)
	return view.Events
}

func (f fixture) waitForEnd(run string, want engine.Kind) []engine.Event {
	f.Helper()
	f.waitFor(run+" to end", func() bool { e := f.events(run); return len(e) > 0 && audit.Over(e) })
	events := f.events(run)
	if last := events[len(events)-1]; last.Kind != want {
		f.Fatalf("%s ended with %+v", run, last)
	}
	return events
}

// count returns how many entries of this kind the bank has for a task, and how many of them
// were repeated requests that changed nothing.
func (f fixture) count(key string) (requests, repeated int) {
	for _, e := range f.bank.Entries() {
		if e.Key == key {
			requests++
			if e.Repeated {
				repeated++
			}
		}
	}
	return requests, repeated
}

// check stops the server and reads the file like an auditor.
func (f fixture) check() {
	f.Helper()
	f.KillServer()
	s, err := store.Open(f.Database(), store.Options{})
	f.ok(err)
	defer s.Close()
	_, err = audit.Database(s)
	f.ok(err)
}

func find(events []engine.Event, kind engine.Kind, task string) (found []engine.Event) {
	for _, e := range events {
		if e.Kind == kind && e.Task == task {
			found = append(found, e)
		}
	}
	return found
}

func TestKillAWorkerAfterItPaid(t *testing.T) {
	f := setup(t, 500*time.Millisecond)
	f.order("r", shop.Input{Cents: 4200, Hold: "charge_card", HoldMs: 60_000})
	f.waitFor("the payment", func() bool { n, _ := f.count("r/charge_card"); return n == 1 })
	victim := find(f.events("r"), engine.TaskStarted, "charge_card")[0].Worker
	f.KillWorker(victim)

	events := f.waitForEnd("r", engine.RunCompleted)
	starts := find(events, engine.TaskStarted, "charge_card")
	if len(starts) != 2 || starts[1].Worker == victim {
		t.Fatalf("attempts: %+v", starts)
	}
	if lost := find(events, engine.AttemptFailed, "charge_card"); len(lost) != 1 || lost[0].Reason != engine.ReasonLease {
		t.Fatalf("failed attempts: %+v", lost)
	}
	if requests, repeated := f.count("r/charge_card"); requests != 2 || repeated != 1 {
		t.Fatalf("%d payment requests, %d of them repeated; want 2 and 1", requests, repeated)
	}
	f.check()
}

// The other half of the guarantee: without a key, a repeated attempt repeats the effect.
func TestALetterIsSentTwiceBecauseItHasNoKey(t *testing.T) {
	f := setup(t, 500*time.Millisecond)
	f.order("r", shop.Input{Hold: "send_letter", HoldMs: 60_000})
	f.waitFor("the letter", func() bool { n, _ := f.count("r/send_letter"); return n == 1 })
	f.KillWorker(find(f.events("r"), engine.TaskStarted, "send_letter")[0].Worker)
	f.waitForEnd("r", engine.RunCompleted)
	if requests, repeated := f.count("r/send_letter"); requests != 2 || repeated != 0 {
		t.Fatalf("%d letters, %d repeated", requests, repeated)
	}
}

func TestAPausedWorkerCannotCompleteItsTask(t *testing.T) {
	f := setup(t, 500*time.Millisecond)
	f.order("r", shop.Input{Cents: 4200, Hold: "charge_card", HoldMs: 1000})
	f.waitFor("the payment", func() bool { n, _ := f.count("r/charge_card"); return n == 1 })
	first := find(f.events("r"), engine.TaskStarted, "charge_card")[0]
	f.Freeze(first.Worker)
	f.waitForEnd("r", engine.RunCompleted)
	before := f.events("r")

	f.Thaw(first.Worker) // It wakes up, believes that it holds the lease, and reports.
	f.waitFor("the refused result", func() bool {
		st, _ := f.Status(f.Context())
		for _, r := range st.Refusals {
			if r.Worker == first.Worker && r.Action == "complete" && r.Lease.Token == first.Token {
				return true
			}
		}
		return false
	})
	if after := f.events("r"); len(after) != len(before) {
		t.Fatalf("the paused worker added %+v", after[len(before):])
	}
	done := find(before, engine.TaskCompleted, "charge_card")
	if len(done) != 1 || done[0].Token <= first.Token || done[0].Worker == first.Worker {
		t.Fatalf("completed by %+v", done)
	}
	if requests, repeated := f.count("r/charge_card"); requests != 2 || repeated != 1 {
		t.Fatalf("%d payment requests, %d repeated", requests, repeated)
	}
	f.check()
}

func TestKillTheServerInTheMiddleOfARun(t *testing.T) {
	f := setup(t, 2*time.Second)
	f.order("r", shop.Input{StepMs: 200})
	f.waitFor("two finished tasks", func() bool { return len(find(f.events("r"), engine.TaskCompleted, "check_fraud")) == 1 })
	before := f.events("r")
	f.KillServer()
	f.ok(f.StartServer())
	events := f.waitForEnd("r", engine.RunCompleted)
	for i, e := range before {
		if events[i].Seq != e.Seq || events[i].At != e.At || events[i].Kind != e.Kind || events[i].Token != e.Token {
			t.Fatalf("event %d changed", e.Seq)
		}
	}
	f.check()
}

func TestATaskThatKillsItsWorkerDoesNotRunForever(t *testing.T) {
	f := setup(t, 200*time.Millisecond)
	f.order("r", shop.Input{Poison: "pack_items"})
	f.waitFor("the end", func() bool {
		for _, name := range f.Ended() {
			f.ok(f.StartWorker(name))
		}
		e := f.events("r")
		return len(e) > 0 && audit.Over(e)
	})
	events := f.waitForEnd("r", engine.RunFailed)
	if n := len(find(events, engine.TaskStarted, "pack_items")); n != 5 {
		t.Fatalf("%d attempts, the limit is 5", n)
	}
	f.check()
}

// Servers and workers are killed, frozen and restarted while orders run.
func TestRandomKills(t *testing.T) {
	f := setup(t, 300*time.Millisecond)
	d := shop.Order(1)
	d.Name = "patient"
	for i := range d.Tasks {
		d.Tasks[i].MaxAttempts = 100 // The kills must not use up the attempts.
	}
	f.ok(f.Define(t.Context(), d))
	const runs = 40
	for i := range runs {
		text, _ := json.Marshal(shop.Input{Cents: 100 + i, StepMs: 10, Hold: "charge_card", HoldMs: 40})
		f.ok(f.Start(t.Context(), server.StartRequest{ID: fmt.Sprint("r", i), Workflow: "patient", Input: text}))
	}
	rng := rand.New(rand.NewPCG(1, 1)) // Decides the kills. The timing is real, so runs differ.
	kills := map[string]int{}
	for range 30 {
		time.Sleep(time.Duration(20+rng.IntN(100)) * time.Millisecond)
		name := names[rng.IntN(len(names))]
		switch rng.IntN(3) {
		case 0:
			kills["server"]++
			f.KillServer()
			f.ok(f.StartServer())
		case 1:
			kills["worker"]++
			f.KillWorker(name)
			f.ok(f.StartWorker(name))
		case 2:
			kills["freeze"]++
			f.Freeze(name)
			time.AfterFunc(400*time.Millisecond, func() { f.Thaw(name) })
		}
	}
	f.waitFor("all orders", func() bool {
		st, err := f.Status(t.Context())
		return err == nil && st.Counts[engine.Done] == runs
	})
	again := 0
	for i := range runs {
		requests, repeated := f.count(fmt.Sprintf("r%d/charge_card", i))
		if requests-repeated != 1 {
			t.Errorf("order %d has %d payments", i, requests-repeated)
		}
		again += repeated
	}
	t.Logf("%v, %d orders, %d repeated payment requests", kills, runs, again)
	f.check()
}
