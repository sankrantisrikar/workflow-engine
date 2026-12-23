// Package sim runs the real rules and the real database code on a virtual clock and breaks
// things on purpose. One number, the seed, decides everything, so a failure can be repeated.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/store"
)

const (
	leaseMs     = 100
	faultsUntil = 3_000  // After this time nothing new breaks, so every run must end.
	stuckAfter  = 60_000 // Virtual milliseconds.
	workers     = 3
	epoch       = 1_000_000 // The server's clock at the start.
)

// Stats counts what happened, to show that the simulation reaches the difficult cases.
type Stats struct {
	Commands       int            `json:"commands"`
	ServerCrashes  map[string]int `json:"server_crashes"` // By the statement that did not run.
	WorkerCrashes  int            `json:"worker_crashes"`
	Pauses         int            `json:"worker_pauses"`
	LostAnswers    int            `json:"lost_answers"`
	Repeated       int            `json:"repeated_requests"`
	Refused        int            `json:"refused_stale_requests"`
	Reasons        map[string]int `json:"failed_attempts"`
	Runs           map[string]int `json:"runs"`
	Tasks          int            `json:"completed_tasks"`
	PaidTwice      int            `json:"tasks_with_repeated_payment_requests"`
	Payments       int            `json:"tasks_paid"`
	DoublePayments int            `json:"tasks_paid_twice"`
	Letters        int            `json:"tasks_with_a_letter"`
	DoubleLetters  int            `json:"tasks_with_repeated_letters"`
}

// Result of one simulated run.
type Result struct {
	Seed       uint64 `json:"seed"`
	CrashAt    int    `json:"crash_at,omitempty"`
	Rule       string `json:"rule,omitempty"` // The broken promise. Empty: none.
	Detail     string `json:"detail,omitempty"`
	Boundaries int    `json:"-"`
	Stats      Stats  `json:"-"`
}

// world is the whole simulated system.
type world struct {
	rng    *rand.Rand
	now    int64
	queue  timeline
	order  int
	faults faults

	dir        string
	files      int
	store      *store.Store
	up         bool
	skew       int64 // The server's clock minus the virtual clock.
	boundaries int   // Passed so far.
	crashAt    int   // The server dies at this boundary. 0: never.
	checking   bool  // The check itself reads the database. That must not count.

	model   *model
	workers []*worker
	planned []string // Runs that will be started.
	seen    map[string][]engine.Event
	outside outside
	stats   Stats
}

// broken carries a broken promise out of the simulation.
type broken struct{ rule, detail string }

// crash is what the server process does at a boundary.
type crash struct{ place string }

// Random runs one simulation with all kinds of faults.
func Random(seed uint64, dir string) Result { return simulate(seed, 0, allFaults, dir) }

// Boundary runs a quieter simulation in which the server dies once, at one exact boundary.
// With crashAt 0 it does not die, and the result says how many boundaries there are.
func Boundary(seed uint64, crashAt int, dir string) Result {
	return simulate(seed, crashAt, onlyErrors, dir)
}

func simulate(seed uint64, crashAt int, f faults, dir string) (result Result) {
	result = Result{Seed: seed, CrashAt: crashAt}
	dir, err := os.MkdirTemp(dir, "sim-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	w := &world{
		rng: rand.New(rand.NewPCG(seed, 7)), faults: f, dir: dir, crashAt: crashAt,
		model: &model{lease: leaseMs}, seen: map[string][]engine.Event{}, outside: newOutside(),
		stats: Stats{ServerCrashes: map[string]int{}, Reasons: map[string]int{}, Runs: map[string]int{}},
	}
	defer func() {
		if w.store != nil {
			w.store.Close()
		}
		result.Boundaries, result.Stats = w.boundaries, w.stats
		if p := recover(); p != nil {
			b, ok := p.(broken)
			if !ok {
				b = broken{"the engine must not panic", fmt.Sprint(p)}
			}
			result.Rule, result.Detail = b.rule, fmt.Sprintf("at %d ms: %s", w.now, b.detail)
		}
	}()
	w.open()
	w.plan()
	w.loop()
	if !w.up { // It crashed after the last run was over.
		w.open()
	}
	w.compareAll()
	w.finish()
	return result
}

func (w *world) violated(rule, format string, args ...any) {
	panic(broken{rule, fmt.Sprintf(format, args...)})
}

// loop fires the planned moments in order until all runs are over.
func (w *world) loop() {
	over := int64(-1)
	for len(w.queue) > 0 {
		next := heap.Pop(&w.queue).(moment)
		w.now = next.at
		next.do()
		if over < 0 && w.allOver() {
			over = w.now
		}
		if over >= 0 && w.now > over+500 { // Late messages had time to arrive.
			return
		}
		if w.now > stuckAfter {
			w.violated("every run ends when the faults stop", "still open after %d ms", w.now)
		}
	}
}

func (w *world) allOver() bool {
	if len(w.model.runs) < len(w.planned) {
		return false
	}
	for _, r := range w.model.runs {
		if r.status == "running" {
			return false
		}
	}
	return true
}

// ---- The server ----

func (w *world) path() string { return filepath.Join(w.dir, fmt.Sprintf("%d.db", w.files)) }

func (w *world) open() {
	s, err := store.Open(w.path(), store.Options{NoSync: true, Boundary: w.boundary})
	if err != nil {
		w.violated("the database opens after a crash", "%v", err)
	}
	w.store, w.up = s, true
}

// boundary is called by the store before each write and around each commit.
func (w *world) boundary(place string) {
	if w.checking {
		return
	}
	w.boundaries++
	if w.boundaries != w.crashAt {
		return
	}
	// The process dies now. What a new process would find is exactly what the files hold at
	// this moment, in the middle of the transaction. So they are copied before anything can
	// roll back.
	for _, suffix := range []string{"", "-wal"} {
		content, err := os.ReadFile(w.path() + suffix)
		if err != nil {
			panic(err)
		}
		if err := os.WriteFile(filepath.Join(w.dir, fmt.Sprintf("%d.db%s", w.files+1, suffix)), content, 0o600); err != nil {
			panic(err)
		}
	}
	panic(crash{place})
}

// command is one request in two forms: for the real server and for the model. Both return
// their answer as text.
type command struct {
	real  func(tx *store.Tx, now int64) string
	model func(now int64) string
}

// call sends a command to the server. It returns false if the sender gets no answer.
func (w *world) call(c command) bool {
	if !w.up {
		return false
	}
	if w.happens(w.faults.serverCrash) {
		w.crashAt = w.boundaries + 1 + w.rng.IntN(8)
	}
	together := w.happens(0.3) // Sometimes the server's own check runs in the same transaction.
	now := epoch + w.now + w.skew
	w.stats.Commands++

	var got string
	before := w.boundaries
	place := w.transaction(func(tx *store.Tx) {
		if together {
			tx.Expire(now, 1000)
		}
		got = c.real(tx, now)
	})
	if place == "" || place == "after commit" {
		if together {
			w.model.expireAll(now)
		}
		want := c.model(now)
		if place == "" && got != want {
			w.violated("the answer is what the model says", "got %q, want %q", got, want)
		}
	}
	if place != "" {
		w.stats.ServerCrashes[place]++
		w.up = false
		w.files++
		w.after(w.between(5, 250), w.restart)
		return false
	}
	if w.boundaries > before { // Something was written.
		w.compareAll()
	}
	if w.happens(w.faults.lostAnswer) {
		w.stats.LostAnswers++
		return false
	}
	return true
}

// transaction returns the place where the server crashed, or "".
func (w *world) transaction(do func(*store.Tx)) (place string) {
	defer func() {
		if p := recover(); p != nil {
			c, ok := p.(crash)
			if !ok {
				panic(p)
			}
			place = c.place
			w.store.Close()
		}
	}()
	if _, err := w.store.Update(do); err != nil {
		w.violated("the database accepts every write", "%v", err)
	}
	return ""
}

func (w *world) restart() {
	w.open()
	if w.happens(w.faults.clockJump) {
		w.skew = w.between(-300, 300)
	}
	w.compareAll()
	w.sweep(w.generation())
}

// generation identifies this life of the server. Its timers end with it.
func (w *world) generation() int { return w.files }

func (w *world) sweep(generation int) {
	if w.generation() != generation || !w.up {
		return
	}
	w.call(command{
		real:  func(tx *store.Tx, now int64) string { _, err := tx.Expire(now, 1000); return text(err) },
		model: w.model.expireAll,
	})
	w.after(w.between(10, 80), func() { w.sweep(generation) })
}

func text(err error) string {
	switch {
	case err == nil:
		return accepted
	case errors.Is(err, engine.ErrLeaseLost):
		return leaseLost
	case errors.Is(err, engine.ErrRunOver):
		return runOver
	}
	return err.Error()
}

// ---- Time and chance ----

type moment struct {
	at    int64
	order int // Moments at the same time fire in the order they were planned.
	do    func()
}

type timeline []moment

func (t timeline) Len() int { return len(t) }
func (t timeline) Less(i, j int) bool {
	return t[i].at < t[j].at || (t[i].at == t[j].at && t[i].order < t[j].order)
}
func (t timeline) Swap(i, j int) { t[i], t[j] = t[j], t[i] }
func (t *timeline) Push(x any)   { *t = append(*t, x.(moment)) }
func (t *timeline) Pop() any {
	last := (*t)[len(*t)-1]
	*t = (*t)[:len(*t)-1]
	return last
}

func (w *world) after(delay int64, do func()) {
	w.order++
	heap.Push(&w.queue, moment{w.now + delay, w.order, do})
}

func (w *world) between(low, high int64) int64 { return low + w.rng.Int64N(high-low+1) }

// happens draws a number even if the fault is switched off, so that the rest of the run
// stays the same.
func (w *world) happens(chance float64) bool { return w.rng.Float64() < chance }
