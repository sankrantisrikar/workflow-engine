package sim

import (
	"encoding/json"
	"fmt"

	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/store"
)

// faults are chances per opportunity. They become zero when the quiet time begins.
type faults struct {
	serverCrash float64 // Per command.
	clockJump   float64 // Per restart of the server.
	lostAnswer  float64 // Per command.
	repeat      float64 // Per result: the network delivers it a second time, later.
	workerFault bool    // Workers crash and freeze.
	taskError   float64 // Per attempt.
	hang        float64 // Per attempt: it takes longer than most timeouts.
	cancel      float64 // Per run.
}

var (
	allFaults = faults{serverCrash: 0.02, clockJump: 0.3, lostAnswer: 0.05, repeat: 0.15,
		workerFault: true, taskError: 0.12, hang: 0.08, cancel: 0.1}
	onlyErrors = faults{taskError: 0.2}
)

// plan decides what happens in this run before it begins.
func (w *world) plan() {
	w.define(w.randomFlow(1))
	for i := range w.between(1, 3) {
		id := fmt.Sprintf("run%d", i)
		w.planned = append(w.planned, id)
		begin := w.between(0, 200)
		w.after(begin, func() { w.start(id) })
		if w.happens(w.faults.cancel) {
			w.after(begin+w.between(1, 400), func() { w.cancel(id) })
		}
	}
	if w.happens(0.5) { // A new version while older runs may be open.
		second := w.randomFlow(2)
		w.after(w.between(0, 250), func() { w.define(second) })
	}
	for i := range workers {
		p := &worker{name: fmt.Sprintf("w%d", i+1)}
		w.workers = append(w.workers, p)
		w.as(p, w.between(0, 30), func() { w.claim(p) })
	}
	w.sweep(w.generation())
	if w.faults.workerFault {
		w.after(w.between(10, 150), w.breakWorker)
	}
	w.after(faultsUntil, func() { w.faults = faults{} })
}

// randomFlow makes a graph of 2 to 5 tasks with random needs and tight limits.
func (w *world) randomFlow(version int) flow.Definition {
	d := flow.Definition{Name: "flow", Version: version}
	for i := range w.between(2, 5) {
		t := flow.Task{ID: fmt.Sprintf("t%d", i), Kind: "work", MaxAttempts: int(w.between(2, 5)),
			TimeoutMs: w.between(120, 400), BackoffMs: w.between(5, 40), MaxDelayMs: 100}
		for _, earlier := range d.Tasks {
			if w.happens(0.4) {
				t.Needs = append(t.Needs, earlier.ID)
			}
		}
		d.Tasks = append(d.Tasks, t)
	}
	return d
}

// ---- Clients: they repeat a request until they get an answer ----

func (w *world) define(d flow.Definition) {
	answered := w.call(command{
		real:  func(tx *store.Tx, _ int64) string { return text(tx.Define(d)) },
		model: func(int64) string { return w.model.defineOnce(d) },
	})
	if !answered {
		w.after(20, func() { w.define(d) })
	}
}

func (w *world) start(id string) {
	input := json.RawMessage(`{"order":"` + id + `"}`)
	answered := len(w.model.versions) > 0 && w.call(command{
		real:  func(tx *store.Tx, now int64) string { return text(tx.Start(id, "flow", 0, input, now)) },
		model: func(now int64) string { return w.model.start(id, now) },
	})
	if !answered {
		w.after(20, func() { w.start(id) })
	}
}

func (w *world) cancel(id string) {
	answered := w.model.run(id) != nil && w.call(command{
		real:  func(tx *store.Tx, now int64) string { return text(tx.Cancel(id, now)) },
		model: func(now int64) string { return w.model.cancel(id, now) },
	})
	if !answered && w.now < faultsUntil {
		w.after(20, func() { w.cancel(id) })
	}
}

// ---- Workers ----

// worker is one simulated worker process. It does one task at a time.
type worker struct {
	name        string
	life        int // Grows with each crash. Plans of an earlier life are dropped.
	frozenUntil int64
}

// as plans something that this worker will do. A crash cancels it. A freeze delays it: the
// worker wakes up later and goes on as if nothing had happened.
func (w *world) as(p *worker, delay int64, do func()) {
	life := p.life
	var act func()
	act = func() {
		switch {
		case p.life != life:
		case w.now < p.frozenUntil:
			w.after(p.frozenUntil-w.now, act)
		default:
			do()
		}
	}
	w.after(delay, act)
}

func (w *world) breakWorker() {
	if w.now >= faultsUntil {
		return
	}
	p := w.workers[w.rng.IntN(len(w.workers))]
	if w.happens(0.5) {
		w.stats.WorkerCrashes++
		p.life++
		p.frozenUntil = 0
		w.as(p, w.between(10, 300), func() { w.claim(p) })
	} else {
		w.stats.Pauses++
		p.frozenUntil = w.now + w.between(20, 400)
	}
	w.after(w.between(10, 300), w.breakWorker)
}

// attempt is what a worker remembers about the task it is doing.
type attempt struct {
	job      store.Job
	reported bool
	dropped  bool
}

func (w *world) claim(p *worker) {
	var job *store.Job
	answered := w.call(command{
		real: func(tx *store.Tx, now int64) string {
			var err error
			job, err = tx.Claim(p.name, []string{"work"}, now, leaseMs)
			if err != nil {
				return err.Error()
			}
			if job == nil {
				return nothing
			}
			return fmt.Sprintf("%s/%s attempt %d", job.Run, job.Task, job.Attempt)
		},
		model: func(now int64) string { return w.model.claim(p.name, now) },
	})
	if !answered || job == nil {
		w.as(p, w.between(5, 60), func() { w.claim(p) })
		return
	}
	a := &attempt{job: *job}
	work := w.between(1, 80)
	if w.happens(w.faults.hang) {
		work = w.between(100, 600)
	}
	w.as(p, w.between(0, work), func() { w.effect(a) })
	w.as(p, leaseMs/3, func() { w.extend(p, a) })
	w.as(p, work, func() { w.report(p, a) })
}

// effect does something outside the engine: a payment with the key, and a letter without.
func (w *world) effect(a *attempt) {
	if a.dropped {
		return
	}
	w.outside.pay(a.job)
	w.outside.letters[a.job.Run+"/"+a.job.Task]++
}

func (w *world) extend(p *worker, a *attempt) {
	if a.reported || a.dropped {
		return
	}
	l, got := a.job.Lease(), ""
	answered := w.call(command{
		real:  func(tx *store.Tx, now int64) string { got = text(tx.Extend(l, now, leaseMs)); return got },
		model: func(now int64) string { return w.model.extend(l.Run, l.Task, l.Token, now) },
	})
	// Half of the workers stop when they learn that the lease is lost. The others go on,
	// like code that ignores its cancel signal.
	if answered && got == leaseLost && w.happens(0.5) {
		a.dropped = true
		w.as(p, 1, func() { w.claim(p) })
		return
	}
	w.as(p, leaseMs/3, func() { w.extend(p, a) })
}

func (w *world) report(p *worker, a *attempt) {
	if a.dropped {
		return
	}
	w.send(p, a, w.happens(w.faults.taskError), w.happens(0.1))
}

// send repeats the result until the server answers.
func (w *world) send(p *worker, a *attempt, failed, permanent bool) {
	if a.dropped {
		return
	}
	l, got := a.job.Lease(), ""
	c := command{
		real: func(tx *store.Tx, now int64) string {
			got = text(tx.Complete(l, json.RawMessage(`{"by":"`+p.name+`"}`), now))
			return got
		},
		model: func(now int64) string { return w.model.complete(l.Run, l.Task, l.Token, now) },
	}
	if failed {
		c = command{
			real:  func(tx *store.Tx, now int64) string { got = text(tx.Fail(l, "error", permanent, now)); return got },
			model: func(now int64) string { return w.model.fail(l.Run, l.Task, l.Token, permanent, now) },
		}
	}
	if w.happens(w.faults.repeat) {
		w.stats.Repeated++
		w.after(w.between(1, 300), func() { w.call(c) })
	}
	if !w.call(c) {
		w.as(p, w.between(5, 50), func() { w.send(p, a, failed, permanent) })
		return
	}
	if got == leaseLost {
		w.stats.Refused++
	}
	a.reported = true
	w.as(p, 1, func() { w.claim(p) })
}

// ---- The world outside the engine ----

type outside struct {
	receipts map[string]bool // By idempotency key.
	paid     map[string]int  // Payments made, by run and task.
	asked    map[string]int  // Payment requests, by run and task.
	letters  map[string]int  // Letters sent, by run and task. The post office knows no keys.
}

func newOutside() outside {
	return outside{map[string]bool{}, map[string]int{}, map[string]int{}, map[string]int{}}
}

func (o outside) pay(job store.Job) {
	o.asked[job.Run+"/"+job.Task]++
	if !o.receipts[job.Key] {
		o.receipts[job.Key] = true
		o.paid[job.Run+"/"+job.Task]++
	}
}
