package sim

import (
	"reflect"

	"github.com/sankrantisrikar/workflow-engine/audit"
	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/store"
)

// compareAll checks the database against the model after every command.
func (w *world) compareAll() {
	w.checking = true
	defer func() { w.checking = false }()
	_, err := w.store.Update(func(tx *store.Tx) {
		rows, _ := tx.Runs(-1)
		if len(rows) != len(w.model.runs) {
			w.violated("the state is what the model says", "%d runs, want %d", len(rows), len(w.model.runs))
		}
		for _, want := range w.model.runs {
			history, err := tx.History(want.id)
			if err != nil {
				w.violated("an accepted run is never lost", "%v", err)
			}
			if len(history) != len(w.seen[want.id]) {
				w.checkHistory(want, history)
			}
		}
		for _, want := range w.model.runs {
			r, err := tx.Load(want.id)
			if err != nil {
				w.violated("every history can be replayed", "%v", err)
			}
			w.compare(want, r)
		}
		if err := tx.CheckIndex(); err != nil {
			w.violated("the lookup tables match the history", "%v", err)
		}
	})
	if err != nil {
		w.violated("the database can be read", "%v", err)
	}
}

func (w *world) checkHistory(want *modelRun, history []engine.Event) {
	old := w.seen[want.id]
	if len(history) < len(old) || len(old) > 0 && !reflect.DeepEqual(history[:len(old)], old) {
		w.violated("stored history never changes", "run %s", want.id)
	}
	if err := audit.History(want.def, history); err != nil {
		w.violated("the history keeps every promise", "run %s, %v", want.id, err)
	}
	for _, e := range history[len(old):] {
		if e.Kind == engine.AttemptFailed {
			w.stats.Reasons[e.Reason]++
		}
	}
	w.seen[want.id] = history
}

func (w *world) compare(want *modelRun, got *engine.Run) {
	const rule = "the state is what the model says"
	if string(got.Status) != want.status || got.Version != want.def.Version {
		w.violated(rule, "run %s is %s (version %d), want %s (version %d)",
			want.id, got.Status, got.Version, want.status, want.def.Version)
	}
	for _, t := range got.Tasks {
		m := want.tasks[t.Spec.ID]
		name := want.id + "/" + t.Spec.ID
		if string(t.Status) != m.status || t.Attempt != m.attempt || t.Worker != m.worker {
			w.violated(rule, "%s is %s, attempt %d by %q, want %s, attempt %d by %q",
				name, t.Status, t.Attempt, t.Worker, m.status, m.attempt, m.worker)
		}
		if m.unknown {
			if t.Token <= m.token {
				w.violated("each new lease has a higher token", "%s: %d after %d", name, t.Token, m.token)
			}
			m.token, m.unknown = t.Token, false
		}
		if t.Token != m.token {
			w.violated(rule, "%s has token %d, want %d", name, t.Token, m.token)
		}
		if m.status == "ready" && t.ReadyAt != m.due {
			w.violated(rule, "%s is due at %d, want %d", name, t.ReadyAt, m.due)
		}
		if m.status == "running" && (t.LeaseUntil != m.until || t.TimeoutAt != m.timeout) {
			w.violated(rule, "%s ends at %d/%d, want %d/%d", name, t.LeaseUntil, t.TimeoutAt, m.until, m.timeout)
		}
	}
}

// finish checks the effects when all runs are over.
func (w *world) finish() {
	for _, r := range w.model.runs {
		w.stats.Runs[r.status]++
		for id, t := range r.tasks {
			key := r.id + "/" + id
			paid := w.outside.paid[key]
			if paid > 1 {
				w.violated("one payment per task", "%s was paid %d times", key, paid)
			}
			if t.status == "done" {
				w.stats.Tasks++
				if paid != 1 {
					w.violated("a completed task did its work", "%s was never paid", key)
				}
			}
		}
	}
	for key, asked := range w.outside.asked {
		w.stats.Payments++
		if asked > 1 {
			w.stats.PaidTwice++
		}
		if w.outside.paid[key] > 1 {
			w.stats.DoublePayments++
		}
		w.stats.Letters++
		if w.outside.letters[key] > 1 {
			w.stats.DoubleLetters++
		}
	}
}
