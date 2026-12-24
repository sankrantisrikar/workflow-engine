package demo

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/shop"
)

var errBusy = errors.New("another action is still running")

// act does what a button says. The guided actions take a while and run in the background.
func (d *Demo) act(action, target string) error {
	guided := map[string]func() error{"guide-start": d.guideStart, "guide-kill": d.guideKill,
		"guide-sleeper": d.guideSleeper, "guide-server": d.guideServer}
	simple := map[string]func() error{
		"order-1": func() error { _, err := d.order(shop.Input{}, 1); return err },
		"order-2": func() error {
			if err := d.cluster.Define(d.ctx, shop.Order(2)); err != nil {
				return err
			}
			_, err := d.order(shop.Input{}, 2)
			return err
		},
		"cancel":       func() error { return d.cluster.Cancel(d.ctx, target) },
		"kill":         func() error { d.cluster.KillWorker(target); return nil },
		"freeze":       func() error { d.cluster.Freeze(target); return nil },
		"thaw":         func() error { d.cluster.Thaw(target); return nil },
		"start-worker": func() error { return d.cluster.StartWorker(target) },
		"kill-server":  func() error { d.forgetNothing(); d.cluster.KillServer(); return nil },
		"start-server": d.cluster.StartServer,
	}
	if do := simple[action]; do != nil {
		if slices.Contains([]string{"kill", "freeze", "thaw", "start-worker"}, action) && !slices.Contains(workerNames, target) {
			return fmt.Errorf("no worker is named %q", target)
		}
		return do()
	}
	do := guided[action]
	if do == nil {
		return fmt.Errorf("unknown action %q", action)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state.Busy {
		return errBusy
	}
	d.state.Busy, d.state.Problem = true, ""
	d.recorder.mark(action)
	d.done.Go(func() {
		err := do()
		d.mu.Lock()
		defer d.mu.Unlock()
		d.state.Busy = false
		if err != nil && d.ctx.Err() == nil {
			d.state.Problem = err.Error()
		}
	})
	return nil
}

// forgetNothing keeps the refusals that the server holds only in memory.
func (d *Demo) forgetNothing() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.old = slices.Clone(d.state.Refusals)
}

// waitFor looks at the state until the condition holds.
func (d *Demo) waitFor(what string, holds func(State) bool) error {
	for range 600 {
		if d.ctx.Err() != nil {
			return d.ctx.Err()
		}
		d.mu.Lock()
		s := d.state
		d.mu.Unlock()
		if holds(s) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("this did not happen within 30 seconds: %s", what)
}

func (s State) run(id string) *Run {
	for i := range s.Runs {
		if s.Runs[i].ID == id {
			return &s.Runs[i]
		}
	}
	return nil
}

func ended(id string) func(State) bool {
	return func(s State) bool { r := s.run(id); return r != nil && over(r.Events) }
}

// startHeld starts an order whose first payment attempt stops after the payment, and waits
// until the bank has the money. It returns the worker that holds the task.
func (d *Demo) startHeld(hold int64) (id, holder string, err error) {
	if err := d.heal(); err != nil {
		return "", "", err
	}
	if id, err = d.order(shop.Input{Hold: "charge_card", HoldMs: hold}, 1); err != nil {
		return "", "", err
	}
	err = d.waitFor("the payment", func(s State) bool {
		for _, e := range s.Bank {
			if e.Key == id+"/charge_card" {
				holder = e.Worker
				return true
			}
		}
		return false
	})
	return id, holder, err
}

func (d *Demo) guideStart() error {
	_, _, err := d.startHeld(holdMs)
	return err
}

// guideKill kills the worker that holds the payment task of the newest order.
func (d *Demo) guideKill() error {
	d.mu.Lock()
	s := d.state
	d.mu.Unlock()
	if len(s.Runs) == 0 {
		return errors.New("no order is running")
	}
	run := s.Runs[len(s.Runs)-1]
	task := run.States[len(run.States)-1]["charge_card"]
	if task.Status != engine.Running {
		return errors.New("no worker holds the payment task")
	}
	d.cluster.KillWorker(task.Worker)
	return d.waitFor("the end of the order", ended(run.ID))
}

// guideSleeper freezes the worker after its payment and wakes it up when the order is done.
func (d *Demo) guideSleeper() error {
	id, holder, err := d.startHeld(sleeperMs)
	if err != nil {
		return err
	}
	d.cluster.Freeze(holder)
	if err := d.waitFor("the end of the order", ended(id)); err != nil {
		return err
	}
	time.Sleep(time.Second)
	d.cluster.Thaw(holder)
	return d.waitFor("the refused result", func(s State) bool {
		return slices.ContainsFunc(s.Refusals, func(r refusal) bool { return r.Lease.Run == id && r.Action == "complete" })
	})
}

// guideServer publishes version 2 while an order runs, then kills the server.
func (d *Demo) guideServer() error {
	if err := d.heal(); err != nil {
		return err
	}
	id, err := d.order(shop.Input{}, 1)
	if err != nil {
		return err
	}
	if err := d.cluster.Define(d.ctx, shop.Order(2)); err != nil {
		return err
	}
	err = d.waitFor("the payment task to start", func(s State) bool {
		r := s.run(id)
		return r != nil && r.States[len(r.States)-1]["charge_card"].Status == engine.Running
	})
	if err != nil {
		return err
	}
	d.forgetNothing()
	d.cluster.KillServer()
	time.Sleep(1500 * time.Millisecond)
	if err := d.cluster.StartServer(); err != nil {
		return err
	}
	return d.waitFor("the end of the order", ended(id))
}
