// Package worker claims tasks, runs them and reports the result.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/store"
)

// Engine is the server, seen from a worker. client.Client and server.Service both fit.
type Engine interface {
	Claim(ctx context.Context, worker string, kinds []string) (*store.Job, error)
	Extend(ctx context.Context, worker string, l store.Lease) error
	Complete(ctx context.Context, worker string, l store.Lease, output json.RawMessage) error
	Fail(ctx context.Context, worker string, l store.Lease, message string, permanent bool) error
}

// Handler does one task. It may run again after a crash, also when its work was finished.
// So each effect should carry job.Key. ctx ends when the lease is lost or the time is up.
type Handler func(ctx context.Context, job store.Job) (output any, err error)

// Permanent marks an error that another attempt cannot fix, such as a declined card.
func Permanent(err error) error { return permanent{err} }

type permanent struct{ error }

const retryPause = 100 * time.Millisecond

// Worker runs handlers.
type Worker struct {
	Name     string
	Engine   Engine
	Handlers map[string]Handler // By task kind.
	Slots    int                // Tasks at the same time. Default 1.
}

// Run works until ctx ends. It finishes the tasks it holds before it returns.
func (w *Worker) Run(ctx context.Context) {
	var kinds []string
	for kind := range w.Handlers {
		kinds = append(kinds, kind)
	}
	var slots sync.WaitGroup
	for range max(w.Slots, 1) {
		slots.Go(func() {
			for ctx.Err() == nil {
				job, err := w.Engine.Claim(ctx, w.Name, kinds)
				if err != nil {
					pause(ctx, retryPause) // The server is down. It may come back.
				} else if job != nil {
					w.do(*job)
				}
			}
		})
	}
	slots.Wait()
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func (w *Worker) do(job store.Job) {
	end := time.Now().Add(time.Duration(job.TimeoutMs) * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), end)
	var beat sync.WaitGroup
	beat.Go(func() { w.keepLease(ctx, cancel, job) })
	output, err := run(ctx, w.Handlers[job.Kind], job)
	cancel()
	beat.Wait()
	w.report(job, output, err, end)
}

// run calls the handler. A panic fails the attempt, not the worker.
func run(ctx context.Context, handler Handler, job store.Job) (output json.RawMessage, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("the handler panicked: %v", p)
		}
	}()
	result, err := handler(ctx, job)
	if err != nil {
		return nil, err
	}
	return json.Marshal(result)
}

// keepLease extends the lease three times per lease length. When the lease is lost, it
// cancels the handler.
func (w *Worker) keepLease(ctx context.Context, cancel context.CancelFunc, job store.Job) {
	timer := time.NewTicker(max(time.Duration(job.LeaseMs)*time.Millisecond/3, time.Millisecond))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if errors.Is(w.Engine.Extend(ctx, w.Name, job.Lease()), engine.ErrLeaseLost) {
				cancel()
				return
			}
		}
	}
}

// report repeats until the server has answered. That is safe: the server accepts the same
// result twice and refuses one whose lease is lost. The server decides that, not the worker,
// so a result is sent even if the worker believes that the lease is gone. After the timeout
// of the attempt the server would refuse it anyway, so the worker gives up.
func (w *Worker) report(job store.Job, output json.RawMessage, failure error, giveUp time.Time) {
	for {
		ctx := context.Background()
		var err error
		if failure == nil {
			err = w.Engine.Complete(ctx, w.Name, job.Lease(), output)
		} else {
			err = w.Engine.Fail(ctx, w.Name, job.Lease(), failure.Error(), errors.As(failure, &permanent{}))
		}
		if err == nil || errors.Is(err, engine.ErrLeaseLost) || time.Now().After(giveUp) {
			return
		}
		time.Sleep(retryPause)
	}
}
