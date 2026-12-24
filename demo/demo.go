// Package demo runs the example shop on real processes and shows it on a page. It can kill
// and freeze these processes, and it records everything for the replay.
package demo

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"time"

	"github.com/sankrantisrikar/workflow-engine/bank"
	"github.com/sankrantisrikar/workflow-engine/cluster"
	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/results"
	"github.com/sankrantisrikar/workflow-engine/server"
	"github.com/sankrantisrikar/workflow-engine/shop"
	"github.com/sankrantisrikar/workflow-engine/web"
)

const (
	lease     = 3 * time.Second
	stepMs    = 700    // How long each task takes, so that a person can follow.
	holdMs    = 60_000 // How long a held task waits for the visitor to kill its worker.
	sleeperMs = 1_500
	pollEvery = 60 * time.Millisecond
	shownRuns = 6
)

var workerNames = []string{"worker-1", "worker-2", "worker-3"}

// Worker is a worker process.
type Worker struct {
	Name  string `json:"name"`
	State string `json:"state"` // running, frozen or killed
	PID   int    `json:"pid"`
}

// Run is one order with its history, and the state of all tasks after each event.
type Run struct {
	ID      string                    `json:"id"`
	Version int                       `json:"version"`
	Tasks   []Node                    `json:"tasks"`
	Events  []engine.Event            `json:"events"`
	States  []map[string]*engine.Task `json:"states"`
}

// Node is a task in the graph.
type Node struct {
	ID          string   `json:"id"`
	Needs       []string `json:"needs"`
	MaxAttempts int      `json:"max_attempts"`
}

// State is everything the page shows.
type State struct {
	Now      int64            `json:"now"`
	ServerUp bool             `json:"server_up"`
	Workers  []Worker         `json:"workers"`
	Runs     []Run            `json:"runs"` // Oldest first.
	Bank     []bank.Entry     `json:"bank"`
	Refusals []server.Refusal `json:"refusals"`
	Busy     bool             `json:"busy"` // A guided action is still going on.
	Problem  string           `json:"problem,omitempty"`
}

// Demo owns the processes.
type Demo struct {
	cluster  *cluster.Cluster
	bank     *bank.Bank
	bankWeb  *httptest.Server
	stop     context.CancelFunc
	ctx      context.Context
	done     sync.WaitGroup
	mu       sync.Mutex
	state    State
	orders   int
	old      []server.Refusal // From before the last restart of the server, which forgets them.
	recorder recorder
}

// New starts the server and three workers.
func New(binary, dir string) (*Demo, error) {
	d := &Demo{bank: bank.New()}
	d.bankWeb = httptest.NewServer(d.bank.Handler())
	d.ctx, d.stop = context.WithCancel(context.Background())
	var err error
	d.cluster, err = cluster.Start(cluster.Options{Binary: binary, Dir: dir, Bank: d.bankWeb.URL, Lease: lease})
	if err != nil {
		d.bankWeb.Close()
		return nil, err
	}
	if err := d.cluster.Define(d.ctx, shop.Order(1)); err != nil {
		d.Close()
		return nil, err
	}
	if err := d.heal(); err != nil {
		d.Close()
		return nil, err
	}
	d.look()
	d.done.Go(d.watch)
	return d, nil
}

// Close stops all processes.
func (d *Demo) Close() {
	d.stop()
	d.done.Wait()
	d.cluster.Close()
	d.bankWeb.CloseClientConnections()
	d.bankWeb.Close()
}

// heal starts everything that is stopped.
func (d *Demo) heal() error {
	if err := d.cluster.StartServer(); err != nil {
		return err
	}
	for _, name := range workerNames {
		d.cluster.Thaw(name)
		if err := d.cluster.StartWorker(name); err != nil {
			return err
		}
	}
	return nil
}

// watch reads the state again and again, for the page and the recording.
func (d *Demo) watch() {
	for d.ctx.Err() == nil {
		d.look()
		time.Sleep(pollEvery)
	}
}

func (d *Demo) look() {
	d.cluster.Ended() // Notices workers that died by themselves.
	s := State{ServerUp: d.cluster.ServerUp(), Bank: d.bank.Entries()}
	for _, name := range workerNames {
		state, pid := d.cluster.WorkerState(name)
		s.Workers = append(s.Workers, Worker{name, state, pid})
	}
	d.mu.Lock()
	known := d.state.Runs
	d.mu.Unlock()
	runs, refusals, err := d.ask(known)

	d.mu.Lock()
	defer d.mu.Unlock()
	s.Now, s.Busy, s.Problem = time.Now().UnixMilli(), d.state.Busy, d.state.Problem
	if err == nil {
		s.Runs, s.Refusals = runs, append(append([]server.Refusal{}, d.old...), refusals...)
	} else { // The server is down. The page keeps what it knew.
		s.Runs, s.Refusals = d.state.Runs, d.state.Refusals
	}
	d.state = s
	d.recorder.add(s)
}

// ask reads the newest orders from the server. Finished ones do not change any more.
func (d *Demo) ask(known []Run) ([]Run, []server.Refusal, error) {
	ctx, cancel := context.WithTimeout(d.ctx, time.Second)
	defer cancel()
	status, err := d.cluster.Status(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows := status.Runs[:min(len(status.Runs), shownRuns)]
	runs := []Run{}
	for _, row := range slices.Backward(rows) {
		i := slices.IndexFunc(known, func(r Run) bool { return r.ID == row.ID })
		if i >= 0 && over(known[i].Events) {
			runs = append(runs, known[i])
			continue
		}
		view, err := d.cluster.Client.Run(ctx, row.ID)
		if err != nil {
			return nil, nil, err
		}
		run, err := describe(row.ID, view)
		if err != nil {
			return nil, nil, err
		}
		runs = append(runs, run)
	}
	return runs, status.Refusals, nil
}

func over(events []engine.Event) bool {
	switch events[len(events)-1].Kind {
	case engine.RunCompleted, engine.RunFailed, engine.RunCancelled:
		return true
	}
	return false
}

// describe replays the history up to each event, with the same code that the server uses.
func describe(id string, view server.RunView) (Run, error) {
	run := Run{ID: id, Version: view.Definition.Version, Events: view.Events}
	for _, t := range view.Definition.Tasks {
		run.Tasks = append(run.Tasks, Node{t.ID, append([]string{}, t.Needs...), t.MaxAttempts})
	}
	for n := range view.Events {
		r, err := engine.Replay(id, view.Definition, view.Events[:n+1])
		if err != nil {
			return run, err
		}
		tasks := map[string]*engine.Task{}
		for _, t := range r.Tasks {
			tasks[t.Spec.ID] = t
		}
		run.States = append(run.States, tasks)
	}
	return run, nil
}

// Handler serves the page, its data and the buttons.
func (d *Demo) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(web.Files))
	mux.Handle("GET /results/", http.StripPrefix("/results/", http.FileServerFS(fs.FS(results.Files))))
	mux.HandleFunc("GET /state.json", func(w http.ResponseWriter, _ *http.Request) {
		d.mu.Lock()
		s := d.state
		d.mu.Unlock()
		s.Now = time.Now().UnixMilli()
		writeJSON(w, s)
	})
	mux.HandleFunc("GET /recording.json", func(w http.ResponseWriter, _ *http.Request) {
		d.mu.Lock()
		defer d.mu.Unlock()
		writeJSON(w, d.recorder.result(d.state))
	})
	mux.HandleFunc("POST /act/{action}", func(w http.ResponseWriter, r *http.Request) {
		if err := d.act(r.PathValue("action"), r.URL.Query().Get("target")); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		writeJSON(w, map[string]bool{"ok": true})
	})
	return http.NewCrossOriginProtection().Handler(mux)
}

func writeJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(body)
}

func (d *Demo) order(in shop.Input, version int) (string, error) {
	d.mu.Lock()
	d.orders++
	id := fmt.Sprintf("order-%d", d.orders)
	d.mu.Unlock()
	in.Cents, in.StepMs = 4200, stepMs
	text, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	return id, d.cluster.Start(d.ctx, server.StartRequest{ID: id, Workflow: "order", Version: version, Input: text})
}
