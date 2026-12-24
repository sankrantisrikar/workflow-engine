// Package bench measures what durability costs, against a plain runner in memory.
package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/sankrantisrikar/workflow-engine/client"
	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/internal/meta"
	"github.com/sankrantisrikar/workflow-engine/memrun"
	"github.com/sankrantisrikar/workflow-engine/server"
	"github.com/sankrantisrikar/workflow-engine/shop"
	"github.com/sankrantisrikar/workflow-engine/store"
	"github.com/sankrantisrikar/workflow-engine/worker"
)

const (
	repeats    = 5
	chainTasks = 10
	chainRuns  = 10 // Per repeat.
)

// setup is one way to run the same work. The steps show where the cost comes from.
type setup struct {
	Name   string `json:"name"`
	memory bool
	noSync bool
	http   bool
	orders map[int]int // Orders per sample, by number of workers: enough for about a second.
}

var setups = []setup{
	{Name: "Plain runner in memory", memory: true, orders: map[int]int{1: 20_000, 8: 20_000, 64: 20_000}},
	{Name: "Engine, no disk sync, no HTTP", noSync: true, orders: map[int]int{1: 400, 8: 600, 64: 600}},
	{Name: "Engine, disk sync, no HTTP", orders: map[int]int{1: 30, 8: 100, 64: 400}},
	{Name: "Engine, disk sync, HTTP (as shipped)", http: true, orders: map[int]int{1: 30, 8: 100, 64: 400}},
}

var levels = []int{1, 8, 64}

// Throughput is one sample.
type Throughput struct {
	Setup     string  `json:"setup"`
	Workers   int     `json:"workers"`
	Tasks     int     `json:"tasks"`
	Seconds   float64 `json:"seconds"`
	PerSecond float64 `json:"per_second"`
}

// Delay is the time between the end of one handler and the start of the next in a chain.
type Delay struct {
	Setup string  `json:"setup"`
	Gaps  int     `json:"gaps"`
	P50   float64 `json:"p50_ms"`
	P99   float64 `json:"p99_ms"`
}

// Report is results/bench.json.
type Report struct {
	Meta       meta.Info    `json:"meta"`
	LoadAfter  string       `json:"load_average_after"`
	SyncMs     []float64    `json:"disk_sync_ms"` // One small write and sync, alone.
	Setups     []setup      `json:"setups"`
	Throughput []Throughput `json:"throughput"`
	Delay      []Delay      `json:"delay"`
	Recovery   Recovery     `json:"recovery"`
}

// Run measures everything. binary is this program, for the parts that kill processes.
func Run(binary string) (Report, error) {
	r := Report{Meta: meta.Collect(), Setups: setups}
	dir, err := os.MkdirTemp("", "workflow-bench-")
	if err != nil {
		return r, err
	}
	defer os.RemoveAll(dir)
	if r.SyncMs, err = diskSync(dir); err != nil {
		return r, err
	}
	// Repeats go around all setups, so that a busy moment does not hit only one of them.
	for n := range repeats {
		for _, s := range setups {
			for _, workers := range levels {
				t, err := throughput(s, workers, dir)
				if err != nil {
					return r, fmt.Errorf("%s: %w", s.Name, err)
				}
				fmt.Printf("%d/%d  %-38s %2d workers  %9.0f tasks/s\n", n+1, repeats, s.Name, workers, t.PerSecond)
				r.Throughput = append(r.Throughput, t)
			}
			d, err := delay(s, dir)
			if err != nil {
				return r, fmt.Errorf("%s: %w", s.Name, err)
			}
			fmt.Printf("%d/%d  %-38s next task after p50 %.3f ms, p99 %.3f ms\n", n+1, repeats, s.Name, d.P50, d.P99)
			r.Delay = append(r.Delay, d)
		}
	}
	if r.Recovery, err = recovery(binary, dir); err != nil {
		return r, err
	}
	r.LoadAfter = meta.Collect().Load
	return r, nil
}

func diskSync(dir string) ([]float64, error) {
	f, err := os.Create(filepath.Join(dir, "sync"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var ms []float64
	for range 100 {
		start := time.Now()
		if _, err := f.Write(make([]byte, 4096)); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil { // On macOS Go asks for a full flush of the drive.
			return nil, err
		}
		ms = append(ms, since(start))
	}
	slices.Sort(ms)
	return ms, nil
}

func since(t time.Time) float64 { return float64(time.Since(t).Microseconds()) / 1000 }

// load starts all orders, then lets the workers begin, and returns how long they took.
func load(s setup, workers, orders int, d flow.Definition, h worker.Handler, dir string) (time.Duration, error) {
	handlers := map[string]worker.Handler{}
	for _, t := range d.Tasks {
		handlers[t.Kind] = h
	}
	if s.memory {
		r := memrun.New(0, handlers)
		for i := range orders {
			r.Start(fmt.Sprint("o", i), d, nil)
		}
		start := time.Now()
		r.Work(workers)
		r.Wait()
		return time.Since(start), nil
	}

	folder, err := os.MkdirTemp(dir, "load-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(folder)
	file, err := store.Open(filepath.Join(folder, "w.db"), store.Options{NoSync: s.noSync})
	if err != nil {
		return 0, err
	}
	defer file.Close()
	now := time.Now().UnixMilli()
	var failed error
	_, err = file.Update(func(tx *store.Tx) {
		failed = tx.Define(d)
		for i := range orders {
			if failed == nil {
				failed = tx.Start(fmt.Sprint("o", i), d.Name, d.Version, nil, now)
			}
		}
	})
	if err != nil || failed != nil {
		return 0, fmt.Errorf("prepare: %v %v", err, failed)
	}
	service := server.New(file, server.Options{})
	defer service.Close()
	var target worker.Engine = service
	if s.http {
		web := httptest.NewServer(service.Handler())
		defer web.Close()
		target = client.New(web.URL)
	}

	// The last task of each order is the only one without followers.
	last := lastTask(d)
	var left sync.WaitGroup
	left.Add(orders)
	counted := &countDone{Engine: target, last: last, left: &left}
	ctx, stop := context.WithCancel(context.Background())
	var pool sync.WaitGroup
	start := time.Now()
	w := worker.Worker{Name: "bench", Engine: counted, Handlers: handlers, Slots: workers}
	pool.Go(func() { w.Run(ctx) })
	left.Wait()
	took := time.Since(start)
	stop()
	pool.Wait()
	return took, check(service, orders)
}

// check refuses a measurement whose orders did not all complete.
func check(s *server.Service, orders int) error {
	status, err := s.Status()
	if err == nil && status.Counts[engine.Done] != orders {
		err = fmt.Errorf("%d of %d orders are done", status.Counts[engine.Done], orders)
	}
	return err
}

func lastTask(d flow.Definition) string { return d.Tasks[len(d.Tasks)-1].ID }

// countDone notices when the server has confirmed the last task of an order.
type countDone struct {
	worker.Engine
	last string
	left *sync.WaitGroup
}

func (c *countDone) Complete(ctx context.Context, name string, l store.Lease, output json.RawMessage) error {
	err := c.Engine.Complete(ctx, name, l, output)
	if err == nil && l.Task == c.last {
		c.left.Done()
	}
	return err
}

func nothing(context.Context, store.Job) (any, error) { return nil, nil }

func throughput(s setup, workers int, dir string) (Throughput, error) {
	d := shop.Order(1)
	orders := s.orders[workers]
	took, err := load(s, workers, orders, d, nothing, dir)
	tasks := orders * len(d.Tasks)
	return Throughput{Setup: s.Name, Workers: workers, Tasks: tasks, Seconds: took.Seconds(),
		PerSecond: float64(tasks) / took.Seconds()}, err
}

// delay runs chains one after another with two workers, so a worker is always free.
func delay(s setup, dir string) (Delay, error) {
	d := flow.Definition{Name: "chain", Version: 1}
	for i := range chainTasks {
		t := shop.Order(1).Tasks[0]
		t.ID, t.Kind = fmt.Sprintf("t%02d", i), "link"
		if i > 0 {
			t.Needs = []string{d.Tasks[i-1].ID}
		}
		d.Tasks = append(d.Tasks, t)
	}
	var gaps []float64
	for range chainRuns {
		var mu sync.Mutex
		var ended time.Time
		_, err := load(s, 2, 1, d, func(context.Context, store.Job) (any, error) {
			mu.Lock()
			defer mu.Unlock()
			if !ended.IsZero() {
				gaps = append(gaps, float64(time.Since(ended).Nanoseconds())/1e6)
			}
			ended = time.Now()
			return nil, nil
		}, dir)
		if err != nil {
			return Delay{}, err
		}
	}
	slices.Sort(gaps)
	return Delay{Setup: s.Name, Gaps: len(gaps), P50: gaps[len(gaps)/2], P99: gaps[len(gaps)*99/100]}, nil
}
