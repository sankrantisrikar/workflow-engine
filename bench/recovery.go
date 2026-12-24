package bench

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/sankrantisrikar/workflow-engine/bank"
	"github.com/sankrantisrikar/workflow-engine/cluster"
	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/memrun"
	"github.com/sankrantisrikar/workflow-engine/server"
	"github.com/sankrantisrikar/workflow-engine/shop"
	"github.com/sankrantisrikar/workflow-engine/store"
	"github.com/sankrantisrikar/workflow-engine/worker"
)

const (
	recoveryLease = time.Second
	workerKills   = 20
	serverKills   = 10
	batchOrders   = 200
	batchWorkers  = 8
	batchTaskTime = 5 * time.Millisecond
	batchRepeats  = 5
)

// Recovery holds the measurements that kill real processes with SIGKILL.
type Recovery struct {
	LeaseMs int64 `json:"lease_ms"`
	// From the kill of a busy worker to the start of the next attempt.
	WorkerMs []float64 `json:"worker_ms"`
	// From the kill of the server, through its restart, to the first answered claim.
	Server []ServerRecovery `json:"server"`
	Batch  []Batch          `json:"batch"`
}

// ServerRecovery is measured with a number of open runs in the file.
type ServerRecovery struct {
	OpenRuns int       `json:"open_runs"`
	Ms       []float64 `json:"ms"`
}

// Batch is one batch of orders in one process that is killed in the middle and restarted.
type Batch struct {
	Mode       string  `json:"mode"`
	Tasks      int     `json:"tasks"`
	CalmMs     float64 `json:"without_kill_ms"`
	DoneAtKill int     `json:"tasks_done_at_kill"`
	FinishMs   float64 `json:"restart_to_finish_ms"`
	Repeated   int     `json:"tasks_done_again"`
}

func recovery(binary, dir string) (r Recovery, err error) {
	r.LeaseMs = recoveryLease.Milliseconds()
	if r.WorkerMs, err = killWorkers(binary, dir); err != nil {
		return r, fmt.Errorf("worker recovery: %w", err)
	}
	fmt.Printf("worker killed: next attempt after %.0f ms\n", r.WorkerMs)
	for _, open := range []int{0, 1_000, 20_000} {
		ms, err := killServer(binary, dir, open)
		if err != nil {
			return r, fmt.Errorf("server recovery: %w", err)
		}
		fmt.Printf("server killed with %d open runs: works again after %.0f ms\n", open, ms)
		r.Server = append(r.Server, ServerRecovery{open, ms})
	}
	for range batchRepeats {
		for _, mode := range []string{"memory", "durable"} {
			b, err := killBatch(binary, dir, mode)
			if err != nil {
				return r, fmt.Errorf("%s batch: %w", mode, err)
			}
			fmt.Printf("batch %+v\n", b)
			r.Batch = append(r.Batch, b)
		}
	}
	return r, nil
}

func waitFor(what string, holds func() bool) error {
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		if holds() {
			return nil
		}
	}
	return fmt.Errorf("this did not happen within 30 s: %s", what)
}

func killWorkers(binary, dir string) ([]float64, error) {
	ctx := context.Background()
	money := bank.New()
	web := httptest.NewServer(money.Handler())
	defer web.Close()
	folder, err := os.MkdirTemp(dir, "workers-")
	if err != nil {
		return nil, err
	}
	c, err := cluster.Start(cluster.Options{Binary: binary, Dir: folder, Bank: web.URL, Lease: recoveryLease})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	if err := c.Define(ctx, shop.Order(1)); err != nil {
		return nil, err
	}
	var ms []float64
	for i := range workerKills {
		for _, name := range []string{"w1", "w2", "w3"} {
			if err := c.StartWorker(name); err != nil {
				return nil, err
			}
		}
		id := fmt.Sprint("o", i)
		input, _ := json.Marshal(shop.Input{Cents: 1, Hold: "charge_card", HoldMs: 60_000})
		if err := c.Start(ctx, server.StartRequest{ID: id, Workflow: "order", Input: input}); err != nil {
			return nil, err
		}
		paid := i*2 + 1 // Each earlier order asked twice.
		if err := waitFor("the payment", func() bool { return payments(money) == paid }); err != nil {
			return nil, err
		}
		// Kill at a different moment of the lease each time.
		time.Sleep(time.Duration(i) * recoveryLease / workerKills)
		starts := func() (found []engine.Event) {
			view, _ := c.Client.Run(ctx, id)
			for _, e := range view.Events {
				if e.Kind == engine.TaskStarted && e.Task == "charge_card" {
					found = append(found, e)
				}
			}
			return found
		}
		victim := starts()[0].Worker
		killed := time.Now()
		c.KillWorker(victim)
		if err := waitFor("the second attempt", func() bool { return len(starts()) == 2 && payments(money) == paid+1 }); err != nil {
			return nil, err
		}
		ms = append(ms, float64(starts()[1].At-killed.UnixMilli()))
	}
	return ms, nil
}

func payments(b *bank.Bank) (n int) {
	for _, e := range b.Entries() {
		if e.What == "payment" {
			n++
		}
	}
	return n
}

func killServer(binary, dir string, open int) ([]float64, error) {
	folder, err := os.MkdirTemp(dir, "server-")
	if err != nil {
		return nil, err
	}
	c, err := cluster.Start(cluster.Options{Binary: binary, Dir: folder, Lease: recoveryLease})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	c.KillServer()
	if err := fill(c.Database(), open+serverKills); err != nil {
		return nil, err
	}
	if err := c.StartServer(); err != nil {
		return nil, err
	}
	var ms []float64
	for range serverKills {
		if err := claimOne(c); err != nil { // The connection and the server are warm.
			return nil, err
		}
		start := time.Now()
		c.KillServer()
		if err := c.StartServer(); err != nil {
			return nil, err
		}
		if err := claimOne(c); err != nil {
			return nil, err
		}
		ms = append(ms, since(start))
	}
	return ms, nil
}

func claimOne(c *cluster.Cluster) error {
	job, err := c.Claim(context.Background(), "bench", []string{"reserve_stock", "check_fraud"})
	if err == nil && job == nil {
		err = fmt.Errorf("no task was ready")
	}
	return err
}

// fill writes open runs into the file.
func fill(path string, runs int) error {
	s, err := store.Open(path, store.Options{NoSync: true})
	if err != nil {
		return err
	}
	defer s.Close()
	var failed error
	_, err = s.Update(func(tx *store.Tx) {
		failed = tx.Define(shop.Order(1))
		for i := range runs {
			if failed == nil {
				failed = tx.Start(fmt.Sprint("open", i), "order", 1, nil, time.Now().UnixMilli())
			}
		}
	})
	if err == nil {
		err = failed
	}
	return err
}

// ---- One batch in one process ----

// RunBatch is the child process. It prints a line for each task whose handler has finished,
// and "all done" at the end.
func RunBatch(mode, path string) error {
	d := shop.Order(1)
	handlers := map[string]worker.Handler{}
	for _, t := range d.Tasks {
		handlers[t.Kind] = func(_ context.Context, job store.Job) (any, error) {
			time.Sleep(batchTaskTime)
			fmt.Println("did " + job.Key) // One write call per line, so a kill cannot split it.
			return nil, nil
		}
	}
	if mode == "memory" {
		r := memrun.New(batchWorkers, handlers)
		for i := range batchOrders {
			r.Start(fmt.Sprint("o", i), d, nil)
		}
		r.Wait()
		fmt.Println("all done")
		return nil
	}
	s, err := store.Open(path, store.Options{})
	if err != nil {
		return err
	}
	defer s.Close()
	service := server.New(s, server.Options{Lease: recoveryLease})
	defer service.Close()
	if err := service.Define(d); err != nil {
		return err
	}
	for i := range batchOrders { // After a restart this finds the runs that exist.
		if err := service.Start(fmt.Sprint("o", i), d.Name, 1, nil); err != nil {
			return err
		}
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	w := worker.Worker{Name: "batch", Engine: service, Handlers: handlers, Slots: batchWorkers}
	go w.Run(ctx)
	if err := waitFor("the end of the batch", func() bool {
		status, err := service.Status()
		return err == nil && status.Counts[engine.Done] == batchOrders
	}); err != nil {
		return err
	}
	fmt.Println("all done")
	return nil
}

func killBatch(binary, dir, mode string) (Batch, error) {
	b := Batch{Mode: mode, Tasks: batchOrders * len(shop.Order(1).Tasks)}
	folder, err := os.MkdirTemp(dir, "batch-")
	if err != nil {
		return b, err
	}
	did := map[string]int{}
	if b.CalmMs, _, err = runBatch(binary, mode, filepath.Join(folder, "calm.db"), 0, map[string]int{}); err != nil {
		return b, err
	}
	path := filepath.Join(folder, "killed.db")
	if _, b.DoneAtKill, err = runBatch(binary, mode, path, b.Tasks/2, did); err != nil {
		return b, err
	}
	if b.FinishMs, _, err = runBatch(binary, mode, path, 0, did); err != nil {
		return b, err
	}
	for _, n := range did {
		b.Repeated += n - 1
	}
	if len(did) != b.Tasks {
		return b, fmt.Errorf("%d different tasks ran, want %d", len(did), b.Tasks)
	}
	return b, nil
}

// runBatch runs the child. With killAt it kills the child after that many tasks.
func runBatch(binary, mode, path string, killAt int, did map[string]int) (ms float64, tasks int, err error) {
	command := exec.Command(binary, "batch", "-mode", mode, "-db", path)
	command.Stderr = os.Stderr
	output, err := command.StdoutPipe()
	if err != nil {
		return 0, 0, err
	}
	start := time.Now()
	if err := command.Start(); err != nil {
		return 0, 0, err
	}
	finished := false
	lines := bufio.NewReader(output)
	for {
		line, err := lines.ReadString('\n')
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, 0, err
		}
		if strings.HasPrefix(line, "all done") {
			finished = true
			ms = since(start)
			continue
		}
		tasks++
		did[strings.TrimSpace(strings.TrimPrefix(line, "did "))]++
		if tasks == killAt {
			command.Process.Signal(syscall.SIGKILL)
		}
	}
	command.Wait()
	if finished == (killAt > 0) {
		return 0, 0, fmt.Errorf("finished: %t, but the kill was planned at task %d", finished, killAt)
	}
	return ms, tasks, nil
}
