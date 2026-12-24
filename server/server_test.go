package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sankrantisrikar/workflow-engine/audit"
	"github.com/sankrantisrikar/workflow-engine/client"
	"github.com/sankrantisrikar/workflow-engine/engine"
	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/server"
	"github.com/sankrantisrikar/workflow-engine/store"
	"github.com/sankrantisrikar/workflow-engine/worker"
)

const diamond = `{"name":"w","version":1,"tasks":[{"id":"a","kind":"k"},{"id":"b","kind":"k","needs":["a"]},
	{"id":"c","kind":"k","needs":["a"]},{"id":"d","kind":"k","needs":["b","c"]}]}`

// serve starts a real HTTP server on a new database.
func serve(t *testing.T, o server.Options) (*client.Client, *store.Store, string) {
	t.Helper()
	s, err := store.Open(filepath.Join(t.TempDir(), "w.db"), store.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	service := server.New(s, o)
	web := httptest.NewServer(service.Handler())
	t.Cleanup(func() { web.CloseClientConnections(); service.Close(); web.Close(); s.Close() })
	c := client.New(web.URL)
	d, err := flow.Parse([]byte(diamond))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Define(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	return c, s, web.URL
}

func start(t *testing.T, c *client.Client, id string) {
	t.Helper()
	if err := c.Start(t.Context(), server.StartRequest{ID: id, Workflow: "w"}); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if done() {
			return
		}
	}
	t.Fatalf("waited 20 s for: %s", what)
}

func TestManyWorkersFinishManyRuns(t *testing.T) {
	c, s, _ := serve(t, server.Options{})
	const runs = 50
	var mu sync.Mutex
	did := map[string]int{}
	ctx, stop := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	for i := range 4 {
		w := worker.Worker{Name: fmt.Sprint("w", i), Engine: c, Slots: 4, Handlers: map[string]worker.Handler{
			"k": func(_ context.Context, job store.Job) (any, error) {
				mu.Lock()
				defer mu.Unlock()
				did[job.Key]++
				return job.Attempt, nil
			}}}
		workers.Go(func() { w.Run(ctx) })
	}
	for i := range runs {
		start(t, c, fmt.Sprint("r", i))
	}
	waitFor(t, "all runs", func() bool {
		st, err := c.Status(t.Context())
		return err == nil && st.Counts[engine.Done] == runs
	})
	stop()
	workers.Wait()
	if len(did) != 4*runs {
		t.Errorf("%d different tasks ran, want %d", len(did), 4*runs)
	}
	for key, n := range did {
		if n != 1 {
			t.Errorf("%s ran %d times without any fault", key, n)
		}
	}
	for i := range runs {
		view, err := c.Run(t.Context(), fmt.Sprint("r", i))
		if err != nil {
			t.Fatal(err)
		}
		if err := audit.History(view.Definition, view.Events); err != nil {
			t.Error(err)
		}
	}
	if _, err := s.Update(func(tx *store.Tx) {
		if err := tx.CheckIndex(); err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
}

func TestNobodyIsAnsweredBeforeTheCommit(t *testing.T) {
	var committed atomic.Bool
	s, err := store.Open(filepath.Join(t.TempDir(), "w.db"), store.Options{NoSync: true, Boundary: func(place string) {
		switch place {
		case "before commit":
			time.Sleep(50 * time.Millisecond) // A slow disk.
		case "after commit":
			committed.Store(true)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	service := server.New(s, server.Options{})
	defer service.Close()
	d, err := flow.Parse([]byte(diamond))
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Define(d); err != nil {
		t.Fatal(err)
	}
	if !committed.Load() {
		t.Fatal("the caller got an answer for something that is not stored")
	}
}

// Without the wake-up a waiting worker would only be served at the next tick.
func TestAWaitingWorkerIsWokenAtOnce(t *testing.T) {
	c, _, _ := serve(t, server.Options{Tick: time.Hour})
	got := make(chan *store.Job, 1)
	go func() {
		job, _ := c.Claim(context.Background(), "w", []string{"k"})
		got <- job
	}()
	time.Sleep(50 * time.Millisecond) // Let it queue up first.
	start(t, c, "r")
	select {
	case job := <-got:
		if job == nil || job.Task != "a" {
			t.Fatalf("got %+v", job)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the worker still waits")
	}
}

func TestAnExpiredLeaseGoesToAnotherWorker(t *testing.T) {
	c, _, _ := serve(t, server.Options{Lease: 100 * time.Millisecond, Tick: 10 * time.Millisecond})
	start(t, c, "r")
	silent, err := c.Claim(t.Context(), "silent", []string{"k"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.Claim(t.Context(), "second", []string{"k"})
	if err != nil || second == nil || second.Attempt != 2 || second.Key != silent.Key || second.Token <= silent.Token {
		t.Fatalf("the second worker got %+v, %v", second, err)
	}
	if err := c.Complete(t.Context(), "silent", silent.Lease(), nil); !errors.Is(err, engine.ErrLeaseLost) {
		t.Fatalf("the silent worker's result: %v", err)
	}
	if err := c.Complete(t.Context(), "second", second.Lease(), nil); err != nil {
		t.Fatal(err)
	}
	st, err := c.Status(t.Context())
	if err != nil || len(st.Refusals) != 1 || st.Refusals[0].Worker != "silent" || st.Refusals[0].Lease != silent.Lease() {
		t.Fatalf("refusals: %+v, %v", st.Refusals, err)
	}
}

func TestTheAPIExplainsMistakes(t *testing.T) {
	_, _, base := serve(t, server.Options{})
	for _, c := range []struct {
		path, body, want string
		status           int
	}{
		{"/v1/definitions", `{"name":"w","version":3,"tasks":[{"id":"a","needs":["a"]}]}`, "cycle", 400},
		{"/v1/definitions", `{"name":"w","version":1,"tasks":[{"id":"a"}]}`, "different content", 409},
		{"/v1/runs", `{"id":"a/b","workflow":"w"}`, "run name", 400},
		{"/v1/runs", `{"id":"r","workflow":"unknown"}`, "not found", 404},
		{"/v1/runs", `{`, "not valid", 400},
		{"/v1/runs/nothing/cancel", `{}`, "not found", 404},
		{"/v1/complete", `{"lease":{"run":"nothing"}}`, "not found", 404},
	} {
		answer, err := http.Post(base+c.path, "application/json", strings.NewReader(c.body))
		if err != nil {
			t.Fatal(err)
		}
		text, _ := io.ReadAll(answer.Body)
		answer.Body.Close()
		if answer.StatusCode != c.status || !strings.Contains(string(text), c.want) {
			t.Errorf("%s %s: %d %s", c.path, c.body, answer.StatusCode, text)
		}
	}
}

func TestOtherWebsitesCannotUseTheAPI(t *testing.T) {
	_, _, base := serve(t, server.Options{})
	request, _ := http.NewRequest("POST", base+"/v1/runs", strings.NewReader(`{"id":"r","workflow":"w"}`))
	request.Header.Set("Origin", "http://evil.example")
	request.Header.Set("Sec-Fetch-Site", "cross-site")
	answer, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	answer.Body.Close()
	if answer.StatusCode != http.StatusForbidden {
		t.Fatalf("got %s", answer.Status)
	}
}
