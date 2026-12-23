package memrun

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/store"
	"github.com/sankrantisrikar/workflow-engine/worker"
)

// The baseline must do the same work, or the comparison means nothing.
func TestTheBaselineRunsTheWholeGraphInOrder(t *testing.T) {
	d, err := flow.Parse([]byte(`{"name":"w","version":1,"tasks":[{"id":"a","kind":"k"},{"id":"b","kind":"k","needs":["a"]},
		{"id":"c","kind":"k","needs":["a"]},{"id":"d","kind":"k","needs":["b","c"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	did := map[string]int{}
	r := New(4, map[string]worker.Handler{"k": func(_ context.Context, job store.Job) (any, error) {
		mu.Lock()
		defer mu.Unlock()
		did[job.Key]++
		if job.Run == "bad" || (job.Task == "b" && job.Attempt == 1) {
			return nil, errors.New("no")
		}
		if want := map[string]int{"a": 0, "b": 1, "c": 1, "d": 2}[job.Task]; len(job.Results) != want {
			t.Errorf("%s got %d results, want %d", job.Key, len(job.Results), want)
		}
		return job.Task, nil
	}})
	const runs = 100
	for i := range runs {
		r.Start(fmt.Sprint("r", i), d, nil)
	}
	r.Start("bad", d, nil)
	r.Wait()
	for i := range runs {
		for task, want := range map[string]int{"a": 1, "b": 2, "c": 1, "d": 1} {
			if got := did[fmt.Sprintf("r%d/%s", i, task)]; got != want {
				t.Errorf("r%d/%s ran %d times, want %d", i, task, got, want)
			}
		}
	}
	if r.Failed != 1 || did["bad/a"] != 5 || did["bad/b"] != 0 {
		t.Errorf("the bad run: %d failed, %d attempts", r.Failed, did["bad/a"])
	}
}
