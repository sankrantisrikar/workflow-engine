package flow

import (
	"strings"
	"testing"
)

func TestParseRefusesBadGraphs(t *testing.T) {
	for name, c := range map[string]struct{ text, want string }{
		"not JSON":        {`{`, "not valid JSON"},
		"no name":         {`{"version":1,"tasks":[{"id":"a"}]}`, "workflow name"},
		"no version":      {`{"name":"w","tasks":[{"id":"a"}]}`, "version"},
		"no task":         {`{"name":"w","version":1}`, "at least one task"},
		"slash in name":   {`{"name":"w","version":1,"tasks":[{"id":"a/b"}]}`, "task name"},
		"same name twice": {`{"name":"w","version":1,"tasks":[{"id":"a"},{"id":"a"}]}`, "two tasks"},
		"unknown need":    {`{"name":"w","version":1,"tasks":[{"id":"a","needs":["b"]}]}`, "does not exist"},
		"need twice":      {`{"name":"w","version":1,"tasks":[{"id":"a"},{"id":"b","needs":["a","a"]}]}`, "twice"},
		"needs itself":    {`{"name":"w","version":1,"tasks":[{"id":"a","needs":["a"]}]}`, "cycle"},
		"cycle":           {`{"name":"w","version":1,"tasks":[{"id":"x"},{"id":"a","needs":["b","x"]},{"id":"b","needs":["a"]}]}`, "cycle"},
		"negative limit":  {`{"name":"w","version":1,"tasks":[{"id":"a","max_attempts":-1}]}`, "positive"},
	} {
		if _, err := Parse([]byte(c.text)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want an error with %q", name, err, c.want)
		}
	}
}

func TestParseFillsDefaults(t *testing.T) {
	d, err := Parse([]byte(`{"name":"w","version":1,"tasks":[{"id":"a"},{"id":"b","needs":["a"],"kind":"k"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if a := d.Tasks[0]; a.Kind != "a" || a.MaxAttempts != 5 || a.TimeoutMs != 60_000 {
		t.Errorf("defaults: %+v", a)
	}
	if d.Tasks[1].Kind != "k" {
		t.Error("the given kind was replaced")
	}
}

func TestDelayDoublesUpToTheLimitAndSpreads(t *testing.T) {
	task := Task{ID: "a", BackoffMs: 100, MaxDelayMs: 1000}
	for attempt, full := range map[int]int64{1: 100, 2: 200, 3: 400, 4: 800, 5: 1000, 90: 1000} {
		seen := map[int64]bool{}
		for _, run := range strings.Split("abcdefghijklmnopqrst", "") {
			d := task.Delay(attempt, run)
			if d < full/2 || d > full {
				t.Errorf("attempt %d: %d is not between %d and %d", attempt, d, full/2, full)
			}
			if d != task.Delay(attempt, run) {
				t.Error("the same attempt gets two different delays")
			}
			seen[d] = true
		}
		if len(seen) < 5 {
			t.Errorf("attempt %d: only %d different delays for 20 runs", attempt, len(seen))
		}
	}
}
