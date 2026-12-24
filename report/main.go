// Command report copies numbers from results/*.json into the documents. With -check it only
// compares, so that CI notices a table that does not match its result file.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/sankrantisrikar/workflow-engine/bench"
	"github.com/sankrantisrikar/workflow-engine/sim"
)

type machine struct {
	Date   string
	Commit string
	Dirty  bool `json:"uncommitted_changes"`
	CPU    string
	Cores  int
	OS     string
	Go     string
	Load   string `json:"load_average"`
}

func (m machine) String() string {
	commit := "commit `" + m.Commit + "`"
	if m.Dirty {
		commit += " with uncommitted changes"
	}
	return fmt.Sprintf("%s, %d cores, %s, %s, %s, %s. Load average at the start: %s.",
		m.CPU, m.Cores, m.OS, m.Go, m.Date[:10], commit, m.Load)
}

type summary struct {
	Runs     int
	Failures []any
	Total    sim.Stats
}

type simulation struct {
	Meta      machine
	Seconds   float64
	Scenarios int
	Random    summary
	Boundary  summary
}

type mutation struct {
	Meta     machine
	MaxSeeds int `json:"max_seeds"`
	Control  struct{ Runs int }
	Mutants  []struct {
		Name      string
		File      string
		Simulator bool `json:"caught_by_simulator"`
		CrashAt   int  `json:"crash_at"`
		Rule      string
		Unit      bool `json:"caught_by_unit_tests"`
	}
}

type benchmark struct {
	Meta       machine
	LoadAfter  string    `json:"load_average_after"`
	SyncMs     []float64 `json:"disk_sync_ms"`
	Setups     []struct{ Name string }
	Throughput []bench.Throughput
	Delay      []bench.Delay
	Recovery   bench.Recovery
}

func main() {
	check := flag.Bool("check", false, "compare only, change nothing")
	flag.Parse()
	if err := run(*check); err != nil {
		fmt.Fprintln(os.Stderr, "report:", err)
		os.Exit(1)
	}
}

func run(check bool) error {
	var s simulation
	var m mutation
	var b benchmark
	for name, target := range map[string]any{"sim": &s, "mutation": &m, "bench": &b} {
		text, err := os.ReadFile("results/" + name + ".json")
		if err != nil {
			return err
		}
		if err := json.Unmarshal(text, target); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	blocks := map[string]string{
		"sim": simTable(s), "sim-short": simShort(s), "effects": effects(s), "mutation": mutationTable(m), "mutation-summary": mutationSummary(m),
		"throughput": throughput(b), "delay": delay(b), "costs": costs(b), "recovery": recovery(b), "batch": batch(b), "machine": machineLine(b),
	}
	for _, path := range []string{"README.md", "docs/benchmarks.md"} {
		if err := fill(path, blocks, check); err != nil {
			return err
		}
	}
	return compareReplay()
}

var marker = regexp.MustCompile(`(?s)<!-- begin:([a-z-]+) -->\n.*?<!-- end -->`)

func fill(path string, blocks map[string]string, check bool) error {
	old, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var missing error
	fresh := marker.ReplaceAllStringFunc(string(old), func(found string) string {
		name := marker.FindStringSubmatch(found)[1]
		text, ok := blocks[name]
		if !ok {
			missing = fmt.Errorf("%s: no block named %s", path, name)
		}
		return "<!-- begin:" + name + " -->\n" + text + "\n<!-- end -->"
	})
	if missing != nil || fresh == string(old) {
		return missing
	}
	if check {
		return fmt.Errorf("%s does not match results/. Run: go run ./report", path)
	}
	return os.WriteFile(path, []byte(fresh), 0o644)
}

// compareReplay makes sure that the published replay is the current page with current numbers.
func compareReplay() error {
	for _, pattern := range []string{"web/*.js", "web/*.css", "results/*.json"} {
		sources, err := filepath.Glob(pattern)
		if err != nil {
			return err
		}
		for _, source := range sources {
			copied := filepath.Join("docs/demo", strings.TrimPrefix(source, "web/"))
			want, err := os.ReadFile(source)
			if err != nil {
				return err
			}
			if got, err := os.ReadFile(copied); err != nil || string(got) != string(want) {
				return fmt.Errorf("%s differs from %s. Run: make record", copied, source)
			}
		}
	}
	return nil
}

func simTable(s simulation) string {
	t, b := s.Random.Total, s.Boundary.Total
	row := func(name string, of func(sim.Stats) int) []string { return []string{name, count(of(t)), count(of(b))} }
	rows := [][]string{
		{"Runs", count(s.Random.Runs), count(s.Boundary.Runs)},
		{"**Broken rules**", "**" + count(len(s.Random.Failures)) + "**", "**" + count(len(s.Boundary.Failures)) + "**"},
		row("Commands to the server", func(t sim.Stats) int { return t.Commands }),
		row("Server crashes", func(t sim.Stats) int { return sum(t.ServerCrashes) }),
		row("of these, in the middle of a transaction", func(t sim.Stats) int { return sum(t.ServerCrashes) - t.ServerCrashes["after commit"] }),
		row("of these, after the commit but before the answer", func(t sim.Stats) int { return t.ServerCrashes["after commit"] }),
		row("Worker crashes", func(t sim.Stats) int { return t.WorkerCrashes }),
		row("Worker pauses", func(t sim.Stats) int { return t.Pauses }),
		row("Lost answers", func(t sim.Stats) int { return t.LostAnswers }),
		row("Results delivered twice", func(t sim.Stats) int { return t.Repeated }),
		row("Results refused because the lease was lost", func(t sim.Stats) int { return t.Refused }),
		row("Attempts ended by a lost lease", func(t sim.Stats) int { return t.Reasons["lease_expired"] }),
		row("Attempts ended by a timeout", func(t sim.Stats) int { return t.Reasons["timeout"] }),
		row("Attempts ended by an error", func(t sim.Stats) int { return t.Reasons["error"] }),
		row("Runs completed", func(t sim.Stats) int { return t.Runs["done"] }),
		row("Runs failed", func(t sim.Stats) int { return t.Runs["failed"] }),
		row("Runs cancelled", func(t sim.Stats) int { return t.Runs["cancelled"] }),
	}
	return table([]string{"Measure", "Random faults", "One crash at each write"}, rows) +
		fmt.Sprintf("\n\nAll simulated. The second column uses %d scenarios and one run for each place where the server can die. It took %.0f s with 3 workers. %s",
			s.Scenarios, s.Seconds, s.Meta)
}

func simShort(s simulation) string {
	row := func(name string, x summary) []string {
		return []string{name, count(x.Runs), count(sum(x.Total.ServerCrashes)), count(x.Total.WorkerCrashes + x.Total.Pauses), count(len(x.Failures))}
	}
	return table([]string{"Simulated", "Runs", "Server crashes", "Worker crashes and pauses", "Broken rules"}, [][]string{
		row("Random faults", s.Random), row("The server dies once, at each possible write or commit", s.Boundary)})
}

func sum(counts map[string]int) (n int) {
	for _, c := range counts {
		n += c
	}
	return n
}

// effects shows both halves of the guarantee.
func effects(s simulation) string {
	t := s.Random.Total
	percent := func(n, of int) string { return fmt.Sprintf("%s (%.1f%%)", count(n), 100*float64(n)/float64(of)) }
	return table([]string{"Outside effect", "Tasks that made it", "Asked for more than once", "Happened more than once"}, [][]string{
		{"Payment, honours the key", count(t.Payments), percent(t.PaidTwice, t.Payments), percent(t.DoublePayments, t.Payments)},
		{"Letter, no key", count(t.Letters), percent(t.DoubleLetters, t.Letters), percent(t.DoubleLetters, t.Letters)},
	})
}

func mutationTable(m mutation) string {
	var rows [][]string
	for _, x := range m.Mutants {
		rule, unit := "not found", "not found"
		if x.Simulator {
			rule = x.Rule
		}
		if x.Unit {
			unit = "found"
		}
		rows = append(rows, []string{x.Name, "`" + x.File + "`", rule, unit})
	}
	return table([]string{"Bug put in on purpose", "File", "Rule that broke in the simulator", "Unit tests"}, rows) +
		fmt.Sprintf("\n\nControl: the unchanged code passed %s simulated runs and all unit tests. Up to %s random seeds per bug, then the crash at every write of 5 scenarios. %s",
			count(m.Control.Runs), count(m.MaxSeeds), m.Meta)
}

func mutationSummary(m mutation) string {
	bySim, byUnit, survived := 0, 0, 0
	for _, x := range m.Mutants {
		if x.Simulator {
			bySim++
		}
		if x.Unit {
			byUnit++
		}
		if !x.Simulator && !x.Unit {
			survived++
		}
	}
	return table([]string{"Deliberate bugs", "Found by the simulator", "Found by the unit tests", "Found by neither"},
		[][]string{{count(len(m.Mutants)), count(bySim), count(byUnit), count(survived)}})
}

// spread is the median with the lowest and highest value.
func spread(values []float64, format func(float64) string) string {
	v := slices.Sorted(slices.Values(values))
	return fmt.Sprintf("%s (%s to %s)", format(v[len(v)/2]), format(v[0]), format(v[len(v)-1]))
}

func whole(v float64) string { return count(int(v + 0.5)) }

func millis(v float64) string {
	if v < 0.1 {
		return fmt.Sprintf("%.4f", v)
	}
	return fmt.Sprintf("%.2f", v)
}

func (b benchmark) speeds(setup string, workers int) (values []float64) {
	for _, t := range b.Throughput {
		if t.Setup == setup && t.Workers == workers {
			values = append(values, t.PerSecond)
		}
	}
	return values
}

func (b benchmark) delays(setup string, pick func(bench.Delay) float64) (values []float64) {
	for _, d := range b.Delay {
		if d.Setup == setup {
			values = append(values, pick(d))
		}
	}
	return values
}

func p50(d bench.Delay) float64 { return d.P50 }
func p99(d bench.Delay) float64 { return d.P99 }

func throughput(b benchmark) string {
	var rows [][]string
	for _, s := range b.Setups {
		rows = append(rows, []string{s.Name, spread(b.speeds(s.Name, 1), whole), spread(b.speeds(s.Name, 8), whole), spread(b.speeds(s.Name, 64), whole)})
	}
	return table([]string{"Tasks per second", "1 worker", "8 workers", "64 workers"}, rows)
}

func delay(b benchmark) string {
	var rows [][]string
	for _, s := range b.Setups {
		rows = append(rows, []string{s.Name, spread(b.delays(s.Name, p50), millis), spread(b.delays(s.Name, p99), millis)})
	}
	return table([]string{"Delay until the next task starts", "p50 ms", "p99 ms"}, rows)
}

// costs is the short table for the README.
func costs(b benchmark) string {
	var rows [][]string
	for _, s := range b.Setups {
		rows = append(rows, []string{s.Name, spread(b.speeds(s.Name, 8), whole), spread(b.speeds(s.Name, 64), whole), spread(b.delays(s.Name, p50), millis)})
	}
	return table([]string{"Setup", "Tasks/s, 8 workers", "Tasks/s, 64 workers", "Delay to the next task, p50 ms"}, rows)
}

func recovery(b benchmark) string {
	rows := [][]string{{"Busy worker killed, until the next attempt starts", count(len(b.Recovery.WorkerMs)), spread(b.Recovery.WorkerMs, whole)}}
	for _, s := range b.Recovery.Server {
		rows = append(rows, []string{fmt.Sprintf("Server killed and restarted, %s open runs, until a task is given out", count(s.OpenRuns)), count(len(s.Ms)), spread(s.Ms, whole)})
	}
	return table([]string{"SIGKILL to a real process", "Kills", "ms"}, rows) +
		fmt.Sprintf("\n\nLease: %s ms.", count(int(b.Recovery.LeaseMs)))
}

func batch(b benchmark) string {
	var rows [][]string
	for _, mode := range []struct{ key, name string }{{"memory", "Plain runner in memory"}, {"durable", "Engine, disk sync, no HTTP"}} {
		var calm, finish, again []float64
		tasks := 0
		for _, x := range b.Recovery.Batch {
			if x.Mode == mode.key {
				tasks = x.Tasks
				calm, finish, again = append(calm, x.CalmMs), append(finish, x.FinishMs), append(again, float64(x.Repeated))
			}
		}
		rows = append(rows, []string{mode.name, spread(calm, whole), spread(finish, whole), spread(again, whole) + " of " + count(tasks)})
	}
	return table([]string{"200 orders, killed after half of the tasks", "Without a kill, ms", "From restart to the end, ms", "Tasks done again"}, rows)
}

func machineLine(b benchmark) string {
	s := b.SyncMs
	return fmt.Sprintf("Median of 5 repeats (lowest to highest). One write and sync on this disk alone: median %.1f ms, p99 %.1f ms. %s After: %s.",
		s[len(s)/2], s[len(s)*99/100], b.Meta, b.LoadAfter)
}

func table(head []string, rows [][]string) string {
	lines := []string{"| " + strings.Join(head, " | ") + " |", strings.Repeat("|---", len(head)) + "|"}
	for _, r := range rows {
		lines = append(lines, "| "+strings.Join(r, " | ")+" |")
	}
	return strings.Join(lines, "\n")
}

func count(n int) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
