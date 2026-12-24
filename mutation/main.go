// Command mutation puts one deliberate bug at a time into the code and asks two questions:
// does the simulator find it, and do the unit tests find it? It never changes the working
// tree: the patched file goes to a temporary folder and the compiler reads it from there.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/sankrantisrikar/workflow-engine/internal/meta"
	"github.com/sankrantisrikar/workflow-engine/sim"
)

type outcome struct {
	Name      string  `json:"name"`
	File      string  `json:"file"`
	Simulator bool    `json:"caught_by_simulator"`
	Seed      uint64  `json:"seed,omitempty"` // The first seed that fails.
	CrashAt   int     `json:"crash_at,omitempty"`
	Rule      string  `json:"rule,omitempty"`
	Runs      int     `json:"runs"`
	Unit      bool    `json:"caught_by_unit_tests"`
	Seconds   float64 `json:"seconds"`
}

type report struct {
	Meta     meta.Info `json:"meta"`
	MaxSeeds int       `json:"max_seeds"`
	Control  outcome   `json:"control"`
	Mutants  []outcome `json:"mutants"`
}

func main() {
	seeds := flag.Int("seeds", 3000, "most seeds to try per bug")
	out := flag.String("out", "results/mutation.json", "result file")
	only := flag.String("only", "", "run only the bugs whose name contains this")
	flag.Parse()
	if err := run(*seeds, *out, *only); err != nil {
		fmt.Fprintln(os.Stderr, "mutation:", err)
		os.Exit(1)
	}
}

func run(seeds int, out, only string) error {
	r := report{Meta: meta.Collect(), MaxSeeds: seeds}
	var err error
	if r.Control, err = try(mutant{Name: "control: unchanged code"}, seeds); err != nil {
		return err
	}
	show(r.Control)
	if r.Control.Simulator || r.Control.Unit {
		return fmt.Errorf("the unchanged code fails, so the check would prove nothing")
	}
	survivors := 0
	for _, m := range mutants {
		if !strings.Contains(m.Name, only) {
			continue
		}
		o, err := try(m, seeds)
		if err != nil {
			return fmt.Errorf("%s: %w", m.Name, err)
		}
		show(o)
		if !o.Simulator && !o.Unit {
			survivors++
		}
		r.Mutants = append(r.Mutants, o)
	}
	fmt.Printf("%d bugs, %d survived both checks\n", len(r.Mutants), survivors)
	if only != "" {
		return nil
	}
	text, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, append(text, '\n'), 0o644); err != nil {
		return err
	}
	if survivors > 0 {
		return fmt.Errorf("%d bugs were not found", survivors)
	}
	return nil
}

func show(o outcome) {
	found := "not found"
	if o.Simulator {
		found = fmt.Sprintf("seed %d, %s", o.Seed, o.Rule)
	}
	fmt.Printf("%-50s simulator: %-34s unit tests: %-5t %5.1fs\n", o.Name, found, o.Unit, o.Seconds)
}

func try(m mutant, seeds int) (outcome, error) {
	start := time.Now()
	o := outcome{Name: m.Name, File: m.File}
	dir, err := os.MkdirTemp("", "workflow-mutation-")
	if err != nil {
		return o, err
	}
	defer os.RemoveAll(dir)
	overlay, err := writeOverlay(dir, m)
	if err != nil {
		return o, err
	}
	binary := filepath.Join(dir, "workflow")
	if text, err := exec.Command("go", "build", "-overlay", overlay, "-o", binary, "./cmd/workflow").CombinedOutput(); err != nil {
		return o, fmt.Errorf("does not compile: %s", text)
	}
	if err := simulate(binary, seeds, &o); err != nil {
		return o, err
	}
	// The list leaves out ./sim, whose test would repeat the search above, and ./cluster,
	// whose timing is real.
	test := exec.Command("go", "test", "-count=1", "-timeout=60s", "-overlay", overlay,
		"./flow", "./engine", "./store", "./server", "./worker")
	o.Unit = test.Run() != nil
	o.Seconds = time.Since(start).Seconds()
	return o, nil
}

func simulate(binary string, seeds int, o *outcome) error {
	text, err := exec.Command(binary, "sim", "-seeds", fmt.Sprint(seeds), "-scenarios", "5", "-stop").Output()
	var result struct{ Random, Boundary sim.Summary }
	if jsonErr := json.Unmarshal(text, &result); jsonErr != nil {
		return fmt.Errorf("the simulator gave no result: %v, %v", err, jsonErr)
	}
	o.Runs = result.Random.Runs + result.Boundary.Runs
	failures := append(result.Random.Failures, result.Boundary.Failures...)
	if len(failures) > 0 {
		o.Simulator, o.Seed, o.CrashAt, o.Rule = true, failures[0].Seed, failures[0].CrashAt, failures[0].Rule
	} else if err != nil {
		return fmt.Errorf("the simulator failed without a broken rule: %w", err)
	}
	return nil
}

func writeOverlay(dir string, m mutant) (string, error) {
	replace := map[string]string{}
	if m.File != "" {
		source, err := os.ReadFile(m.File)
		if err != nil {
			return "", err
		}
		if n := strings.Count(string(source), m.Old); n != 1 {
			return "", fmt.Errorf("the text to replace occurs %d times in %s, want 1", n, m.File)
		}
		patched := filepath.Join(dir, filepath.Base(m.File))
		if err := os.WriteFile(patched, []byte(strings.Replace(string(source), m.Old, m.New, 1)), 0o644); err != nil {
			return "", err
		}
		full, err := filepath.Abs(m.File)
		if err != nil {
			return "", err
		}
		replace[full] = patched
	}
	text, err := json.Marshal(map[string]any{"Replace": replace})
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "overlay.json")
	return path, os.WriteFile(path, text, 0o644)
}
