package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/sankrantisrikar/workflow-engine/internal/meta"
	"github.com/sankrantisrikar/workflow-engine/sim"
)

func runSim(args []string) error {
	flags := flag.NewFlagSet("sim", flag.ExitOnError)
	seeds := flags.Int("seeds", 10_000, "random runs, with seeds from 0")
	scenarios := flags.Int("scenarios", 20, "fixed runs that crash once at every write boundary")
	parallel := flags.Int("workers", 3, "runs at the same time")
	stop := flags.Bool("stop", false, "stop after the first failure")
	out := flags.String("out", "", "also write the result to this file")
	seed := flags.Int64("seed", -1, "run only this seed")
	flags.Parse(args)

	dir, err := os.MkdirTemp("", "workflow-sim-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if *seed >= 0 {
		r := sim.Random(uint64(*seed), dir)
		text, _ := json.MarshalIndent(map[string]any{"result": r, "stats": r.Stats}, "", "  ")
		fmt.Println(string(text))
		return nil
	}

	start, about := time.Now(), meta.Collect()
	random := sim.Many(*seeds, *parallel, *stop, func(i int) sim.Result { return sim.Random(uint64(i), dir) })
	var boundary sim.Summary
	if !*stop || len(random.Failures) == 0 {
		cases, failed := sim.Boundaries(*scenarios, dir)
		if failed != nil {
			boundary.Failures = []sim.Result{*failed}
		} else {
			boundary = sim.Many(len(cases), *parallel, *stop, func(i int) sim.Result {
				return sim.Boundary(cases[i].Seed, cases[i].CrashAt, dir)
			})
		}
	}
	text, err := json.MarshalIndent(map[string]any{"meta": about, "seconds": time.Since(start).Seconds(),
		"scenarios": *scenarios, "random": random, "boundary": boundary}, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(text))
	if *out != "" {
		if err := os.WriteFile(*out, append(text, '\n'), 0o644); err != nil {
			return err
		}
	}
	if n := len(random.Failures) + len(boundary.Failures); n > 0 {
		return fmt.Errorf("%d runs broke a rule", n)
	}
	return nil
}
