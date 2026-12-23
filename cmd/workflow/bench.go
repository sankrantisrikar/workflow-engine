package main

import (
	"encoding/json"
	"flag"
	"os"

	"github.com/sankrantisrikar/workflow-engine/bench"
)

func runBench(args []string) error {
	flags := flag.NewFlagSet("bench", flag.ExitOnError)
	out := flags.String("out", "results/bench.json", "result file")
	flags.Parse(args)
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	report, err := bench.Run(binary)
	if err != nil {
		return err
	}
	text, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(*out, append(text, '\n'), 0o644)
}

// runBatch is the process that the benchmark kills.
func runBatch(args []string) error {
	flags := flag.NewFlagSet("batch", flag.ExitOnError)
	mode := flags.String("mode", "durable", "memory or durable")
	path := flags.String("db", "", "database file")
	flags.Parse(args)
	return bench.RunBatch(*mode, *path)
}
