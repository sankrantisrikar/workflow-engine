// Command workflow runs the server, a worker, the demo and the checks.
package main

import (
	"fmt"
	"io"
	"os"
)

const usage = `workflow <command> [flags]

  demo     start a server and three workers and open the page
  serve    run the server
  worker   run a worker for the example orders
  check    compare a stopped server's lookup tables and histories with the rules
  sim      run simulations with random faults, or with a crash at every write
  bench    measure throughput, delay and recovery

"workflow <command> -h" lists the flags.
`

func main() {
	commands := map[string]func([]string) error{
		"demo": runDemo, "serve": runServe, "worker": runWorker, "check": runCheck, "sim": runSim, "bench": runBench, "batch": runBatch,
	}
	if len(os.Args) < 2 || commands[os.Args[1]] == nil {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := commands[os.Args[1]](os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "workflow:", err)
		os.Exit(1)
	}
}

// stopWithParent ends this process when the program that started it is gone.
func stopWithParent() {
	go func() {
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}()
}
