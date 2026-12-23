// Package shop is the example: a small order workflow with pretend payments and letters.
package shop

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/sankrantisrikar/workflow-engine/bank"
	"github.com/sankrantisrikar/workflow-engine/flow"
	"github.com/sankrantisrikar/workflow-engine/store"
	"github.com/sankrantisrikar/workflow-engine/worker"
)

//go:embed order-v1.json
var orderV1 []byte

//go:embed order-v2.json
var orderV2 []byte

// Order returns version 1 or 2 of the order workflow. Version 2 has one more task.
func Order(version int) flow.Definition {
	text := orderV1
	if version == 2 {
		text = orderV2
	}
	d, err := flow.Parse(text)
	if err != nil {
		panic(err) // The files are part of the program.
	}
	return d
}

// Input of an order. The last fields exist to make faults happen at a known moment.
type Input struct {
	Cents  int    `json:"cents"`
	StepMs int64  `json:"step_ms"`           // How long each task pretends to work.
	Hold   string `json:"hold,omitempty"`    // This task waits after its effect, on the first attempt only.
	HoldMs int64  `json:"hold_ms,omitempty"` // For this long. It ignores the cancel signal.
	Poison string `json:"poison,omitempty"`  // This task kills the worker that runs it, each time.
}

// Handlers returns the code for every task of both versions.
func Handlers(name string, b bank.Client) map[string]worker.Handler {
	handlers := map[string]worker.Handler{}
	for _, t := range Order(2).Tasks {
		handlers[t.Kind] = func(ctx context.Context, job store.Job) (any, error) { return do(ctx, name, b, job) }
	}
	return handlers
}

func do(ctx context.Context, name string, b bank.Client, job store.Job) (any, error) {
	var in Input
	if err := json.Unmarshal(job.Input, &in); err != nil {
		return nil, worker.Permanent(fmt.Errorf("the order is not valid: %w", err))
	}
	if in.Poison == job.Task {
		syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {} // The signal can take a moment. Do nothing until it arrives.
	}
	select {
	case <-time.After(time.Duration(in.StepMs) * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	result := map[string]string{"by": name}
	request := bank.Request{Key: job.Key, Cents: in.Cents, Worker: name, Attempt: job.Attempt}
	var entry bank.Entry
	var err error
	switch job.Kind {
	case "charge_card":
		entry, err = b.Pay(ctx, request)
	case "send_letter":
		entry, err = b.Letter(ctx, request)
	}
	if err != nil {
		return nil, err
	}
	if entry.Receipt != "" {
		result["receipt"] = entry.Receipt
	}
	if in.Hold == job.Task && job.Attempt == 1 {
		time.Sleep(time.Duration(in.HoldMs) * time.Millisecond)
	}
	return result, nil
}
