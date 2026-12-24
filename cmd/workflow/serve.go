package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sankrantisrikar/workflow-engine/audit"
	"github.com/sankrantisrikar/workflow-engine/bank"
	"github.com/sankrantisrikar/workflow-engine/client"
	"github.com/sankrantisrikar/workflow-engine/server"
	"github.com/sankrantisrikar/workflow-engine/shop"
	"github.com/sankrantisrikar/workflow-engine/store"
	"github.com/sankrantisrikar/workflow-engine/worker"
)

func untilStopped() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
}

func runServe(args []string) error {
	flags := flag.NewFlagSet("serve", flag.ExitOnError)
	path := flags.String("db", "workflow.db", "database file")
	address := flags.String("addr", "127.0.0.1:7070", "address. The API has no login: keep it on this machine")
	lease := flags.Duration("lease", 10*time.Second, "how long a worker may stay silent")
	noSync := flags.Bool("no-sync", false, "do not wait for the disk. A power cut can lose confirmed work")
	child := flags.Bool("with-parent", false, "stop when standard input closes")
	flags.Parse(args)
	if *child {
		stopWithParent()
	}
	s, err := store.Open(*path, store.Options{NoSync: *noSync})
	if err != nil {
		return err
	}
	defer s.Close()
	service := server.New(s, server.Options{Lease: *lease})
	defer service.Close()
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	// The port is open before the address is printed, so a client can connect at once.
	fmt.Printf("listening on http://%s\n", listener.Addr())
	web := &http.Server{Handler: service.Handler(), ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := untilStopped()
	defer stop()
	failed := make(chan error, 1)
	go func() { failed <- web.Serve(listener) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
		return web.Close()
	}
}

func runWorker(args []string) error {
	flags := flag.NewFlagSet("worker", flag.ExitOnError)
	name := flags.String("name", "worker-1", "name in the history")
	engine := flags.String("server", "http://127.0.0.1:7070", "address of the server")
	money := flags.String("bank", "", "address of the pretend bank")
	slots := flags.Int("slots", 1, "tasks at the same time")
	child := flags.Bool("with-parent", false, "stop when standard input closes")
	flags.Parse(args)
	if *child {
		stopWithParent()
	}
	ctx, stop := untilStopped()
	defer stop()
	fmt.Printf("%s is working\n", *name)
	w := worker.Worker{Name: *name, Engine: client.New(*engine), Slots: *slots,
		Handlers: shop.Handlers(*name, bank.Client{Base: *money})}
	w.Run(ctx)
	return nil
}

func runCheck(args []string) error {
	flags := flag.NewFlagSet("check", flag.ExitOnError)
	path := flags.String("db", "workflow.db", "database file")
	flags.Parse(args)
	if _, err := os.Stat(*path); err != nil { // Open would create an empty file.
		return err
	}
	s, err := store.Open(*path, store.Options{})
	if err != nil {
		return err
	}
	defer s.Close()
	runs, err := audit.Database(s)
	if err != nil {
		return err
	}
	fmt.Printf("%d runs: every history keeps the rules, and the lookup tables match\n", runs)
	return nil
}
