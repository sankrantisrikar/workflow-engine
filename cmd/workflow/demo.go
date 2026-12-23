package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"

	"github.com/sankrantisrikar/workflow-engine/demo"
)

func runDemo(args []string) error {
	flags := flag.NewFlagSet("demo", flag.ExitOnError)
	address := flags.String("addr", "127.0.0.1:0", "where to serve the page (port 0: any free port)")
	open := flags.Bool("open", true, "open the page in a browser")
	flags.Parse(args)

	dir, err := os.MkdirTemp("", "workflow-demo-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	d, err := demo.New(binary, dir)
	if err != nil {
		return err
	}
	defer d.Close()

	// The port is open before the address is printed, so a browser can connect at once.
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	link := "http://" + listener.Addr().String() + "/"
	failed := make(chan error, 1)
	go func() { failed <- http.Serve(listener, d.Handler()) }()
	fmt.Printf("workflow-engine demo: %s\nOne server and three workers are running. Press Ctrl-C to stop them.\n", link)
	if *open {
		openBrowser(link)
	}
	ctx, stop := untilStopped()
	defer stop()
	select {
	case <-ctx.Done():
		return nil
	case err := <-failed:
		return err
	}
}

func openBrowser(link string) {
	name := "xdg-open"
	if runtime.GOOS == "darwin" {
		name = "open"
	}
	if err := exec.Command(name, link).Start(); err != nil {
		fmt.Println("Open the address above in a browser.")
	}
}
