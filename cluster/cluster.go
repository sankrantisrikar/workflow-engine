// Package cluster starts the server and the workers as real processes, and kills, freezes
// and restarts them. The demo, the tests and the benchmark use it.
package cluster

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sankrantisrikar/workflow-engine/client"
)

// Options of a Cluster.
type Options struct {
	Binary string // The workflow program.
	Dir    string // For the database.
	Bank   string // Address of the pretend bank.
	Lease  time.Duration
	NoSync bool
}

// Cluster is one server and any number of workers.
type Cluster struct {
	*client.Client
	Address string
	options Options

	mu     sync.Mutex
	server *process
	worker map[string]*process
}

// process is one child process. Its standard input is a pipe that this program holds open.
// If this program dies, the pipe closes and the child stops, so nothing is left behind.
type process struct {
	command *exec.Cmd
	stdin   io.Closer
	frozen  bool
}

// Start starts the server. Workers are added later.
func Start(o Options) (*Cluster, error) {
	c := &Cluster{options: o, Address: "127.0.0.1:0", worker: map[string]*process{}}
	if err := c.StartServer(); err != nil {
		return nil, err
	}
	c.Client = client.New("http://" + c.Address)
	return c, nil
}

// Database is the path of the file.
func (c *Cluster) Database() string { return filepath.Join(c.options.Dir, "workflow.db") }

// StartServer starts the server process, also after a kill. It returns when the port is
// open. A restart uses the same port, so the workers find it again.
func (c *Cluster) StartServer() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.server != nil {
		return nil
	}
	p, line, err := launch(c.options.Binary, "serve", "-with-parent", "-db", c.Database(), "-addr", c.Address,
		"-lease", c.options.Lease.String(), fmt.Sprintf("-no-sync=%t", c.options.NoSync))
	if err != nil {
		return err
	}
	_, address, found := strings.Cut(line, "http://")
	if !found {
		p.end(syscall.SIGKILL)
		return fmt.Errorf("the server said %q", line)
	}
	c.server, c.Address = p, strings.TrimSpace(address)
	return nil
}

// StartWorker starts a worker process with this name if it is not running.
func (c *Cluster) StartWorker(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.worker[name] != nil {
		return nil
	}
	p, _, err := launch(c.options.Binary, "worker", "-with-parent", "-name", name, "-server", "http://"+c.Address, "-bank", c.options.Bank)
	if err == nil {
		c.worker[name] = p
	}
	return err
}

// launch starts the program and waits for its first line.
func launch(binary string, args ...string) (*process, string, error) {
	command := exec.Command(binary, args...)
	command.Stderr = os.Stderr
	stdin, err := command.StdinPipe()
	if err != nil {
		return nil, "", err
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, "", err
	}
	if err := command.Start(); err != nil {
		return nil, "", err
	}
	p := &process{command: command, stdin: stdin}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		p.end(syscall.SIGKILL)
		return nil, "", fmt.Errorf("%s %s ended at once: %w", binary, args[0], err)
	}
	return p, line, nil
}

func (p *process) end(signal syscall.Signal) {
	p.command.Process.Signal(signal)
	p.command.Wait()
	p.stdin.Close()
}

// KillServer sends SIGKILL. The process gets no chance to write anything.
func (c *Cluster) KillServer() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.server != nil {
		c.server.end(syscall.SIGKILL)
		c.server = nil
	}
}

// KillWorker sends SIGKILL to a worker.
func (c *Cluster) KillWorker(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.worker[name]; p != nil {
		p.end(syscall.SIGKILL)
		delete(c.worker, name)
	}
}

// Freeze stops a worker in the middle of whatever it does. Thaw lets it continue.
func (c *Cluster) Freeze(name string) { c.signal(name, syscall.SIGSTOP, true) }

// Thaw continues a frozen worker.
func (c *Cluster) Thaw(name string) { c.signal(name, syscall.SIGCONT, false) }

func (c *Cluster) signal(name string, s syscall.Signal, frozen bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.worker[name]; p != nil {
		p.command.Process.Signal(s)
		p.frozen = frozen
	}
}

// ServerUp says whether the server process runs.
func (c *Cluster) ServerUp() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.server != nil
}

// WorkerState is "running", "frozen" or "killed", with the process ID.
func (c *Cluster) WorkerState(name string) (state string, pid int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch p := c.worker[name]; {
	case p == nil:
		return "killed", 0
	case p.frozen:
		return "frozen", p.command.Process.Pid
	default:
		return "running", p.command.Process.Pid
	}
}

// Ended returns the workers whose process died by itself.
func (c *Cluster) Ended() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var names []string
	for name, p := range c.worker {
		var status syscall.WaitStatus
		pid, _ := syscall.Wait4(p.command.Process.Pid, &status, syscall.WNOHANG, nil)
		if pid == p.command.Process.Pid {
			p.stdin.Close()
			delete(c.worker, name)
			names = append(names, name)
		}
	}
	return names
}

// Close kills everything.
func (c *Cluster) Close() {
	c.mu.Lock()
	names := []string{}
	for name := range c.worker {
		names = append(names, name)
	}
	c.mu.Unlock()
	for _, name := range names {
		c.KillWorker(name)
	}
	c.KillServer()
}
