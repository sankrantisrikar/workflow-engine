// Package meta describes the machine and the code version behind a result file.
package meta

import (
	"os/exec"
	"runtime"
	"strings"
	"time"
)

// Info is stored in every result file.
type Info struct {
	Date   string `json:"date"`
	Commit string `json:"commit"`
	Dirty  bool   `json:"uncommitted_changes"`
	CPU    string `json:"cpu"`
	Cores  int    `json:"cores"`
	OS     string `json:"os"`
	Go     string `json:"go"`
	Load   string `json:"load_average"`
}

// Collect reads the current values. Anything that cannot be read is "unknown".
func Collect() Info {
	cpu := output("sysctl", "-n", "machdep.cpu.brand_string")
	load := output("sysctl", "-n", "vm.loadavg")
	if runtime.GOOS == "linux" {
		cpu = output("sh", "-c", "grep -m1 'model name' /proc/cpuinfo | cut -d: -f2")
		load = output("cat", "/proc/loadavg")
	}
	return Info{
		Date:   time.Now().UTC().Format(time.RFC3339),
		Commit: output("git", "rev-parse", "--short", "HEAD"),
		Dirty:  output("git", "status", "--porcelain", "--", "*.go", "go.mod") != "unknown",
		CPU:    cpu,
		Cores:  runtime.NumCPU(),
		OS:     runtime.GOOS + "/" + runtime.GOARCH,
		Go:     runtime.Version(),
		Load:   strings.Trim(load, "{} "),
	}
}

func output(name string, args ...string) string {
	b, err := exec.Command(name, args...).Output()
	text := strings.TrimSpace(string(b))
	if err != nil || text == "" {
		return "unknown"
	}
	return text
}
