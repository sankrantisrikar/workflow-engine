package sim

import (
	"reflect"
	"testing"
)

func report(t *testing.T, s Summary) {
	t.Helper()
	for _, f := range s.Failures {
		t.Errorf("seed %d, crash at %d: %s: %s", f.Seed, f.CrashAt, f.Rule, f.Detail)
	}
}

func TestRandomFaults(t *testing.T) {
	seeds := 600
	if testing.Short() {
		seeds = 100
	}
	dir := t.TempDir()
	s := Many(seeds, 3, false, func(i int) Result { return Random(uint64(i), dir) })
	report(t, s)
	// The run proves something only if it reached the difficult cases.
	for name, n := range map[string]int{
		"server crash before a commit": s.Total.ServerCrashes["before commit"],
		"server crash after a commit":  s.Total.ServerCrashes["after commit"],
		"worker crash":                 s.Total.WorkerCrashes,
		"refused stale result":         s.Total.Refused,
		"lost lease":                   s.Total.Reasons["lease_expired"],
		"timeout":                      s.Total.Reasons["timeout"],
		"error":                        s.Total.Reasons["error"],
		"repeated payment request":     s.Total.PaidTwice,
		"cancelled run":                s.Total.Runs["cancelled"],
		"failed run":                   s.Total.Runs["failed"],
	} {
		if n == 0 {
			t.Errorf("no run reached this case: %s", name)
		}
	}
}

// The server dies once at every write statement and around every commit of fixed scenarios.
func TestCrashAtEveryWriteBoundary(t *testing.T) {
	dir := t.TempDir()
	cases, failed := Boundaries(3, dir)
	if failed != nil {
		t.Fatalf("without a crash: %+v", failed)
	}
	s := Many(len(cases), 3, false, func(i int) Result { return Boundary(cases[i].Seed, cases[i].CrashAt, dir) })
	report(t, s)
	crashes := 0
	for _, n := range s.Total.ServerCrashes {
		crashes += n
	}
	if crashes != len(cases) {
		t.Errorf("%d crashes in %d cases", crashes, len(cases))
	}
	t.Logf("%d cases: %v", len(cases), s.Total.ServerCrashes)
}

func TestASeedRepeatsExactly(t *testing.T) {
	for seed := range uint64(20) {
		first, second := Random(seed, t.TempDir()), Random(seed, t.TempDir())
		if !reflect.DeepEqual(first, second) {
			t.Fatalf("seed %d gave two different runs:\n%+v\n%+v", seed, first.Stats, second.Stats)
		}
	}
}
