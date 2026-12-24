package sim

import (
	"maps"
	"sync"
	"sync/atomic"
)

// Summary of many simulated runs.
type Summary struct {
	Runs     int      `json:"runs"`
	Failures []Result `json:"failures"` // At most ten, lowest seeds first.
	Total    Stats    `json:"total"`
}

// Many runs simulations in parallel. With stop it ends soon after the first failure.
func Many(jobs int, parallel int, stop bool, run func(i int) Result) Summary {
	results := make([]*Result, jobs)
	var next, failed atomic.Int64
	var wait sync.WaitGroup
	for range parallel {
		wait.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= jobs || (stop && failed.Load() > 0) {
					return
				}
				r := run(i)
				if r.Rule != "" {
					failed.Add(1)
				}
				results[i] = &r
			}
		})
	}
	wait.Wait()

	s := Summary{Failures: []Result{}, Total: Stats{ServerCrashes: map[string]int{}, Reasons: map[string]int{}, Runs: map[string]int{}}}
	for _, r := range results {
		if r == nil {
			continue
		}
		s.Runs++
		s.Total.add(r.Stats)
		if r.Rule != "" && len(s.Failures) < 10 {
			s.Failures = append(s.Failures, *r)
		}
	}
	return s
}

func (s *Stats) add(o Stats) {
	s.Commands += o.Commands
	s.WorkerCrashes += o.WorkerCrashes
	s.Pauses += o.Pauses
	s.LostAnswers += o.LostAnswers
	s.Repeated += o.Repeated
	s.Refused += o.Refused
	s.Tasks += o.Tasks
	s.PaidTwice += o.PaidTwice
	s.Payments += o.Payments
	s.DoublePayments += o.DoublePayments
	s.Letters += o.Letters
	s.DoubleLetters += o.DoubleLetters
	for _, pair := range []struct{ to, from map[string]int }{
		{s.ServerCrashes, o.ServerCrashes}, {s.Reasons, o.Reasons}, {s.Runs, o.Runs}} {
		for key, n := range maps.All(pair.from) {
			pair.to[key] += n
		}
	}
}

// Boundaries lists every case of "the server dies at boundary n" for the given scenarios.
func Boundaries(scenarios int, dir string) (cases []Case, failed *Result) {
	for seed := range uint64(scenarios) {
		calm := Boundary(seed, 0, dir)
		if calm.Rule != "" {
			return nil, &calm
		}
		for at := 1; at <= calm.Boundaries; at++ {
			cases = append(cases, Case{seed, at})
		}
	}
	return cases, nil
}

// Case is one scenario with one crash.
type Case struct {
	Seed    uint64
	CrashAt int
}
