# Benchmarks and test results

Every table is generated from a file in `results/` by `go run ./report`. `make lint` fails if a table and its file differ.

## 1. Simulation (simulated clock, network, workers and crashes; real rules and real SQLite files)

Command: `make sim`. File: `results/sim.json`.

<!-- begin:sim -->
| Measure | Random faults | One crash at each write |
|---|---|---|
| Runs | 10,000 | 2,341 |
| **Broken rules** | **0** | **0** |
| Commands to the server | 1,045,148 | 279,474 |
| Server crashes | 11,000 | 2,341 |
| of these, in the middle of a transaction | 8,860 | 1,805 |
| of these, after the commit but before the answer | 2,140 | 536 |
| Worker crashes | 36,262 | 0 |
| Worker pauses | 36,374 | 0 |
| Lost answers | 51,477 | 0 |
| Results delivered twice | 16,540 | 0 |
| Results refused because the lease was lost | 6,306 | 1,937 |
| Attempts ended by a lost lease | 15,188 | 1,906 |
| Attempts ended by a timeout | 6,420 | 681 |
| Attempts ended by an error | 7,901 | 4,606 |
| Runs completed | 15,610 | 4,555 |
| Runs failed | 3,021 | 568 |
| Runs cancelled | 1,483 | 0 |

All simulated. The second column uses 20 scenarios and one run for each place where the server can die. It took 171 s with 3 workers. Apple M4, 10 cores, darwin/arm64, go1.27.5, 2026-12-23, commit `296e436`. Load average at the start: 5.35 5.39 4.70.
<!-- end -->

**What one run is.** One to three runs of a random graph with 2 to 5 tasks, tight limits and three workers. In half of the simulations a second version is added while runs may be open. A lease is 100 virtual ms. Faults stop after 3 virtual seconds, and then every run must end.

**What can go wrong.** The server dies at a write, before a commit or after it. Its clock can be up to 300 ms off after a restart. Workers die or freeze for up to 400 ms and then go on as if nothing had happened. Answers get lost. Results arrive a second time, later. Tasks fail or take too long. Half of the workers ignore the signal that their lease is lost.

**How a server crash works.** At the chosen write, the database files are copied in the middle of the transaction. The copy is opened as a new process would open it. This shows what a killed process leaves behind. It does not show a power cut, because the operating system keeps running.

**What is checked** after every command that writes:

| Rule | Check |
|---|---|
| The answer is what the model says | The model is separate code without history or database. It gets the same commands |
| The state is what the model says | Status, attempt, worker, lease end, timeout and retry time of every task |
| Stored history never changes | The old events are still the beginning of the new history |
| The history keeps every promise | A separate audit: order of the graph, one holder at a time, attempts, retry delay, lease times, nothing after the end |
| Each new lease has a higher token | Compared with all earlier ones of the task |
| The lookup tables match the history | Calculated again from the events |
| One payment per task, and at least one for a completed task | Counted at the simulated bank, at the end |

The model uses the same function for the retry delay as the engine. That function has its own unit test.

### Repeated effects

From the runs with random faults:

<!-- begin:effects -->
| Outside effect | Tasks that made it | Asked for more than once | Happened more than once |
|---|---|---|---|
| Payment, honours the key | 64,685 | 14,108 (21.8%) | 0 (0.0%) |
| Letter, no key | 64,685 | 14,108 (21.8%) | 14,108 (21.8%) |
<!-- end -->

"Asked for more than once" is the number of tasks that ran their effect again after a crash, a pause or an error. The faults here are far more frequent than in real life. The percentages say nothing about a real system.

## 2. Deliberate bugs

Command: `make mutation`. File: `results/mutation.json`. Each bug is a text patch that only the compiler sees. The control run of the unchanged code comes first, and the check stops if it fails.

<!-- begin:mutation -->
| Bug put in on purpose | File | Rule that broke in the simulator | Unit tests |
|---|---|---|---|
| an old token is accepted | `engine/decide.go` | the answer is what the model says | found |
| every lease has the same token | `engine/state.go` | each new lease has a higher token | found |
| a late result is accepted until somebody looks | `engine/decide.go` | the state is what the model says | found |
| a repeated result is refused | `engine/decide.go` | the answer is what the model says | found |
| an old worker is told that its result counted | `engine/decide.go` | the answer is what the model says | found |
| a lease lasts one moment too long | `engine/decide.go` | the answer is what the model says | found |
| extending a lease passes the timeout | `engine/decide.go` | the state is what the model says | found |
| a lost lease is not retried at once | `engine/decide.go` | the state is what the model says | found |
| errors are retried without a delay | `engine/decide.go` | the state is what the model says | found |
| one attempt more than the limit | `engine/decide.go` | the state is what the model says | found |
| retries never stop | `engine/decide.go` | the state is what the model says | found |
| a permanent error is retried | `engine/decide.go` | the state is what the model says | found |
| a retry starts before its delay is over | `engine/decide.go` | not found | found |
| time can go back inside a run | `engine/decide.go` | the history keeps every promise | found |
| a cancelled run keeps its tasks | `engine/state.go` | the state is what the model says | found |
| a failed run keeps its tasks | `engine/state.go` | the state is what the model says | found |
| a task starts while one of its needs still runs | `engine/state.go` | the state is what the model says | found |
| the idempotency key changes with each attempt | `store/commands.go` | one payment per task | found |
| events and lookup table in two transactions | `store/commands.go` | the state is what the model says | not found |
| finished tasks stay in the lookup table | `store/commands.go` | the lookup tables match the history | found |
| a refused command forgets the expired attempt | `store/commands.go` | the state is what the model says | found |
| the newest task goes first | `store/commands.go` | the answer is what the model says | found |
| a run continues with the newest version | `store/store.go` | every history can be replayed | found |
| nobody looks for expired leases | `server/service.go` | not found | found |
| a command is answered before its commit | `server/service.go` | not found | found |
| a waiting worker is not woken | `server/service.go` | not found | found |
| a lost lease does not stop the handler | `worker/worker.go` | not found | found |
| a result is sent only once | `worker/worker.go` | not found | found |

Control: the unchanged code passed 3,762 simulated runs and all unit tests. Up to 3,000 random seeds per bug, then the crash at every write of 5 scenarios. Apple M4, 10 cores, darwin/arm64, go1.27.5, 2026-12-23, commit `296e436`. Load average at the start: 5.60 5.44 4.85.
<!-- end -->

- The bugs in `server` and `worker` cannot be found by the simulator, because it does not contain these parts.
- "A retry starts before its delay is over" is invisible in the simulator because the database query also checks the time. The unit test of the rules finds it.
- In the first version of this check, one bug was found only by the simulator: a refused command that forgets the expired attempt. A unit test was added. "Events and lookup table in two transactions" is still found only by the simulator, because it needs a crash at one exact place.

## 3. Throughput

Command: `make bench`. File: `results/bench.json`. The example order (6 tasks) with handlers that do nothing. All orders are stored before the clock starts. The clock stops when the last order is confirmed.

<!-- begin:throughput -->
| Tasks per second | 1 worker | 8 workers | 64 workers |
|---|---|---|---|
| Plain runner in memory | 3,420,233 (2,310,701 to 4,122,106) | 2,948,747 (2,591,660 to 3,190,574) | 2,607,760 (2,463,800 to 2,917,847) |
| Engine, no disk sync, no HTTP | 8,475 (8,266 to 9,405) | 12,304 (12,079 to 13,376) | 14,375 (13,849 to 15,673) |
| Engine, disk sync, no HTTP | 125 (119 to 129) | 463 (428 to 512) | 2,787 (2,768 to 3,380) |
| Engine, disk sync, HTTP (as shipped) | 113 (107 to 129) | 430 (410 to 521) | 2,592 (2,443 to 2,846) |
<!-- end -->

<!-- begin:machine -->
Median of 5 repeats (lowest to highest). One write and sync on this disk alone: median 4.1 ms, p99 5.4 ms. Apple M4, 10 cores, darwin/arm64, go1.27.5, 2026-12-24, commit `8eaeee4`. Load average at the start: 3.07 4.06 4.47. After: 3.10 3.83 4.32.
<!-- end -->

The four setups run the same graph with the same handlers. Each one adds one thing, so the difference shows its cost. The plain runner is `memrun`: a queue, a lock and goroutines. "Workers" are goroutines in the benchmark process. With HTTP they use real local connections.

The plain runner finishes its 20,000 orders in less than 0.1 seconds, so its numbers are rough. Take them as "a few million".

A task needs two commits, one for the lease and one for the result. With one worker, this gives about two disk syncs per task. With 64 workers, many commands share a sync.

## 4. Scheduling delay

A chain of 10 tasks, one chain at a time, two workers, so one is always free. The delay is from the end of one handler to the start of the next. 90 gaps per repeat, so p99 is close to the largest value.

<!-- begin:delay -->
| Delay until the next task starts | p50 ms | p99 ms |
|---|---|---|
| Plain runner in memory | 0.0004 (0.0003 to 0.0004) | 0.0052 (0.0050 to 0.0077) |
| Engine, no disk sync, no HTTP | 0.13 (0.13 to 0.16) | 0.37 (0.36 to 0.56) |
| Engine, disk sync, no HTTP | 8.81 (7.88 to 9.00) | 11.00 (9.88 to 15.12) |
| Engine, disk sync, HTTP (as shipped) | 9.01 (7.97 to 9.03) | 12.65 (10.20 to 15.98) |
<!-- end -->

## 5. Recovery of real processes

<!-- begin:recovery -->
| SIGKILL to a real process | Kills | ms |
|---|---|---|
| Busy worker killed, until the next attempt starts | 20 | 882 (702 to 1,045) |
| Server killed and restarted, 0 open runs, until a task is given out | 10 | 13 (11 to 16) |
| Server killed and restarted, 1,000 open runs, until a task is given out | 10 | 12 (10 to 16) |
| Server killed and restarted, 20,000 open runs, until a task is given out | 10 | 11 (9 to 11) |

Lease: 1,000 ms.
<!-- end -->

- **Worker:** it is killed while it holds a task, at 20 different moments. The next attempt must wait for the end of the lease, so the time depends mostly on the lease and on how recently it was extended. A shorter lease recovers faster, but more often takes a task from a worker that is only slow.
- **Server:** it is restarted at once by the benchmark. In real use, the time until somebody restarts it comes on top. The number of open runs makes no visible difference, because the server finds ready tasks through an index and does not replay all histories at the start.

## 6. A batch that dies in the middle

One process with 8 workers and 200 orders. Each task sleeps for 5 ms. The process is killed after half of the tasks and started again. 5 repeats.

<!-- begin:batch -->
| 200 orders, killed after half of the tasks | Without a kill, ms | From restart to the end, ms | Tasks done again |
|---|---|---|---|
| Plain runner in memory | 861 (846 to 865) | 862 (858 to 867) | 600 (600 to 600) of 1,200 |
| Engine, disk sync, no HTTP | 4,091 (3,960 to 4,371) | 1,660 (1,617 to 1,688) | 4 (3 to 6) of 1,200 |
<!-- end -->

For these short tasks the plain runner is faster even with the crash. The engine does only the tasks again that were running or not yet confirmed. Those that were running at the kill must also wait until their lease of 1 second has run out. The engine is worth its cost when tasks are slow, or when doing them again is not harmless.
