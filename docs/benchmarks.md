# Benchmarks and test results

Every table is generated from a file in `results/` by `go run ./report`. `make lint` fails if a table and its file differ.

## 1. Simulation (simulated clock, network, workers and crashes; real rules and real SQLite files)

Command: `make sim`. File: `results/sim.json`.

<!-- begin:sim -->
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
<!-- end -->

"Asked for more than once" is the number of tasks that ran their effect again after a crash, a pause or an error. The faults here are far more frequent than in real life. The percentages say nothing about a real system.

## 2. Deliberate bugs

Command: `make mutation`. File: `results/mutation.json`. Each bug is a text patch that only the compiler sees. The control run of the unchanged code comes first, and the check stops if it fails.

<!-- begin:mutation -->
<!-- end -->

- The bugs in `server` and `worker` cannot be found by the simulator, because it does not contain these parts.
- "A retry starts before its delay is over" is invisible in the simulator because the database query also checks the time. The unit test of the rules finds it.
- In the first version of this check, one bug was found only by the simulator: a refused command that forgets the expired attempt. A unit test was added.

## 3. Throughput

Command: `make bench`. File: `results/bench.json`. The example order (6 tasks) with handlers that do nothing. All orders are stored before the clock starts. The clock stops when the last order is confirmed.

<!-- begin:throughput -->
<!-- end -->

<!-- begin:machine -->
<!-- end -->

The four setups run the same graph with the same handlers. Each one adds one thing, so the difference shows its cost. The plain runner is `memrun`: a queue, a lock and goroutines. "Workers" are goroutines in the benchmark process. With HTTP they use real local connections.

A task needs two commits, one for the lease and one for the result. With one worker, this gives about two disk syncs per task. With 64 workers, many commands share a sync.

## 4. Scheduling delay

A chain of 10 tasks, one chain at a time, two workers, so one is always free. The delay is from the end of one handler to the start of the next. 90 gaps per repeat, so p99 is close to the largest value.

<!-- begin:delay -->
<!-- end -->

## 5. Recovery of real processes

<!-- begin:recovery -->
<!-- end -->

- **Worker:** it is killed while it holds a task, at 20 different moments. The next attempt must wait for the end of the lease, so the time depends mostly on the lease and on how recently it was extended. A shorter lease recovers faster, but more often takes a task from a worker that is only slow.
- **Server:** it is restarted at once by the benchmark. In real use, the time until somebody restarts it comes on top. The number of open runs makes no visible difference, because the server finds ready tasks through an index and does not replay all histories at the start.

## 6. A batch that dies in the middle

One process with 8 workers and 200 orders. Each task sleeps for 5 ms. The process is killed after half of the tasks and started again. 5 repeats.

<!-- begin:batch -->
<!-- end -->

For these short tasks the plain runner is faster even with the crash. The engine does only the tasks again that were running or not yet confirmed. Those that were running at the kill must also wait until their lease of 1 second has run out. The engine is worth its cost when tasks are slow, or when doing them again is not harmless.
