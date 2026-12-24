# workflow-engine

Runs jobs with several steps, such as an order, and finishes them even when the scheduler or a worker is killed halfway. Kill a worker right after it charged a card: another one takes over, and the customer pays once.

[![ci](https://github.com/sankrantisrikar/workflow-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/sankrantisrikar/workflow-engine/actions/workflows/ci.yml)

![A worker is killed after charging a card, its lease runs out, another worker takes over and the bank makes one payment. Then a frozen worker wakes up and its late result is refused, and the server is killed and continues](docs/media/demo.gif)

This is a recording of the demo running locally ([video](docs/media/demo.mp4)). You can also [click through a recorded run](https://sankrantisrikar.github.io/workflow-engine/demo/). That page replays saved data, and nothing is running behind it.

```bash
git clone https://github.com/sankrantisrikar/workflow-engine.git
cd workflow-engine
make demo
```

Needs Go 1.27, and no C compiler. Tested on macOS with Go 1.27.5. All tests, including the browser tests, also passed in a Linux container (arm64, 2 cores). No account, no key, no other service. It starts one server and three workers as separate processes and opens a page. The bank and the post office are pretend.

## The problem

An order has steps: reserve the stock, charge the card, send a letter. If the program dies between two steps, somebody must know which steps are done. The hard moment is after the card was charged and before that was written down. Run the step again and the customer may pay twice. Do not run it and the order may never be paid.

## How it works

```mermaid
flowchart LR
    client["Client"] -->|"start order-1"| server["Server: decides, writes, then answers"]
    server --> history[("SQLite: append-only history")]
    w1["Worker 1"] <-->|"claim, extend, complete"| server
    w2["Worker 2"] <-->|"claim, extend, complete"| server
    w1 -->|"pay, key order-1/charge_card"| bank["Bank: one payment per key"]
    w2 -->|"same task, same key"| bank
```

- **The rule that the design depends on:** the history is the only truth. The state of an order is calculated from its events, before and after a crash with the same code.
- A worker gets a task for a limited time, a lease, and must extend it. If the worker dies, the lease runs out and another worker gets the task.
- Each lease has a number that only goes up, the fencing token. A worker that was only frozen wakes up with an old token, and its result is refused.
- **The guarantee: every task runs at least once. An outside effect happens once only if the receiver honours the idempotency key.** The key is the same for each attempt.
- Workflows have versions. A running order keeps the version it started with.
- Retries have a limit and a growing delay. Attempts have a timeout. Runs can be cancelled.

Storage is on one machine, with many workers. Agreement between several machines is a different problem, shown in [raft-kv](https://github.com/sankrantisrikar/raft-kv).

## Results

**Correctness (simulated faults).** The real decision and database code ran on a virtual clock and was compared with a small separate model after every change:

<!-- begin:sim-short -->
| Simulated | Runs | Server crashes | Worker crashes and pauses | Broken rules |
|---|---|---|---|---|
| Random faults | 10,000 | 11,000 | 72,636 | 0 |
| The server dies once, at each possible write or commit | 2,341 | 2,341 | 0 | 0 |
<!-- end -->

**Both halves of the guarantee**, from the same simulated runs with random faults:

<!-- begin:effects -->
| Outside effect | Tasks that made it | Asked for more than once | Happened more than once |
|---|---|---|---|
| Payment, honours the key | 64,685 | 14,108 (21.8%) | 0 (0.0%) |
| Letter, no key | 64,685 | 14,108 (21.8%) | 14,108 (21.8%) |
<!-- end -->

**What durability costs.** Tasks that do nothing, on one Mac. Median of 5 repeats (lowest to highest):

<!-- begin:costs -->
| Setup | Tasks/s, 8 workers | Tasks/s, 64 workers | Delay to the next task, p50 ms |
|---|---|---|---|
| Plain runner in memory | 2,948,747 (2,591,660 to 3,190,574) | 2,607,760 (2,463,800 to 2,917,847) | 0.0004 (0.0003 to 0.0004) |
| Engine, no disk sync, no HTTP | 12,304 (12,079 to 13,376) | 14,375 (13,849 to 15,673) | 0.13 (0.13 to 0.16) |
| Engine, disk sync, no HTTP | 463 (428 to 512) | 2,787 (2,768 to 3,380) | 8.81 (7.88 to 9.00) |
| Engine, disk sync, HTTP (as shipped) | 430 (410 to 521) | 2,592 (2,443 to 2,846) | 9.01 (7.97 to 9.03) |
<!-- end -->

- Nearly all of the delay is waiting for the disk, twice per task: for the result and for the next lease. HTTP adds little.
- More workers help because all commands that wait at the same moment share one disk sync.
- Other work was running on this Mac during the measurement.

**Recovery**, with real processes killed by SIGKILL:

<!-- begin:recovery -->
| SIGKILL to a real process | Kills | ms |
|---|---|---|
| Busy worker killed, until the next attempt starts | 20 | 882 (702 to 1,045) |
| Server killed and restarted, 0 open runs, until a task is given out | 10 | 13 (11 to 16) |
| Server killed and restarted, 1,000 open runs, until a task is given out | 10 | 12 (10 to 16) |
| Server killed and restarted, 20,000 open runs, until a task is given out | 10 | 11 (9 to 11) |

Lease: 1,000 ms.
<!-- end -->

**Where the plain runner wins.** A batch of short tasks (5 ms each, 8 workers), killed after half of them:

<!-- begin:batch -->
| 200 orders, killed after half of the tasks | Without a kill, ms | From restart to the end, ms | Tasks done again |
|---|---|---|---|
| Plain runner in memory | 861 (846 to 865) | 862 (858 to 867) | 600 (600 to 600) of 1,200 |
| Engine, disk sync, no HTTP | 4,091 (3,960 to 4,371) | 1,660 (1,617 to 1,688) | 4 (3 to 6) of 1,200 |
<!-- end -->

The plain runner starts again from zero and is still finished sooner, because these tasks are so short. It also does every finished task again, which matters if a task is slow or charges a card.

Methods, all tables and machine details: [docs/benchmarks.md](docs/benchmarks.md).

## What was tested

| Attempt to break it | Result |
|---|---|
| Server dies before every single write, before each commit and after it, in 20 simulated scenarios | Same state as the model, every run ends |
| Random mix of server crashes, worker crashes and pauses, lost and repeated messages, clock jumps (simulated) | No rule broken |
| Worker killed after it paid (real process) | Two requests, one payment |
| Same with a letter, which has no key (real process) | Two letters. This is the limit of the guarantee |
| Worker frozen with SIGSTOP until another one finished its task | Its late result is refused, the history does not change |
| Server killed in the middle of an order | The order continues with the next event |
| Task that kills every worker that runs it | Stops after 5 attempts, the order fails |
| 30 random kills, restarts and freezes while 40 orders run (real processes) | One payment per order, every history passes a separate audit |
| Deliberate bugs, after a clean control run | See below |

<!-- begin:mutation-summary -->
| Deliberate bugs | Found by the simulator | Found by the unit tests | Found by neither |
|---|---|---|---|
| 28 | 22 | 27 | 0 |
<!-- end -->

The simulator covers the rules and the database code. It does not contain the network server or the worker program, so bugs there can only be found by the unit tests and the process tests.

## Design trade-offs

| Choice | Gains | Costs |
|---|---|---|
| State calculated from history | One truth, free audit trail, simple recovery | Each command reads the events of its run. Very large runs would need snapshots |
| SQLite in one server process | Nothing to install, tested transactions | One machine. If its disk is lost, the runs are lost |
| Lease instead of asking "are you alive?" | Works for dead, frozen and unreachable workers | A dead worker is noticed only after the lease |
| Lost lease counts as an attempt | A task that kills workers cannot run forever | Bad luck with machines can use up attempts |
| A lease ends exactly at its time | The result does not depend on when the scheduler looks | After a long server outage, finished work is done again |

More: [docs/decisions.md](docs/decisions.md).

## Limitations

- One server and one disk. While the server is down, nothing new starts.
- Not verified: a real power cut. The engine asks for a full disk sync before each answer, but the tests kill processes, not the machine.
- No undo for effects that already happened when a run fails or is cancelled.
- No login. The API listens only on the local machine unless you change the address. Anyone who can reach it can start, cancel and complete tasks.
- Finished runs are never deleted.
- The simulation takes random samples. No failure is evidence, not a proof.

## Commands

| Command | What it runs |
|---|---|
| `make demo` | Server, three workers and the page |
| `make test` | Go tests with the race detector, then the browser tests (needs Python 3, tested with 3.13) |
| `make sim` | 10,000 random runs and a crash at every write of 20 scenarios |
| `make mutation` | Each deliberate bug against the simulator and the unit tests |
| `make bench` | Throughput, delay and recovery |
| `make lint` | Format, vet, staticcheck, ruff, and tables against result files |
| `make record` | Video, screenshots and replay from a real run |
| `./bin/workflow check -db FILE` | Audit a database: histories against the rules, lookup tables against the histories |

| Folder | What is in it |
|---|---|
| `engine` | The rules: events, state, decisions. No clock, no files. Start with `engine/decide.go` |
| `flow` | Workflow definitions and retry delays |
| `store` | SQLite, transactions, lookup tables |
| `server`, `client`, `worker` | The processes and how they talk |
| `sim`, `audit`, `mutation` | Simulator with its model, history checker, deliberate bugs |
| `cluster`, `demo`, `shop`, `bank`, `web` | Real processes, the example and the page |
| `memrun`, `bench` | The plain runner and the measurements |

## Credits and license

Built by Srikar Sankranti with substantial help from Claude, Anthropic's AI model, which wrote much of the code, tests and documentation under my direction.

Storage uses [SQLite](https://sqlite.org) through [modernc.org/sqlite](https://gitlab.com/cznic/sqlite) (BSD 3-Clause). All orders are generated. The code is under the [MIT License](LICENSE).
