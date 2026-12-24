# Decisions

Written before the code. Later changes are marked with the reason.

## 1. The history is the truth, everything else is derived

Every change to a run is one event in an append-only table. The state of a run (which task waits, who holds it, which attempt) is calculated by replaying its events.

- **Why:** after a crash there is one thing to trust. There is no second copy of the state that could disagree with it. The same table is also the audit history, so it cannot be out of date.
- **Cost:** every command reads the events of its run again. A run with thousands of tasks would need snapshots. This engine has none.
- The engine must find "the next ready task" quickly, so there is also a small index table. It is changed in the same transaction as the events and can be rebuilt from them. `workflow check` rebuilds it and compares.
- Two database triggers refuse `UPDATE` and `DELETE` on the events table. They stop mistakes in this program. They do not stop a person who has the file.
- Lease extensions are events too. They make the history longer, but without them the current lease end would exist only in the index, and the first sentence would be false.

## 2. SQLite, one server process, many workers

Only the server opens the database. Workers are separate processes and talk to it over HTTP.

- **Why SQLite:** transactions and crash recovery that are already well tested, in one file, with nothing to install. The interesting part here is the workflow logic, not a storage engine.
- **Why not several servers:** that needs agreement between machines (consensus), which is a different project ([raft-kv](https://github.com/sankrantisrikar/raft-kv)). Here storage is on one machine. If that disk is lost, the runs are lost.
- The driver is `modernc.org/sqlite`, which is SQLite translated to Go. It needs no C compiler, so `make demo` needs only Go. It is slower than the C version.

## 3. A lease with a fencing token

A worker gets a task for a limited time, the lease. It must extend the lease while it works. If it dies, the lease runs out and another worker gets the task.

A lease alone is not enough. A worker can be paused (a long garbage collection, a laptop lid, `SIGSTOP`), wake up after its lease ended, and report a result for a task that another worker now has. So each lease has a number, the fencing token. Only the newest token of a task can extend, complete or fail it.

- The token is the position of the `task_started` event in the history. It only goes up and needs no extra counter.
- A lease is over when its time is over, also if the scheduler has not looked yet. Each command first closes expired attempts in its run and then does its own work. The result does not depend on how often the scheduler looks.
- **Cost:** if the server is down for longer than a lease, work that finished in that time is refused and done again.

## 4. The guarantee

**Tasks run at least once. An effect outside the engine is applied once only if the receiver honours the idempotency key.**

A worker can charge a card and die before it reports that. Nobody can tell this apart from dying before the charge. The engine must run the task again. So it gives every attempt of a task the same key, `run/task`. A payment service that remembers the key answers the second request with the first receipt. A service that ignores the key, such as plain email, does the action twice. The tests count both cases.

## 5. Retries, timeouts, cancellation

- An error or a timeout is retried after a growing delay, with a fixed limit. Half of the delay depends on a hash of run, task and attempt, so that many failed tasks do not come back in the same moment, and a repeated simulation gives the same times.
- A lost lease is retried at once, because it says nothing bad about the task. It still counts as an attempt. Otherwise a task that kills its worker would do so forever.
- The timeout is for one attempt. Extending the lease cannot go past it.
- When a task has no attempts left, the run fails and its other tasks are closed.
- Cancelling closes the run at once. A worker that is busy learns it at its next message. An effect that it already made stays. There is no automatic undo (compensation).

## 6. Versions

A definition is a name, a version and a graph of tasks. A stored version cannot be changed, only a new one added. The first event of a run names its version, and the run keeps it to the end. A start without a version uses the highest number. The version is also sent to the worker. The engine does not version the worker's own code: two versions that need different code must use different task kinds.

## 7. One writer, shared syncs

A commit waits for the disk. If every command did that alone, the disk would limit everything. One goroutine takes all commands that wait at that moment and runs them in one transaction. No command is answered before that commit. This is safe without savepoints because a command decides everything before its first write.

`PRAGMA fullfsync` is on. Without it, macOS answers a sync before the data is really on the drive.

## 8. How it is tested

- The decision code has no clock, no goroutine and no randomness. Time is a parameter.
- **Simulation:** the real decision and storage code runs on a virtual clock. A seed decides delays, worker crashes, pauses, lost answers, repeated requests and server crashes. After each command, answers and state are compared with a small model that is written separately and keeps no history.
- **Every write boundary:** for fixed scenarios, the server is stopped before every single write statement, before the commit and after the commit, one case each. The crash copies the database files in the middle of the transaction and opens the copy.
- **Real processes:** servers and workers are killed with `SIGKILL` and paused with `SIGSTOP`.
- **Deliberate bugs:** each one must be found. The unchanged code must pass first.

## 9. Baseline

A plain in-memory runner: the same graphs, a queue and goroutines, nothing stored. It shows what durability costs. Steps in between (no HTTP, no disk sync) show where the cost comes from.

## 10. Added while building

- **A lost answer to a claim costs one attempt.** The task has a lease, but no worker knows it. It waits until the lease ends. A request number for claims would avoid that, but it is one more thing to store for a rare case.
- **Waiting workers.** A worker that finds nothing leaves its request open, and the server answers when a task becomes ready. It queues first and looks second, so a task that becomes ready in between is not missed. A look every 50 ms covers everything else.
- **A worker reports its result even if it believes that the lease is lost.** Only the server decides. This makes the worker simple, and the refusal is visible in the demo.
- **A worker stops repeating its report after the timeout of the attempt.** The server would refuse it anyway.
- **Refused messages are not in the history.** They change nothing, and a broken worker could fill the disk with them. The server keeps the last 50 in memory for the page.
- **The payment test in the simulator counts by task and not by key.** Counting by key would always give one, even if the engine changed the key between attempts.
- **"The newest version" was not clear.** In 12 of about 12,000 simulated runs the model and the engine disagreed. The request for version 1 had got no answer, was repeated, and arrived after version 2. The model took the version that was stored last, the engine the highest number. The highest number is the better rule, so the model was wrong and was corrected. The first 3,000 seeds had not shown this.
- **Short work is faster without this engine,** even with a crash in the middle (`docs/benchmarks.md`, section 6). This result stays in the README.

## Out of scope

Several storage nodes, compensation, timers and signals inside workflows, child workflows, loops, a user login. The API has no authentication, so it listens on the local machine only by default.
