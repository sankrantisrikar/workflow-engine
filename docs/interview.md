# Interview notes

## The code to know by heart

| Question it answers | Where |
|---|---|
| What stops a worker that lost its lease? | `holder` in `engine/decide.go` |
| When exactly is a lease over? | `Expire` in `engine/decide.go`, called first by every command |
| Why is a repeated "complete" safe? | `Complete` in `engine/decide.go` |
| Why is the state after a restart the same? | `record` and `apply` in `engine/state.go` |
| What is in one transaction? | `change` and `save` in `store/commands.go` |
| Why is nobody told something that is not stored? | `commit` in `server/service.go` |
| Why does a waiting worker not miss a task? | `Claim` in `server/service.go` |
| How does a simulated server die? | `boundary` and `call` in `sim/sim.go` |

## Likely questions

**Is this exactly-once?**
No. Tasks run at least once. A payment happens once because the bank remembers the idempotency key. The letter in the example has no key and can be sent twice. There is a test for each case.

**Why can the engine not solve this alone?**
A worker that died before the payment and one that died after it look the same from outside. Only the bank knows. So the bank must recognise the second request.

**Why a fencing token if there is already a lease?**
A lease tells the server when it may give the task away. It does not stop the old worker, which may be frozen and not know the time. The token lets the server recognise it when it comes back. The test is `TestAPausedWorkerCannotCompleteItsTask`.

**The old worker can still call the bank. Does the token stop that?**
No. The token protects only the engine's own data. At the bank, the idempotency key does the work. A receiver could also check tokens, but it would have to support that.

**Why store events and not just the current state?**
After a crash there is one thing to trust, and the audit trail costs nothing extra. The price is that each command reads the run's events again. For runs with thousands of events I would add snapshots.

**There is an index table with the current state. Is that not a second truth?**
It is written in the same transaction and can be calculated again from the events. `workflow check` does that. One of the deliberate bugs splits the transaction, and the check finds it.

**Why is the engine so much slower than the plain runner?**
It waits for the disk twice per task. Without the disk sync it is many times faster, and still far slower than memory because of SQLite and replaying the events. Commands that wait at the same time share a sync, so it gets better with more workers.

**How do you choose the lease length?**
Short means fast recovery and more false alarms. Long means few false alarms and slow recovery. A false alarm is safe but wastes work, and it uses up an attempt.

**What happens to a task when the server is down?**
The worker finishes it and repeats its report. If the server is back before the lease ends, the result counts. If not, it is refused and the task runs again.

**What if the answer to a claim is lost?**
The server believes that the worker has the task. Nobody works on it until the lease ends. This costs time and one attempt, but nothing breaks. The simulator does this often.

**What does the simulator not prove?**
It takes random samples and knows only the faults that it can make. It does not contain the HTTP server or the worker. The deliberate bugs measure this: those in the server and the worker are found only by other tests.

**How would you run it on several machines?**
Workers already can be anywhere that reaches the server, after adding a login. For the storage, I would use a replicated database, and keep the rules as they are.

## Three questions to answer without help

1. A worker pays, freezes for a minute and wakes up. Another worker has finished the task. List every message the first worker sends and what each receiver answers.
2. `Complete` is called with the right token, but one millisecond after the lease ended, and nobody else has the task. What happens, what is stored, and why is that a good or a bad choice?
3. The server dies after the commit of a claim and before the answer. What do the history, the index table and the worker believe? How does the order still finish?

## Resume bullets

- Built a durable workflow engine in Go with an append-only event history, leases with fencing tokens, versioned task graphs and bounded retries. Compared it with a separate model in 12,341 simulated runs, including a server crash at each of 2,341 write and commit points, with no broken rule.
- Showed recovery with SIGKILL and SIGSTOP on real processes: one payment despite repeated attempts, and a median of 0.9 s until another worker takes over with a 1 s lease. Measured the cost of durability against an in-memory runner and raised throughput from about 110 to 2,600 tasks per second by sharing disk syncs between 64 workers.
