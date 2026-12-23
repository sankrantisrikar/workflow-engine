package main

// mutant is one deliberate bug: Old is replaced by New in File. Old must occur exactly once.
type mutant struct{ Name, File, Old, New string }

const (
	decide   = "engine/decide.go"
	state    = "engine/state.go"
	commands = "store/commands.go"
	service  = "server/service.go"
	runner   = "worker/worker.go"
)

var mutants = []mutant{
	{"an old token is accepted", decide, "t.Status != Running || t.Token != token", "t.Status != Running"},
	{"every lease has the same token", state, "e.Token = e.Seq", "e.Token = 2"},
	{"a late result is accepted until somebody looks", decide,
		"r.Expire(now)\n\tif t := r.byID[task]; t != nil && t.Status == Done", "if t := r.byID[task]; t != nil && t.Status == Done"},
	{"a repeated result is refused", decide, "t != nil && t.Status == Done && t.Token == token", "t != nil && t.Status == Done && t.Token == token+1"},
	{"an old worker is told that its result counted", decide, "t.Status == Done && t.Token == token", "t.Status == Done"},
	{"a lease lasts one moment too long", decide, "now >= t.LeaseUntil", "now > t.LeaseUntil"},
	{"extending a lease passes the timeout", decide, "LeaseUntil: min(now+lease, t.TimeoutAt)", "LeaseUntil: now + lease"},
	{"a lost lease is not retried at once", decide, "if reason != ReasonLease {", "if reason != \"\" {"},
	{"errors are retried without a delay", decide, "if reason != ReasonLease {", "if reason == ReasonTimeout {"},
	{"one attempt more than the limit", decide, "t.Attempt >= t.Spec.MaxAttempts", "t.Attempt > t.Spec.MaxAttempts"},
	{"retries never stop", decide, "last := permanent || t.Attempt >= t.Spec.MaxAttempts", "last := permanent"},
	{"a permanent error is retried", decide, "last := permanent || t", "last := t"},
	{"a retry starts before its delay is over", decide, "t.Status != Ready || t.ReadyAt > now", "t.Status != Ready"},
	{"time can go back inside a run", decide, "{ return max(now, r.LastAt) }", "{ return now }"},
	{"a cancelled run keeps its tasks", state, "r.close(Cancelled)", "r.Status = Cancelled"},
	{"a failed run keeps its tasks", state, "r.close(Failed)", "r.Status = Failed"},
	{"a task starts while one of its needs still runs", state, "if r.byID[need].Status != Done {", "if s := r.byID[need].Status; s != Done && s != Running {"},
	{"the idempotency key changes with each attempt", commands, `Key: r.ID + "/" + task`, `Key: fmt.Sprintf("%s/%s/%d", r.ID, task, t.Attempt)`},
	{"events and lookup table in two transactions", commands, "\tafter := indexRows(r)\n",
		"\tt.store.boundary(\"between\")\n\tt.tx.Commit()\n\tt.tx, _ = t.store.db.Begin()\n\tafter := indexRows(r)\n"},
	{"finished tasks stay in the lookup table", commands, "case had && !has:", "case had && !has && r.Status != engine.Running:"},
	{"a refused command forgets the expired attempt", commands, "refused := command(r)\n", "refused := command(r)\n\tif refused != nil {\n\t\treturn refused\n\t}\n"},
	{"the newest task goes first", commands, "ORDER BY due, run_id", "ORDER BY due DESC, run_id"},
	{"a run continues with the newest version", "store/store.go", "t.Definition(history[0].Workflow, history[0].Version)", "t.Definition(history[0].Workflow, 0)"},
	{"nobody looks for expired leases", service, "tx.Expire(now, expireRuns)", "tx.Expire(0, expireRuns)"},
	{"a command is answered before its commit", service, "r.command(tx, s.options.Now().UnixMilli())", "r.command(tx, s.options.Now().UnixMilli())\n\t\t\tr.answer <- nil"},
	{"a waiting worker is not woken", service, "s.waiting.wake(readied)", "_ = readied"},
	{"a lost lease does not stop the handler", runner, "engine.ErrLeaseLost) {\n\t\t\t\tcancel()", "engine.ErrLeaseLost) {"},
	{"a result is sent only once", runner, "if err == nil || errors.Is", "if true || errors.Is"},
}
