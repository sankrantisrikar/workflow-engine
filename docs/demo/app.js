import { drawGraph } from "./graph.js";

const $ = (id) => document.getElementById(id);
const REPLAY = document.querySelector("meta[name=mode]").content === "replay";
const LEASE_MS = 3000;
const POLL_MS = 150;

const view = { step: 0, busy: true, state: null, run: null, moment: null, runOf: [], source: null };

// ---- Where the state comes from ----

async function getJSON(path) {
  const answer = await fetch(path);
  if (!answer.ok) throw new Error(`${path}: ${answer.status}`);
  return answer.json();
}

// live asks the demo program, which runs the real processes.
function live() {
  return {
    state: () => getJSON("state.json"),
    act: async (action, target = "") => {
      const answer = await fetch(`act/${action}?target=${encodeURIComponent(target)}`, { method: "POST" });
      if (!answer.ok) throw new Error((await answer.text()).trim());
    },
    reset() {},
  };
}

// replay plays a recorded session. An action jumps to the moment when it was recorded and
// plays from there at the original speed. It stops where the next action was recorded.
async function replay() {
  const data = await getJSON("recording.json");
  let from = data.frames[0].at, until = from, began = performance.now();
  return {
    recorded: data.recorded,
    state: async () => compose(data, Math.min(until, from + performance.now() - began)),
    act: async (action) => {
      const i = data.marks.findIndex((m) => m.action === action);
      from = data.marks[i].at;
      until = i + 1 < data.marks.length ? data.marks[i + 1].at - 1 : data.frames.at(-1).at;
      began = performance.now();
    },
    reset() { from = until = data.frames[0].at; },
  };
}

// compose builds the state at one moment from the recorded counts and the full histories.
function compose(data, now) {
  const frame = data.frames.findLast((f) => f.at <= now) ?? data.frames[0];
  const runs = data.runs.filter((r) => frame.events[r.id]).map((r) => (
    { ...r, events: r.events.slice(0, frame.events[r.id]), states: r.states.slice(0, frame.events[r.id]) }));
  return { ...frame, now, runs, bank: data.bank.slice(0, frame.bank), refusals: data.refusals.slice(0, frame.refusals) };
}

// ---- The guide ----

const last = (list) => list[list.length - 1];
const over = (run) => ["run_completed", "run_failed", "run_cancelled"].includes(last(run.events).kind);
const attempts = (run) => run.events.filter((e) => e.kind === "task_started" && e.task === "charge_card");
const payments = (s, run) => s.bank.filter((e) => e.key === `${run.id}/charge_card`);
const lateResult = (s, run) => s.refusals.find((r) => r.lease.run === run.id && r.action === "complete");

// Each step has a text for the current state, says when it is finished, and names the
// action of its button. Actions start real processes, or their recording.
const STEPS = [
  {
    title: () => "An order is a graph of tasks",
    text: () => "Two tasks can start together. The payment waits for both. Three workers do the tasks, one server gives them out. " + (REPLAY ? "In the recorded run, each of them was a separate process." : "Each of them is a separate process."),
    done: () => true,
    action: "guide-start", button: () => "Start an order",
  },
  {
    title: () => "The worst moment to die",
    text: (s, run) => payments(s, run).length === 0
      ? "The order runs. Wait until a worker has charged the card."
      : `${attempts(run)[0].worker} has charged the card and has not reported it yet. The demo holds it there. If it dies now, the server cannot know whether the customer has paid.`,
    done: (s, run) => payments(s, run).length > 0 && !s.busy,
    action: "guide-kill", button: (s, run) => (run && attempts(run).length ? `Kill ${attempts(run)[0].worker}` : "Kill the worker"),
  },
  {
    title: () => "Another worker takes over",
    text: (s, run) => {
      const [first, second] = attempts(run);
      if (!second) return `${first.worker} is dead (SIGKILL). Nobody tells the server. It only sees that the lease is no longer extended, and waits until it runs out.`;
      return `The lease ran out, so ${second.worker} got the task with a higher token: ${second.token} after ${first.token}. ${over(run) ? "The order is done." : "The order goes on."}`;
    },
    done: (s, run) => over(run) && !s.busy,
    button: () => "Next",
  },
  {
    title: () => "Two attempts, one payment",
    text: () => "Both attempts sent the same idempotency key, and the bank honours it: the second request got the first receipt. A letter has no key, so a repeated attempt would send a second letter. The engine alone cannot prevent that.",
    done: () => true, outside: true,
    action: "guide-sleeper", button: () => "Freeze a worker",
  },
  {
    title: () => "A worker that only slept",
    text: (s, run) => {
      const [first, second] = attempts(run);
      if (!payments(s, run).length) return "A second order runs. Its worker will be frozen after the payment (SIGSTOP), not killed.";
      if (lateResult(s, run)) return `${first.worker} woke up and reported its result with token ${first.token}. Refused: the task belongs to token ${last(attempts(run)).token}. The history did not change.`;
      if (!second) return `${first.worker} is frozen and does not know it. Its lease runs out.`;
      return `${second.worker} took over with token ${second.token}. ${first.worker} still believes that it holds the task. Soon it wakes up.`;
    },
    done: (s, run) => Boolean(lateResult(s, run)) && !s.busy, outside: (s, run) => Boolean(lateResult(s, run)),
    action: "guide-server", button: () => "Kill the server",
  },
  {
    title: () => "The server dies too",
    text: (s, run) => {
      if (!s.server_up) return "The server is dead. The workers finish what they hold and repeat their reports until somebody answers.";
      if (!over(run)) return "A third order runs. Version 2 of the workflow is published now, then the server is killed.";
      return `The new server read the history and went on. The order is done. It kept version ${run.version}, although version 2 was published while it ran.`;
    },
    done: (s, run) => over(run) && !s.busy,
    button: () => "Next",
  },
  {
    title: () => "How this was checked",
    text: () => "These three orders prove little. The numbers below come from thousands of simulated runs with crashes at every write, from deliberate bugs, and from real kills. The cost of storing everything is there too.",
    done: () => true,
    button: () => "Start again",
  },
];

function guidedRun() { return view.state.runs.find((r) => r.id === view.runOf[view.step]) ?? null; }

function setText(id, text) { if ($(id).textContent !== text) $(id).textContent = text; }

function drawGuide() {
  const step = STEPS[view.step], s = view.state, run = guidedRun();
  const waiting = view.step > 0 && !run;
  setText("step-count", `Step ${view.step + 1} of ${STEPS.length}`);
  setText("step-title", step.title());
  setText("step-text", waiting ? "The order is starting." : step.text(s, run));
  const label = step.button(s, run);
  setText("next", REPLAY && step.action ? `Play: ${label[0].toLowerCase()}${label.slice(1)}` : label);
  $("next").disabled = view.busy || waiting || !step.done(s, run);
  $("back").disabled = view.busy || view.step === 0;
  // On a narrow page the payments move up, next to the text that talks about them.
  const outside = typeof step.outside === "function" ? !waiting && step.outside(s, run) : Boolean(step.outside);
  document.body.classList.toggle("outside-first", outside);
  document.body.classList.toggle("facts-first", view.step === STEPS.length - 1);
}

async function next() {
  if (view.busy) return; // A second click must not press the button of the next step.
  view.busy = true;
  try {
    await advance();
  } catch (error) {
    showError(`That did not work: ${error.message}`);
  }
  view.busy = false;
  draw();
}

async function advance() {
  const step = STEPS[view.step];
  view.moment = view.run = null;
  if (view.step === STEPS.length - 1) {
    view.step = 0;
    view.runOf = [];
    view.source.reset();
    return refresh();
  }
  const known = new Set(view.state.runs.map((r) => r.id));
  const again = view.runOf[view.step + 1]; // The visitor went back before. Do not repeat the action.
  if (step.action && !again) {
    drawGuide();
    await view.source.act(step.action);
    showError("");
  }
  const startsOrder = step.action && step.action !== "guide-kill";
  view.step++;
  if (!again) view.runOf[view.step] = startsOrder ? await newRun(known) : view.runOf[view.step - 1];
  await refresh();
}

// newRun waits until the started order is visible.
async function newRun(known) {
  for (let i = 0; i < 200; i++) {
    const s = await view.source.state();
    const run = s.runs.find((r) => !known.has(r.id));
    if (run) return run.id;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  return null;
}

function back() {
  view.step--;
  view.moment = view.run = null;
  draw();
}

// ---- The board ----

function shownRun() {
  const runs = view.state.runs;
  return runs.find((r) => r.id === view.run) ?? guidedRun() ?? last(runs) ?? null;
}

const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;

function sentence(e) {
  switch (e.kind) {
    case "run_started": return ["", `Order started with version ${e.version}`];
    case "task_started": return ["", `${e.task}: ${e.worker} gets token ${e.token}${e.attempt > 1 ? ` (attempt ${e.attempt})` : ""}`];
    case "lease_extended": return ["dim", `${e.task}: ${e.worker} extends its lease`];
    case "task_completed": return ["good", `${e.task}: ✓ done by ${e.worker}`];
    case "attempt_failed": return ["bad", {
      lease_expired: `${e.task}: the lease of ${e.worker} ran out`,
      timeout: `${e.task}: attempt ${e.attempt} took too long`,
      error: `${e.task}: ${e.worker} failed: ${e.message}`,
    }[e.reason]];
    case "run_completed": return ["good", "✓ Order done"];
    case "run_failed": return ["bad", `✗ Order failed: ${e.message}`];
    default: return ["bad", "Order cancelled"];
  }
}

function drawBoard() {
  const s = view.state, run = shownRun();
  drawRunList(run);
  if (!run) {
    setText("graph-title", "No order yet");
    setText("moment", "This is the graph that every order follows.");
    drawGraph($("graph"), EXAMPLE, Object.fromEntries(EXAMPLE.map((t) => [t.id, { status: "waiting" }])), null, LEASE_MS);
    drawHistory(null);
    return;
  }
  const events = run.events, index = view.moment === null ? events.length - 1 : Math.min(view.moment, events.length - 1);
  setText("graph-title", `${run.id}, workflow version ${run.version}`);
  setText("moment", view.moment === null
    ? (s.server_up ? `The state after all ${events.length} events.` : "The last known state. The server is down.")
    : `The state after event ${events[index].seq}, ${seconds(events[index].at - events[0].at)} after the start.`);
  drawGraph($("graph"), run.tasks, run.states[index], view.moment === null ? s.now : null, LEASE_MS);
  drawHistory(run);
}

const EXAMPLE = [
  { id: "reserve_stock", needs: [] }, { id: "check_fraud", needs: [] },
  { id: "charge_card", needs: ["reserve_stock", "check_fraud"] },
  { id: "pack_items", needs: ["charge_card"] }, { id: "send_letter", needs: ["charge_card"] },
  { id: "close_order", needs: ["pack_items", "send_letter"] },
];

let drawnRuns = "";
function drawRunList(run) {
  const key = view.state.runs.map((r) => r.id).join();
  if (key !== drawnRuns) {
    drawnRuns = key;
    $("run").replaceChildren(...view.state.runs.map((r) => new Option(r.id, r.id)));
  }
  $("run-label").hidden = view.state.runs.length < 2;
  if (run && $("run").value !== run.id) $("run").value = run.id;
}

let drawnHistory = "";
function drawHistory(run) {
  const key = run ? `${run.id}/${run.events.length}/${view.moment}` : "none";
  if (key === drawnHistory) return; // Rows must stay in place while a keyboard user is on them.
  drawnHistory = key;
  $("now").hidden = view.moment === null;
  if (!run) {
    $("history").replaceChildren(element("li", "empty", "Start an order to see its events here."));
    return;
  }
  const focused = document.activeElement?.dataset?.index;
  const rows = run.events.map((e, i) => {
    const [tone, text] = sentence(e);
    const button = element("button");
    button.type = "button";
    button.dataset.index = i;
    button.setAttribute("aria-pressed", String(view.moment === i));
    button.append(element("span", "seq", e.seq), element("span", "time", seconds(e.at - run.events[0].at)), element("span", tone, text));
    button.addEventListener("click", () => { view.moment = view.moment === i ? null : i; draw(); });
    const row = element("li");
    row.append(button);
    return row;
  });
  $("history").replaceChildren(...rows.reverse()); // The newest is on top.
  if (focused !== undefined) $("history").querySelector(`[data-index="${focused}"]`)?.focus();
}

function element(name, className = "", text = "") {
  const node = document.createElement(name);
  if (className) node.className = className;
  node.textContent = text;
  return node;
}

function drawProcesses() {
  const s = view.state;
  const card = (name, state, text) => {
    const li = element("li", state);
    li.append(element("b", "", name), document.createTextNode(text));
    return li;
  };
  const holds = {};
  for (const run of s.runs) for (const [id, task] of Object.entries(last(run.states))) if (task.status === "running") holds[task.worker] = id;
  const workers = s.workers.map((w) => card(w.name, w.state,
    { running: holds[w.name] ? `does ${holds[w.name]}` : "waits for a task", frozen: "frozen (SIGSTOP)", killed: "killed (SIGKILL)" }[w.state]));
  $("processes").replaceChildren(card("server", s.server_up ? "running" : "killed", s.server_up ? "gives out tasks" : "killed (SIGKILL)"), ...workers);
}

let drawnOutside = "";
function drawOutside() {
  const id = shownRun()?.id;
  const bank = view.state.bank.filter((e) => e.key.startsWith(`${id}/`));
  const refusals = view.state.refusals.filter((r) => r.lease.run === id);
  const key = `${id}/${bank.length}/${refusals.length}`;
  if (key === drawnOutside) return;
  drawnOutside = key;
  const requests = bank.filter((e) => e.what === "payment");
  const made = requests.filter((e) => !e.repeated).length;
  const plural = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;
  setText("bank-text", `This order: ${plural(requests.length, "payment request")}, ${plural(made, "payment")}. Both services are pretend. No money moves.`);
  $("bank").replaceChildren(...bank.toReversed().map((e) => {
    const row = element("tr");
    const result = e.what === "letter" ? `Letter ${e.receipt} sent. It has no key.`
      : e.repeated ? `Known key. No new payment, receipt ${e.receipt} again.` : `Paid, receipt ${e.receipt}`;
    row.append(element("td", "", e.worker), element("td", "", `attempt ${e.attempt}`), element("td", "key", e.key),
      element("td", e.repeated ? "result good" : "result", result));
    return row;
  }));
  if (!bank.length) {
    const cell = element("td", "result", "Nothing yet.");
    cell.colSpan = 4;
    const row = element("tr");
    row.append(cell);
    $("bank").replaceChildren(row);
  }
  const what = { extend: "extend the lease", complete: "report a result", fail: "report an error" };
  $("refusals").replaceChildren(...refusals.toReversed().map((r) => element("li", "bad",
    `✗ ${r.worker} wanted to ${what[r.action]} for ${r.lease.task} with token ${r.lease.token}. That token is out of date.`)));
  if (!refusals.length) $("refusals").replaceChildren(element("li", "soft", "None for this order."));
}

// ---- Free controls ----

let drawnControls = "";
function drawControls() {
  const s = view.state, key = JSON.stringify([s.workers.map((w) => w.state), s.server_up, s.busy]);
  if (key === drawnControls) return;
  drawnControls = key;
  $("worker-controls").replaceChildren(...s.workers.flatMap((w) => {
    const choices = { running: [["kill", "Kill"], ["freeze", "Freeze"]], frozen: [["kill", "Kill"], ["thaw", "Wake up"]], killed: [["start-worker", "Start"]] }[w.state];
    return choices.map(([action, label]) => {
      const button = element("button", "", `${label} ${w.name}`);
      button.type = "button";
      button.dataset.act = action;
      button.dataset.target = w.name;
      return button;
    });
  }));
  for (const button of document.querySelectorAll("[data-act]")) {
    const act = button.dataset.act;
    button.disabled = REPLAY || s.busy || (act === "start-server" ? s.server_up : !s.server_up && ["order-1", "order-2", "cancel", "kill-server"].includes(act));
  }
}

async function control(event) {
  const button = event.target.closest("[data-act]");
  if (!button || button.disabled) return;
  const { act, target } = button.dataset;
  try {
    if (act.startsWith("order")) view.run = view.moment = null;
    const known = new Set(view.state.runs.map((r) => r.id));
    await view.source.act(act, act === "cancel" ? shownRun()?.id ?? "" : target);
    if (act.startsWith("order")) view.run = await newRun(known);
    showError("");
  } catch (error) {
    showError(`That did not work: ${error.message}`);
  }
}

// ---- The numbers ----

const count = (n) => Math.round(n).toLocaleString("en-US");

async function drawFacts() {
  const [sim, mutation, bench] = await Promise.all(["sim", "mutation", "bench"].map((n) => getJSON(`results/${n}.json`)));
  const found = mutation.mutants.filter((m) => m.caught_by_simulator || m.caught_by_unit_tests).length;
  const middle = (list) => [...list].sort((a, b) => a - b)[Math.floor(list.length / 2)];
  const speed = (setup) => middle(bench.throughput.filter((t) => t.setup === setup.name && t.workers === 8).map((t) => t.per_second));
  const facts = [
    [count(sim.random.runs), `simulated runs with random faults. ${sim.random.failures.length} broke a rule`],
    [count(sim.boundary.runs), `simulated runs in which the server dies at one exact write or commit. ${sim.boundary.failures.length} broke a rule`],
    [`${found} of ${mutation.mutants.length}`, "deliberate bugs found. The unchanged code passed the same checks first"],
    [`${count(speed(last(bench.setups)))} tasks/s`, `with 8 workers that do nothing, on one Mac. A plain runner in memory: ${count(speed(bench.setups[0]))}. It forgets everything when it dies`],
  ];
  $("facts").replaceChildren(...facts.map(([number, text]) => {
    const box = element("div");
    box.append(element("dt", "", number), element("dd", "", text));
    return box;
  }));
  $("bugs").replaceChildren(...mutation.mutants.map((m) => {
    const row = element("tr");
    row.append(element("td", "", m.name), element("td", "", m.caught_by_simulator ? "✓ found" : "not found"), element("td", "", m.caught_by_unit_tests ? "✓ found" : "not found"));
    return row;
  }));
}

// ---- Drawing and polling ----

function showError(text) {
  $("error").hidden = !text;
  setText("error", text);
}

function draw() {
  drawGuide();
  drawBoard();
  drawProcesses();
  drawOutside();
  drawControls();
}

async function refresh() {
  view.state = await view.source.state();
  draw();
}

let unreachable = false;
async function poll() {
  try {
    await refresh();
    if (view.state.problem) showError(view.state.problem);
    if (unreachable) showError("");
    unreachable = false;
  } catch (error) {
    unreachable = true;
    showError("The demo program does not answer. Start it again with: make demo");
    console.warn(error);
  }
  setTimeout(poll, POLL_MS);
}

async function begin() {
  try {
    view.source = REPLAY ? await replay() : live();
    if (REPLAY) {
      const { date, commit } = view.source.recorded;
      $("replay-notice").textContent = `Recorded on ${date.slice(0, 10)} at commit ${commit}. This page replays saved data. Nothing is running behind it.`;
      $("replay-notice").hidden = false;
      setText("try-text", "These buttons work only in the live demo. Start it with: make demo");
    }
    await drawFacts();
    view.busy = false;
    await refresh();
  } catch (error) {
    setText("step-title", "The page could not load");
    setText("step-text", "Load it again. If that does not help, start the demo with: make demo");
    showError(error.message);
    return;
  }
  $("next").addEventListener("click", next);
  $("back").addEventListener("click", back);
  $("run").addEventListener("change", (e) => { view.run = e.target.value; view.moment = null; draw(); });
  $("now").addEventListener("click", () => { view.moment = null; draw(); $("history").focus(); });
  document.addEventListener("click", control);
  addEventListener("resize", draw);
  document.body.dataset.ready = "yes";
  setTimeout(poll, POLL_MS);
}

begin();
