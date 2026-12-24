// Draws the graph of one order at one moment. The width of the page decides the direction.
const NS = "http://www.w3.org/2000/svg";
const NODE_H = 66;

function make(name, attributes, text) {
  const node = document.createElementNS(NS, name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

// depth is the longest way from a task without needs.
function depths(tasks) {
  const depth = {};
  const of = (id) => depth[id] ??= Math.max(0, ...tasks.find((t) => t.id === id).needs.map((n) => of(n) + 1));
  tasks.forEach((t) => of(t.id));
  return depth;
}

function layout(tasks, width) {
  const depth = depths(tasks);
  const layers = [];
  for (const t of tasks) (layers[depth[t.id]] ??= []).push(t.id);
  const widest = Math.max(...layers.map((l) => l.length));
  const across = width >= 620;
  const place = {};
  if (across) {
    const gap = 30, w = (width - 4 - gap * (layers.length - 1)) / layers.length;
    const height = widest * (NODE_H + 18) - 14;
    layers.forEach((layer, i) => layer.forEach((id, j) => {
      const top = (height - layer.length * (NODE_H + 18) + 18) / 2;
      place[id] = { x: 2 + i * (w + gap), y: top + j * (NODE_H + 18), w };
    }));
    return { place, height, across };
  }
  const gap = 10;
  layers.forEach((layer, i) => layer.forEach((id, j) => {
    const w = layer.length === 1 ? Math.min(200, width - 4) : (width - 4 - gap * (layer.length - 1)) / layer.length;
    const left = (width - layer.length * w - gap * (layer.length - 1)) / 2;
    place[id] = { x: left + j * (w + gap), y: 2 + i * (NODE_H + 22), w };
  }));
  return { place, height: layers.length * (NODE_H + 22) - 18, across };
}

function edge(from, to, across, open) {
  const a = across ? [from.x + from.w, from.y + NODE_H / 2] : [from.x + from.w / 2, from.y + NODE_H];
  const b = across ? [to.x, to.y + NODE_H / 2] : [to.x + to.w / 2, to.y];
  const middle = across ? (a[0] + b[0]) / 2 : (a[1] + b[1]) / 2;
  const d = across ? `M${a} C${middle},${a[1]} ${middle},${b[1]} ${b}` : `M${a} C${a[0]},${middle} ${b[0]},${middle} ${b}`;
  return make("path", { d, class: open ? "edge open" : "edge" });
}

// describe returns the two lines below the name.
function describe(task, now, max) {
  const attempt = task.attempt > 1 ? `attempt ${task.attempt} of ${max}` : "";
  switch (task.status) {
    case "waiting": return ["waits", ""];
    case "ready": {
      const wait = task.ready_at - now;
      return [wait > 0 ? `retry in ${(wait / 1000).toFixed(1)} s` : "ready", task.attempt ? `attempt ${task.attempt} failed` : ""];
    }
    case "running": return [`${task.worker}, token ${task.token}`, attempt];
    case "done": return [`✓ done by ${task.worker}`, attempt];
    case "failed": return ["✗ failed", attempt];
    default: return ["cancelled", ""];
  }
}

// drawGraph shows tasks in the given states. now is null for a moment in the past: a lease
// that has ended long ago has no useful countdown.
export function drawGraph(target, tasks, states, now, leaseMs) {
  const width = Math.max(280, Math.floor(target.clientWidth));
  const { place, height, across } = layout(tasks, width);
  const svg = make("svg", { viewBox: `0 0 ${width} ${height}`, role: "img" });
  const words = tasks.map((t) => `${t.id}: ${describe(states[t.id], now ?? 0, t.max_attempts)[0]}`);
  svg.append(make("title", {}, `Tasks. ${words.join("; ")}`));
  for (const t of tasks) for (const n of t.needs) svg.append(edge(place[n], place[t.id], across, states[n].status === "done"));
  for (const t of tasks) {
    const state = states[t.id], { x, y, w } = place[t.id];
    const group = make("g", { class: `node ${state.status}`, transform: `translate(${x},${y})` });
    group.append(make("rect", { class: "box", width: w, height: NODE_H, rx: 7 }));
    const [first, second] = describe(state, now ?? Infinity, t.max_attempts);
    group.append(make("text", { class: "name", x: 9, y: 19 }, t.id), make("text", { x: 9, y: 36 }, first));
    if (state.status === "running" && now !== null) {
      const left = Math.max(0, state.lease_until - now);
      const share = Math.min(1, left / leaseMs);
      const label = `lease ${(left / 1000).toFixed(1)} s`;
      group.append(make("text", { x: 9, y: 51 }, second ? `${second}, ${label}` : label),
        make("rect", { class: "lease-track", x: 9, y: 56, width: w - 18, height: 4, rx: 2 }),
        make("rect", { class: "lease", x: 9, y: 56, width: (w - 18) * share, height: 4, rx: 2 }));
    } else if (second) {
      group.append(make("text", { x: 9, y: 53 }, second));
    }
    svg.append(group);
  }
  target.replaceChildren(svg);
}
