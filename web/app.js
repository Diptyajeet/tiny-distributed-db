// Draws the state that the Go simulator reports, and passes clicks back to it.
// There is no database logic here: see internal/demo and internal/sim.
"use strict";

const $ = (id) => document.getElementById(id);
const el = (tag, cls, text) => {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined) e.textContent = text;
  return e;
};
const svg = (tag, attrs, parent) => {
  const e = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  if (parent) parent.append(e);
  return e;
};
const calm = matchMedia("(prefers-reduced-motion: reduce)");
const COLUMNS = 12;
let state, paused = false, broken = false, lastFrame = 0;

function fail(message) {
  broken = true;
  $("loading").hidden = false;
  $("loading").className = "error-box";
  $("loading").textContent = message;
}
// call runs a simulator function and shows any error it returns.
function call(name, arg) {
  if (broken) return;
  const err = window.tinydb[name](arg);
  if (err) fail(`The simulation stopped: ${err}. Reload the page to start again.`);
}
function act(kind, more) {
  call("act", JSON.stringify({ kind, ...more }));
  draw();
}

// ---- Network picture ----
const at = (id) => {
  const a = -Math.PI / 2 + (id - 1) * 2 * Math.PI / 5;
  return [200 + 130 * Math.cos(a), 168 + 118 * Math.sin(a)];
};
const links = [], bodies = [], dots = new Map();
let dotLayer;
function buildNetwork() {
  const root = $("net");
  for (let a = 1; a <= 5; a++) for (let b = a + 1; b <= 5; b++) {
    const [x1, y1] = at(a), [x2, y2] = at(b);
    links.push({ a, b, e: svg("line", { x1, y1, x2, y2, class: "link" }, root) });
  }
  dotLayer = svg("g", {}, root);
  for (let id = 1; id <= 5; id++) {
    const [x, y] = at(id), g = svg("g", {}, root);
    svg("circle", { cx: x, cy: y, r: 31, class: "ring" }, g);
    svg("circle", { cx: x, cy: y, r: 26, class: "body" }, g);
    svg("text", { x, y: y + 7, class: "id" }, g).textContent = id;
    bodies.push({ g, label: svg("text", { x, y: y + 45 }, g) });
  }
}
const colour = { PreVote: "vote", Vote: "vote", Append: "append", Heartbeat: "beat", Snapshot: "snapshot" };
function drawNetwork() {
  state.nodes.forEach((n, i) => {
    const { g, label } = bodies[i];
    const cls = n.role + (n.south ? " south" : "");
    if (g.getAttribute("class") !== cls) g.setAttribute("class", cls);
    const text = n.role + (state.split ? (n.south ? ", south" : ", north") : "");
    if (label.textContent !== text) label.textContent = text;
  });
  for (const { a, b, e } of links) {
    e.classList.toggle("cut", state.nodes[a - 1].south !== state.nodes[b - 1].south);
  }
  const seen = new Set();
  const place = (id, tag, cls, from, to, f) => {
    seen.add(id);
    let e = dots.get(id);
    if (!e) dots.set(id, e = svg(tag, { class: cls }, dotLayer));
    const [x1, y1] = at(from), [x2, y2] = at(to);
    // Keep to the right, so that requests and replies do not overlap.
    const len = Math.hypot(x2 - x1, y2 - y1), ox = -(y2 - y1) / len * 5, oy = (x2 - x1) / len * 5;
    e.setAttribute("transform", `translate(${x1 + (x2 - x1) * f + ox} ${y1 + (y2 - y1) * f + oy})`);
    return e;
  };
  for (const m of state.messages) {
    const f = calm.matches ? 0.5 : (state.now - m.sent) / (m.arrives - m.sent);
    const kind = colour[m.type.replace("Resp", "")] || "beat";
    place(m.id, "circle", "msg " + kind, m.from, m.to, f).setAttribute("r", m.type.endsWith("Resp") ? 3.5 : m.entries || kind !== "append" ? 6 : 4.5);
  }
  for (const l of state.lost) place(l.id, "text", "lost", l.from, l.to, 0.5).textContent = "✕";
  for (const [id, e] of dots) if (!seen.has(id)) { e.remove(); dots.delete(id); }
}

// ---- Nodes and logs ----
const rows = [];
function buildNodes() {
  for (let id = 1; id <= 5; id++) {
    const row = el("div", "node"), top = el("div", "top"), who = el("span", "who"), facts = el("span", "facts");
    const kill = el("button"), side = el("button"), cells = el("div", "cells");
    kill.type = side.type = "button";
    kill.onclick = () => act(state.nodes[id - 1].up ? "kill" : "restart", { node: id });
    side.onclick = () => act("side", { node: id });
    for (let i = 0; i < COLUMNS; i++) cells.append(el("div"));
    top.append(who, facts, side, kill);
    row.append(top, cells);
    $("nodes").append(row);
    rows.push({ who, facts, kill, side, cells, shown: "" });
  }
}
const letter = { election: "E", session: "S", write: "W", probe: "P", cleanup: "C" };
function drawNodes() {
  const newest = Math.max(COLUMNS, ...state.nodes.map((n) => n.last));
  state.nodes.forEach((n, i) => {
    const r = rows[i], shown = JSON.stringify([n, newest]);
    if (r.shown === shown) return;
    r.shown = shown;
    r.who.textContent = `Node ${n.id}: ${n.role}`;
    r.who.className = "who role-" + n.role;
    r.facts.textContent = n.up ? `term ${n.term}, log ${n.last}, committed ${n.commit}` : "no power, disk kept";
    r.kill.textContent = n.up ? "Kill" : "Restart";
    r.kill.setAttribute("aria-label", `${r.kill.textContent} node ${n.id}`);
    r.side.textContent = n.south ? "Move north" : "Move south";
    r.side.setAttribute("aria-label", `Move node ${n.id} to the ${n.south ? "north" : "south"} side of the network`);
    const log = new Map(n.log.map((e) => [e.index, e]));
    [...r.cells.children].forEach((c, k) => {
      const e = log.get(newest - COLUMNS + 1 + k);
      c.replaceChildren();
      if (!e) {
        c.className = "cell empty";
        c.removeAttribute("title");
        return;
      }
      c.className = `cell ${e.committed ? "on" : "off"} c${e.term % 6}`;
      c.title = `Entry ${e.index}, term ${e.term}: ${e.kind}, ${e.committed ? "committed" : "not committed yet"}`;
      c.append(letter[e.kind] || "?", el("small", "", e.index));
    });
  });
}

let newestEvent = 0;
function drawEvents() {
  const list = $("events");
  const fresh = state.events.filter((e) => e.id > newestEvent);
  if (!fresh.length) return;
  for (const e of fresh) {
    const li = el("li");
    li.append(el("time", "", (e.at / 1000).toFixed(2) + "s"), e.text);
    list.prepend(li);
  }
  while (list.children.length > 60) list.lastChild.remove();
  newestEvent = fresh[fresh.length - 1].id;
}

// ---- SQL ----
const examples = {
  "Create a table": "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);",
  "Add rows": "INSERT INTO users VALUES (1, 'Ada'), (2, 'Grace');",
  "Read rows": "SELECT * FROM users ORDER BY id;",
  "Transaction": "BEGIN;\nUPDATE users SET name = 'Alan' WHERE id = 1;\nCOMMIT;",
  "Query plan": "EXPLAIN SELECT * FROM users WHERE id = 1;",
};
const panes = {};
function buildSessions() {
  for (const name of ["A", "B"]) {
    const box = el("form", "session"), h = el("h3", "", "Session " + name), info = el("span");
    const lines = el("div", "lines"), text = el("textarea"), row = el("div", "row"), run = el("button", "primary", "Run"), pick = el("select");
    h.append(info);
    lines.tabIndex = 0;
    lines.setAttribute("role", "log");
    lines.setAttribute("aria-label", `Results of session ${name}`);
    text.setAttribute("aria-label", `SQL for session ${name}`);
    text.spellcheck = false;
    text.value = name === "A" ? examples["Create a table"] : examples["Read rows"];
    text.onkeydown = (e) => {
      if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); box.requestSubmit(); }
    };
    pick.setAttribute("aria-label", `Example statements for session ${name}`);
    pick.append(new Option("Examples…", ""));
    for (const k in examples) pick.append(new Option(k));
    pick.onchange = () => { if (pick.value) text.value = examples[pick.value]; pick.value = ""; };
    box.onsubmit = (e) => { e.preventDefault(); act("sql", { who: name, text: text.value }); };
    row.append(run, pick, el("span", "hint", "Ctrl+Enter runs it"));
    box.append(h, lines, text, row);
    $("sessions").append(box);
    panes[name] = { info, lines, shown: "", ids: new Map() };
  }
}
function drawSessions() {
  for (const s of state.sessions) {
    const p = panes[s.name], shown = JSON.stringify(s);
    if (p.shown === shown) continue;
    p.shown = shown;
    p.info.textContent = `talks to node ${s.node}` + (s.open ? ", transaction open" : "");
    const keep = new Set(s.lines.map((l) => l.id));
    for (const [id, x] of p.ids) if (!keep.has(id)) { x.box.remove(); p.ids.delete(id); }
    for (const l of s.lines) {
      let x = p.ids.get(l.id);
      if (!x) {
        x = { box: el("div"), out: el("pre") };
        x.box.append(el("pre", "q", "> " + l.sql), x.out);
        p.lines.append(x.box);
        p.ids.set(l.id, x);
      }
      let text = l.out;
      if (l.state === "running") text = l.tries ? `trying again (${l.tries} failed): ${l.why}` : "running…";
      if (l.state === "waiting") text = "waiting";
      if (l.state === "ok" && l.tries) text = text.trimEnd() + `\n(succeeded after ${l.tries} failed ${l.tries === 1 ? "attempt" : "attempts"})`;
      const cls = l.state + (l.state === "ok" && l.out.includes("-+-") ? " table" : "");
      if (x.out.textContent !== text || x.out.className !== cls) {
        x.out.textContent = text;
        x.out.className = cls;
        p.lines.scrollTop = p.lines.scrollHeight;
      }
    }
  }
}

// ---- Tours and controls ----
function drawGuide() {
  const g = state.guide;
  $("guide").hidden = !g;
  for (const b of document.querySelectorAll("[data-tour]")) b.setAttribute("aria-pressed", String(!!g && g.name === b.dataset.tour));
  if (!g) return;
  const set = (id, text) => { if ($(id).textContent !== text) $(id).textContent = text; };
  set("guide-title", `${g.title}: step ${g.step} of ${g.steps}`);
  set("guide-text", g.text);
  set("guide-then", g.then);
  const last = g.step === g.steps;
  $("next").hidden = last && g.ready;
  $("next").disabled = !g.ready;
  set("next", g.ready ? "Next" : paused ? "Paused" : "Working…");
}
function draw() {
  if (broken) return;
  state = JSON.parse(window.tinydb.state());
  drawNetwork();
  drawNodes();
  drawEvents();
  drawSessions();
  drawGuide();
  $("clock").textContent = (state.replaying ? "replaying, " : "") + (state.now / 1000).toFixed(3) + " s";
  $("heal").disabled = !state.split;
}
function setPaused(p) {
  paused = p;
  $("pause").textContent = p ? "Resume" : "Pause";
  $("step").disabled = !p;
}
function fresh() {
  newestEvent = 0;
  $("events").replaceChildren();
  // A new run numbers its lines from the start, so old ones must not be reused.
  for (const p of Object.values(panes)) {
    p.lines.replaceChildren();
    p.ids.clear();
    p.shown = "";
  }
}
function frame(t) {
  if (broken) return;
  const dt = Math.min(t - lastFrame, 100); // do not leap after the tab was hidden
  lastFrame = t;
  if (!paused && dt > 0) {
    call("advance", dt * Number($("speed").value));
    draw();
  }
  requestAnimationFrame(frame);
}
function start(seed) {
  $("seed").value = seed;
  history.replaceState(null, "", "#seed=" + seed);
  fresh();
  call("reset", seed);
  draw();
}

// Go calls this while it starts, so leave its call stack before using it.
window.tinydbReady = () => setTimeout(ready);
function ready() {
  buildNetwork();
  buildNodes();
  buildSessions();
  $("loading").hidden = true;
  $("app").hidden = false;
  setPaused(false);
  $("pause").onclick = () => { setPaused(!paused); draw(); };
  $("step").onclick = () => { call("step"); draw(); };
  $("split").onclick = () => act("split");
  $("heal").onclick = () => act("heal");
  $("next").onclick = () => act("next");
  $("replay").onclick = () => { fresh(); call("replay"); setPaused(false); draw(); };
  $("seed-form").onsubmit = (e) => { e.preventDefault(); start(Number($("seed").value)); };
  for (const b of document.querySelectorAll("[data-tour]")) {
    b.onclick = () => { fresh(); setPaused(false); act("scenario", { text: b.dataset.tour }); };
  }
  const m = /seed=(\d{1,15})/.exec(location.hash);
  start(m ? Number(m[1]) : 1 + Math.floor(Math.random() * 99999));
  requestAnimationFrame((t) => { lastFrame = t; frame(t); });
}

(async () => {
  try {
    const go = new Go();
    const response = await fetch("tinydb.wasm");
    if (!response.ok) throw new Error(`tinydb.wasm: HTTP ${response.status}`);
    const { instance } = await WebAssembly.instantiate(await response.arrayBuffer(), go.importObject);
    go.run(instance).then(() => fail("The simulation stopped. Reload the page to start again."));
  } catch (err) {
    fail("The demo could not start: " + err.message);
  }
})();
