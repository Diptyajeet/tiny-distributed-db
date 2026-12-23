// Plays the demo in a headless Chrome or Edge and fails on any console error.
// It needs Node 22 or later and no packages. Run "make demo" first, then:
//   node test/browser/demo.mjs [url]
// Without a URL it serves web/ under /tiny-distributed-db/, as Pages does.
// Set BROWSER to the browser's path if it is not found, and SHOTS to a folder
// to keep screenshots.
import { spawn } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";

const base = "/tiny-distributed-db/";
const root = path.resolve(import.meta.dirname, "../../web");
const types = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".wasm": "application/wasm" };
const server = http.createServer((req, res) => {
  const p = new URL(req.url, "http://x").pathname;
  const file = path.join(root, p.slice(base.length) || "index.html");
  if (!p.startsWith(base) || !file.startsWith(root) || !existsSync(file)) return res.writeHead(404).end();
  res.writeHead(200, { "content-type": types[path.extname(file)] ?? "text/plain" }).end(readFileSync(file));
});
await new Promise((ok) => server.listen(0, "127.0.0.1", ok));
const url = process.argv[2] ?? `http://127.0.0.1:${server.address().port}${base}`;

const browser = [process.env.BROWSER, "/usr/bin/google-chrome", "/usr/bin/chromium", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "C:/Program Files/Google/Chrome/Application/chrome.exe", "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"].find((p) => p && existsSync(p));
if (!browser) throw new Error("no Chrome or Edge found: set BROWSER");
const profile = mkdtempSync(path.join(tmpdir(), "tinydb-browser-"));
const proc = spawn(browser, ["--headless=new", "--remote-debugging-port=0", `--user-data-dir=${profile}`, "--no-first-run", "--disable-gpu", "about:blank"], { stdio: ["ignore", "ignore", "pipe"] });
const endpoint = await new Promise((ok, bad) => {
  let text = "";
  proc.stderr.on("data", (b) => { text += b; const m = /ws:\/\/\S+/.exec(text); if (m) ok(m[0]); });
  proc.on("exit", () => bad(new Error("browser exited: " + text)));
});

const problems = [];
const check = (ok, what) => { console.log(`${ok ? "ok  " : "FAIL"}  ${what}`); if (!ok) problems.push(what); };

const ws = new WebSocket(endpoint);
await new Promise((ok) => ws.addEventListener("open", ok));
let nextID = 0;
const waiting = new Map();
let session;
const cdp = (method, params = {}) => new Promise((ok, bad) => {
  waiting.set(++nextID, { ok, bad });
  ws.send(JSON.stringify({ id: nextID, method, params, sessionId: session }));
});
ws.addEventListener("message", ({ data }) => {
  const m = JSON.parse(data);
  if (m.id) {
    const w = waiting.get(m.id);
    waiting.delete(m.id);
    m.error ? w.bad(new Error(m.error.message)) : w.ok(m.result);
  } else if (m.method === "Runtime.exceptionThrown") {
    problems.push("exception: " + JSON.stringify(m.params.exceptionDetails).slice(0, 400));
  } else if (m.method === "Runtime.consoleAPICalled") {
    problems.push(`console.${m.params.type}: ` + m.params.args.map((a) => a.value ?? a.description).join(" "));
  } else if (m.method === "Log.entryAdded" && m.params.entry.level === "error") {
    problems.push("log: " + m.params.entry.text + " " + (m.params.entry.url ?? ""));
  }
});
const { targetId } = await cdp("Target.createTarget", { url: "about:blank" });
session = (await cdp("Target.attachToTarget", { targetId, flatten: true })).sessionId;
for (const d of ["Page", "Runtime", "Log"]) await cdp(d + ".enable");

const js = async (expression) => {
  const r = await cdp("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true });
  if (r.exceptionDetails) throw new Error(expression + ": " + r.exceptionDetails.exception?.description);
  return r.result.value;
};
const until = async (what, expression, limit = 60000) => {
  for (const end = Date.now() + limit; Date.now() < end; await new Promise((ok) => setTimeout(ok, 50))) if (await js(expression)) return true;
  throw new Error("timed out waiting for " + what);
};
const shot = async (name) => {
  if (!process.env.SHOTS) return;
  const { data } = await cdp("Page.captureScreenshot", { captureBeyondViewport: true, clip: { x: 0, y: 0, scale: 1, ...(await js("({width: innerWidth, height: document.documentElement.scrollHeight})")) } });
  writeFileSync(path.join(process.env.SHOTS, name + ".png"), Buffer.from(data, "base64"));
};
const size = (width, height, mobile = false) => cdp("Emulation.setDeviceMetricsOverride", { width, height, deviceScaleFactor: 1, mobile });
const key = async (k, code = k, text) => {
  const p = { key: k, code, windowsVirtualKeyCode: { Tab: 9, Enter: 13, " ": 32 }[k], text };
  await cdp("Input.dispatchKeyEvent", { type: "keyDown", ...p });
  await cdp("Input.dispatchKeyEvent", { type: "keyUp", ...p });
};
const open = async (hash) => {
  await cdp("Page.navigate", { url: "about:blank" });
  await cdp("Page.navigate", { url: url + hash });
  await until("the simulator", `!!globalThis.document?.querySelector("#app:not([hidden])")`);
};
const click = (selector) => js(`document.querySelector(${JSON.stringify(selector)}).click()`);
const text = (selector) => js(`document.querySelector(${JSON.stringify(selector)}).innerText`);
const table = (pane) => js(`[...document.querySelectorAll(".session:nth-child(${pane}) .lines > div")].at(-1).lastChild.textContent`);

try {
  await size(1280, 900);
  await open("#seed=5");
  await until("a leader", `document.querySelectorAll("#net .leader").length === 1`);
  check(true, "five nodes elect a leader");
  await js(`speed.value = "0.8"`);

  // Tours run through their own buttons, as a visitor would use them.
  const tour = async (name) => {
    await click(`[data-tour=${name}]`);
    for (let step = 1; ; step++) {
      await until(`${name} step ${step}`, `document.querySelector("#guide-title").textContent.includes("step ${step} of") && document.querySelector("#guide-then").textContent !== ""`);
      if (step === 2) await shot(name);
      if (await js(`next.hidden`)) return step;
      await click("#next");
    }
  };
  let steps = await tour("crash");
  check(/1 +\| before the crash\s+2 +\| during the crash\s+\(2 rows\)/.test(await table(2)), `leader crash: ${steps} steps, no write lost or doubled`);
  steps = await tour("split");
  check(/\(3 rows\)/.test(await table(2)) && (await text(".session:nth-child(2) .lines")).includes("not the leader"), `network split: ${steps} steps, the minority refused and all logs agree`);
  const linesA = await text(".session:nth-child(1) .lines");
  check(linesA.includes("before the split") && !linesA.includes("before the crash"), "a new tour starts with clean sessions");
  steps = await tour("conflict");
  check((await text(".session:nth-child(2) .lines")).includes("conflict"), `write conflict: ${steps} steps, the second commit was rejected`);

  // Free play, using only the keyboard for the SQL.
  await open("#seed=42");
  await js(`speed.value = "0.8"; document.querySelector(".session textarea").focus()`);
  await key("Tab");
  check(await js(`document.activeElement.textContent === "Run"`), "Tab moves from the SQL box to Run");
  await key("Enter", "Enter", "\r");
  await until("CREATE TABLE", `document.querySelector(".session .lines").textContent.includes("table created")`);
  check(true, "a statement runs from the keyboard");
  await click("#pause");
  const before = await text("#clock");
  await click("#step");
  check((await text("#clock")) !== before, "Step moves a paused clock");
  await click("#pause");
  await click("#split");
  await until("the split", `document.querySelectorAll("#net .link.cut").length === 6`);
  await until("a second leader or a step down", `[...document.querySelectorAll("#events li")].some(e => /term [2-9]/.test(e.textContent))`);
  await click("#heal");
  await click(".node button:last-child");
  check((await text(".node .who")) === "Node 1: down", "a node can be killed");
  await click(".node button:last-child");
  check((await text(".node .who")) !== "Node 1: down", "and restarted");
  await js(`new Promise(ok => setTimeout(ok, 700))`);
  await click("#pause");
  const story = `[...document.querySelectorAll("#events li")].map(e => e.textContent)`;
  const first = await js(story), end = parseFloat(await text("#clock"));
  await click("#replay");
  await until("the replay", `parseFloat(clock.textContent.replace(/^\\D+/, "")) > ${end}`);
  const second = (await js(story)).slice(-first.length);
  check(first.length > 5 && JSON.stringify(first) === JSON.stringify(second), `a replay repeats all ${first.length} events at the same times`);

  await size(360, 740, true);
  await open("#seed=5");
  await js(`speed.value = "0.8"`);
  await tour("crash");
  check(await js(`document.documentElement.scrollWidth <= innerWidth`), "a 360 px phone shows it without sideways scrolling");
  await shot("phone");
} catch (err) {
  problems.push(err.message);
  await shot("failure").catch(() => {});
}
for (const p of problems) console.error("PROBLEM  " + p);
await cdp("Browser.close").catch(() => {});
await new Promise((ok) => (proc.exitCode === null ? proc.on("exit", ok) : ok()));
server.close();
rmSync(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
console.log(problems.length ? "failed" : "passed, with no console errors");
process.exit(problems.length ? 1 : 0);
