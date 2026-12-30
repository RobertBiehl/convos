// Convos Orchestrate: keyboard-first agentic IDE. Preact + htm, no build step.
import { html, render, useState, useEffect, useRef, useLayoutEffect, useMemo } from "/vendor/preact-htm.js";

// ---------------------------------------------------------------- state
const store = (k, v) => { try { if (v === undefined) return JSON.parse(localStorage.getItem("orch." + k)); localStorage.setItem("orch." + k, JSON.stringify(v)); } catch { return null; } };
const S = {
  sessions: [], meta: null, cur: null, detail: {}, sel: {}, collab: null,
  overlay: null, closed: false, order: [], groups: { groups: [], of: {} }, folded: store("folded") || {}, renamingGroup: null, dropGroup: null, settings: {}, dropAt: null, toast: null, pulses: {}, conn: false, askFocus: null, askPick: {}, drafts: {}, attach: {}, drop: false, optimistic: {}, res: {}, shown: {},
  seen: store("seen") || {}, prev: {},
};
let paint = () => {}, followLatest = () => {}, holdDetail = () => {};
// a phone shows one pane at a time: sessions, a session's board, or the detail of a row or the session (its chat). Each step in is a
// history entry, so the back gesture steps out; an overlay (a preview, a dialog) is one too, so back closes it first
const NARROW = matchMedia("(max-width: 860px)"), PARENT = { detail: "board", board: "sessions" };
S.pane = NARROW.matches && history.state?.pane || "sessions";
const set = (patch) => { const had = !!S.overlay; Object.assign(S, typeof patch === "function" ? patch(S) : patch); if (NARROW.matches && had !== !!S.overlay) overlayStep(!had); paint(); };
const step = (state) => history.pushState({ ...state, d: (history.state?.d || 0) + 1 }, "", location.hash);
function overlayStep(open) { if (open) step({ pane: S.pane, ov: 1 }); else if (history.state?.ov) history.back(); }
// one view transition at a time: a step that runs inside another (go() moving to the board) joins it
let moving = null;
const transition = (fn) => { if (moving || !document.startViewTransition) return fn(); moving = document.startViewTransition(() => new Promise((r) => { fn(); setTimeout(r, 30); })); moving.finished.finally(() => { moving = null; delete document.documentElement.dataset.slide; }); return moving.updateCallbackDone.catch(() => {}); };
// panes slide like a native stack: a step in pushes the new pane from the right, a step out slides the pane away to the right
const DEPTH = { sessions: 0, board: 1, detail: 2 };
const slide = (pane, fn) => { document.documentElement.dataset.slide = DEPTH[pane] > DEPTH[S.pane] ? "in" : "out"; transition(fn); };
// heading: the pane a step still in flight lands on, so a second show() to it in the meantime adds no second history entry
let heading = null;
function show(pane) { if (NARROW.matches && pane !== (heading || S.pane)) { heading = pane; slide(pane, () => { heading = null; step({ pane }); S.pane = pane; paint(); }); } }
// the back arrow: the previous entry when we made one, otherwise (a reload deep in the stack) the parent pane in place
function up() { if (history.state?.d > 0) return history.back(); const pane = PARENT[S.pane] || "sessions"; slide(pane, () => { S.pane = pane; history.replaceState({ pane, d: 0 }, "", location.hash); paint(); }); }
// the browser's own back swipe (iOS) already animated the step, so it lands without a second slide
addEventListener("popstate", (e) => { const pane = e.state?.pane || "sessions", land = () => set({ pane, overlay: null }); return NARROW.matches && pane !== S.pane && !e.hasUAVisualTransition ? slide(pane, land) : land(); });
NARROW.addEventListener("change", () => paint());
const keyStack = [];
const useKeys = (fn) => useEffect(() => { keyStack.push(fn); return () => keyStack.splice(keyStack.indexOf(fn), 1); }, [fn]);

const api = {
  async get(p) { const r = await fetch(p); if (r.status === 401) return locked(); const j = await r.json(); if (!r.ok) throw new Error(j.error || r.statusText); return j; },
  async post(p, b) { const r = await fetch(p, { method: "POST", headers: { "Content-Type": "application/json", "X-Orchestrate": "1" }, body: JSON.stringify(b) }); const j = await r.json(); if (!r.ok) throw new Error(j.error || r.statusText); return j; },
};
const viaLan = !["127.0.0.1", "localhost"].includes(location.hostname);
function locked() {
  document.getElementById("app").innerHTML = viaLan
    ? `<div class="empty" style="margin-top:22vh;font-size:15px;line-height:1.8;padding:0 22px"><b style="font-size:17px;color:var(--text)">This device is not paired with Orchestrate</b><br>It was never paired, or it was disconnected. On your computer, switch Orchestrate to <b>LAN</b> in its top bar and scan the QR code it shows.</div>`
    : `<div class="empty" style="margin-top:22vh;font-size:14px;line-height:1.9"><b style="font-size:16px;color:var(--text)">This tab is not signed in to Orchestrate</b><br>Open it with <code>convos orchestrate open</code> in a terminal;<br>it prints and opens a link that signs this browser in.</div>`;
  throw new Error("unauthorized");
}
const toast = (text, err = false) => { const t = { text, err, n: Math.random() }; set({ toast: t }); setTimeout(() => S.toast === t && set({ toast: null }), err ? 6000 : 3200); };
const fail = (e) => toast(e.message || String(e), true);

// ---------------------------------------------------------------- helpers
const STATUS = {
  input: "needs you", working: "working", planned: "planned", blocked: "blocked", failed: "failed", done: "done", skipped: "skipped", idle: "idle", closed: "closed",
};
const ITEM_STATUSES = ["planned", "working", "blocked", "done", "failed", "skipped"];
const BAR = ["done", "working", "input", "blocked", "failed", "planned", "skipped"];
const num = (id) => parseInt(id.slice(1), 10);
const base = (p) => (p || "").split("/").filter(Boolean).pop() || p;
const PROV_NAME = { "claude-code": "Claude Code", codex: "Codex", muse: "Muse", antigravity: "Antigravity" };
const provName = (p) => PROV_NAME[p] || p;
const home = (p) => S.meta && p?.startsWith(S.meta.home) ? "~" + p.slice(S.meta.home.length) : p;
const span = (s) => s < 45 ? "now" : s < 3600 ? `${Math.round(s / 60)}m` : s < 86400 ? `${Math.round(s / 3600)}h` : `${Math.round(s / 86400)}d`;
const ago = (ts) => ts ? span((Date.now() - new Date(ts)) / 1000) : "";
const rel = (s) => s === "now" ? "just now" : `${s} ago`;
// an agent's estimate for an open row: how long is left, or how far past it the row is (the 30 s repaint keeps it current)
function etaOf(it) {
  if (!it.eta || !["planned", "working", "blocked"].includes(it.status)) return null;
  const t = new Date(it.eta), left = (t - Date.now()) / 1000, at = t.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  return { late: left < 0, at, text: left < 0 ? `${span(-left)} past ETA` : `ETA ${at}`, title: left < 0 ? `ETA was ${t.toLocaleString()}` : `ETA ${t.toLocaleString()}, in ${span(left)}` };
}
const Eta = ({ it }) => {
  const e = etaOf(it);
  return html`
    ${it.wake ? html`<span class="eta">${G.clock}${it.wake.at ? "Wake " + new Date(it.wake.at).toLocaleString() : "Waiting for event"}</span>` : null}
    ${it.missed ? html`<span class="eta late" title=${`The session was closed from ${new Date(it.missed.closed).toLocaleString()}, so this follow-up did not run; it never fires late`}>${G.clock}Follow-up due ${new Date(it.missed.at).toLocaleString()} missed while closed</span>` : null}
    ${it.suspended ? (it.suspended.at && new Date(it.suspended.at) <= Date.now()
      ? html`<span class="eta late" title="Suspended when the session closed and not restored before its time">${G.clock}Follow-up ${new Date(it.suspended.at).toLocaleString()} not restored</span>`
      : html`<span class="eta paused" title="Suspended when the session closed: it runs only if you restore it">${G.clock}Follow-up ${it.suspended.at ? new Date(it.suspended.at).toLocaleString() : "on event"} suspended<button class="restore" onClick=${(e) => { e.stopPropagation(); act({ kind: "restore", item: it.id }, `Follow-up on ${it.id} restored`); }}>Restore</button></span>`) : null}
    ${e ? html`<span class="eta ${e.late ? "late" : ""}" title=${e.title}>${G.clock}${e.text}</span>` : null}`;
};
// the provider's usage limit stopped this session's last turn: words wait until a minute after the reset, then go out
const clock = (t) => t.toLocaleString([], t.toDateString() === new Date().toDateString() ? { hour: "2-digit", minute: "2-digit" } : { weekday: "short", hour: "2-digit", minute: "2-digit" });
function limitOf(s) {
  const l = s.limit;
  if (!l) return null;
  const t = l.resets && new Date(l.resets), wait = !!t && t - Date.now() + 60000 > 0, hit = clock(new Date(l.at));
  return { wait, hit, at: t && clock(t), go: t && clock(new Date(+t + 60000)), released: l.released && clock(new Date(l.released)), title: l.text, short: !t ? "Usage limit · no reset time" : wait ? `Usage limit · resets ${clock(t)}` : `Usage limit reset ${clock(new Date(l.released || t))} · not resumed` };
}
// the user knows the usage is back before the notice's time (reset, or bought more): held words go out, stopped sessions carry on.
// Codex says itself when usage is allowed again, and lifts a limit with a reset (CodexReset)
const Lift = ({ s, label, cls = "lift" }) => s.provider === "codex" ? null : html`<button class=${cls} title=${`For when your ${provName(s.provider)} usage is back before this reset (you reset it, or bought more): every session this limit stopped carries on, and held messages go out`} onClick=${(e) => { e.stopPropagation(); act({ kind: "lifted", session: s.id }, s.pending ? "Usage marked as back; held messages go out" : "Usage marked as back; stopped sessions carry on"); }}>${label}</button>`;
// Anthropic's usage report, while Settings > Usage limits is on, lifts a Claude limit by itself once every limit is below 100%
const sooner = (s) => s.provider === "claude-code" && S.settings.usage ? ", or sooner once Anthropic reports it lifted" : "";
// a Codex limit can be lifted early with one of the user's usage-limit resets, which covers the whole Codex account
const OUTCOMES = { reset: "Usage reset", nothingToReset: "Codex says your usage needs no reset right now", noCredit: "No usage-limit resets are left", alreadyRedeemed: "That reset was already used; try again" };
function CodexReset() {
  const [r, setR] = useState(null), [asking, setAsking] = useState(false), [busy, setBusy] = useState(false);
  useEffect(() => { let live = true; api.get("/api/codex/resets").then((v) => live && setR(v), () => live && setR(false)); return () => { live = false; }; }, []);
  if (!r || r.allowed === true) return null;
  if (!r.available) return html`<div class="notice">No usage-limit resets left.</div>`;
  const use = async () => {
    setBusy(true);
    const v = await act({ kind: "codex_reset" });
    setBusy(false);
    setAsking(false);
    if (!v) return;
    toast(OUTCOMES[v.outcome] || v.outcome, v.outcome !== "reset" && v.outcome !== "nothingToReset");
    if (v.outcome !== "reset") setR(await api.get("/api/codex/resets").catch(() => false));
    await loadSessions();
  };
  const n = r.next, until = n?.expiresAt && new Date(n.expiresAt * 1000).toLocaleDateString([], { month: "short", day: "numeric" });
  return asking ? html`<div class="permask"><div>Use one of your ${r.available} Codex usage-limit resets${n?.title ? html` (<b>${n.title}</b>)` : ""}? It lifts the limit for your whole Codex account, and messages held for it go out at once.${until ? ` It uses the reset that expires first, on ${until}.` : ""}</div>
      <div class="btns"><button class="abtn primary" disabled=${busy} onClick=${use}>${busy ? "Resetting…" : "Yes, use a reset"}</button><button class="abtn" disabled=${busy} onClick=${() => setAsking(false)}>Cancel</button></div></div>`
    : html`<div class="btns resetbtn"><button class="abtn" onClick=${() => setAsking(true)}>Use a reset · ${r.available} left</button></div>`;
}
const LimitPill = ({ s }) => { const l = limitOf(s); return l ? html`<span class="pill limit" title=${l.title}>${G.clock}${l.short}${l.wait ? html`<${Lift} s=${s} label="Usage is back" />` : null}</span>` : null; };
const initials = (a) => a === "user" ? "you" : a === "agent" ? "A" : a === "orchestrate" ? "O" : a.slice(0, 2).toUpperCase();
const K = (...keys) => keys.map((k) => html`<kbd>${k}</kbd>`);
const Hot = ({ k, children }) => html`<span class="hot">${[].concat(k).map((x) => html`<kbd>${x}</kbd>`)}${children}</span>`;

const esc = (s) => s.replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const inline = (s) => s.split(/(`[^`\n]+`)/g).map((part, i) => i % 2 ? `<code>${esc(part.slice(1, -1))}</code>` : esc(part)
  .replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>").replace(/(^|[^*\w])\*([^*\n]+)\*(?!\w)/g, "$1<em>$2</em>")
  .replace(/\[([^\]\n]+)\]\((o[0-9a-f]{11}(?::[icqa][1-9]\d*)?|[icqa][1-9]\d*)\)/g, (m, text, ref) => refLink(ref[0] === "o" ? ref.split(":")[0] : S.cur, ref[0] === "o" ? ref.split(":")[1] : ref, text, "ref inl") || text)
  .replace(/\[([^\]\n]+)\]\((https?:\/\/[^)\s]+)\)/g, '<a href="$2" target="_blank" rel="noopener noreferrer">$1</a>')
  .replace(/(^|[\s(])(https?:\/\/[^\s<)]+)/g, '$1<a href="$2" target="_blank" rel="noopener noreferrer">$2</a>')).join("");
function md(src) {
  const out = [], lines = (src || "").replace(/\r/g, "").split("\n");
  let para = [], list = null;
  const flush = () => { if (para.length) out.push(`<p>${inline(para.join("\n")).replace(/\n/g, "<br>")}</p>`); para = []; if (list) out.push(`</${list}>`); list = null; };
  for (let i = 0; i < lines.length; i++) {
    const l = lines[i];
    if (l.startsWith("```")) { flush(); const body = []; while (++i < lines.length && !lines[i].startsWith("```")) body.push(lines[i]); out.push(/^```\s*chart\b/.test(l) ? chart(body, l.slice(3)) : `<pre><code>${esc(body.join("\n"))}</code></pre>`); continue; }
    let m;
    if ((m = l.match(/^(#{1,4})\s+(.*)/))) { flush(); out.push(`<h${m[1].length}>${inline(m[2])}</h${m[1].length}>`); continue; }
    if ((m = l.match(/^\s*([-*]|\d+\.)\s+(.*)/))) { const kind = /\d/.test(m[1]) ? "ol" : "ul"; if (para.length) { const p = para; para = []; out.push(`<p>${inline(p.join("\n"))}</p>`); } if (list !== kind) { if (list) out.push(`</${list}>`); out.push(`<${kind}>`); list = kind; } out.push(`<li>${inline(m[2])}</li>`); continue; }
    if ((m = l.match(/^>\s?(.*)/))) { flush(); out.push(`<blockquote>${inline(m[1])}</blockquote>`); continue; }
    if (/^\s*\|.*\|\s*$/.test(l) && /^\s*\|[\s:|-]+\|\s*$/.test(lines[i + 1] || "")) {
      flush(); const cells = (row) => row.trim().replace(/^\||\|$/g, "").split("|").map((c) => inline(c.trim()));
      const head = cells(l), body = []; i++;
      while (i + 1 < lines.length && /^\s*\|.*\|\s*$/.test(lines[i + 1])) body.push(cells(lines[++i]));
      out.push(`<table><thead><tr>${head.map((c) => `<th>${c}</th>`).join("")}</tr></thead><tbody>${body.map((r) => `<tr>${r.map((c) => `<td>${c}</td>`).join("")}</tr>`).join("")}</tbody></table>`); continue;
    }
    if (!l.trim()) { flush(); continue; }
    if (list) { out.push(`</${list}>`); list = null; }
    para.push(l);
  }
  flush();
  return refs(out.join(""));
}

// ```chart [log] fence: CSV, x in the first column, up to 8 numeric series -> SVG line chart with legend, end labels, hover readout, table view
const CW = 640, CH = 210, fmt = (v) => Math.abs(v) >= 1e5 || (v && Math.abs(v) < 1e-3) ? v.toExponential(1) : +v.toPrecision(4) + "";
function ticks(lo, hi, log) {
  if (log) { const e = []; for (let k = Math.floor(lo); k <= Math.ceil(hi); k++) for (const m of hi - lo < 2.5 ? [1, 2, 5] : [1]) if (k + Math.log10(m) >= lo - 1e-9 && k + Math.log10(m) <= hi + 1e-9) e.push(k + Math.log10(m)); return e.length > 6 ? e.filter((_, i) => i % Math.ceil(e.length / 6) === 0) : e.length ? e : [lo, hi]; }
  const unit = 10 ** Math.floor(Math.log10(hi - lo)), step = [0.1, 0.2, 0.5, 1, 2, 5, 10].map((m) => m * unit).find((st) => (hi - lo) / st <= 6), out = [];
  for (let t = Math.ceil(lo / step) * step; t <= hi + step * 1e-9; t += step) out.push(+t.toPrecision(12));
  return out;
}
function chart(body, info) {
  const rows = body.filter((l) => l.trim()).map((l) => l.split(",").map((c) => c.trim())), raw = `<pre><code>${esc(body.join("\n"))}</code></pre>`;
  if (rows.length < 2 || rows[0].length < 2) return raw;
  const log = /\blog\b/.test(info), [head, ...data] = rows, names = head.slice(1, 9), num = data.every((r) => r[0] !== "" && isFinite(r[0]));
  const val = (c) => c === undefined || c === "" || !isFinite(c) || (log && +c <= 0) ? null : log ? Math.log10(+c) : +c;
  const ys = names.map((_, k) => data.map((r) => val(r[k + 1]))), all = ys.flat().filter((v) => v !== null), X = data.map((r, i) => num ? +r[0] : i);
  if (!all.length) return raw;
  let lo = Math.min(...all), hi = Math.max(...all), x0 = Math.min(...X), x1 = Math.max(...X);
  if (lo === hi) { lo -= 1; hi += 1; }
  const yt = ticks(lo, hi, log), multi = names.length > 1, L = 50, R = CW - (multi && names.length <= 4 ? 96 : 14), T = 8, B = CH - 24;
  const px = (x) => L + (x - x0) / (x1 - x0 || 1) * (R - L), py = (v) => B - (v - lo) / (hi - lo) * (B - T);
  const path = (vs) => vs.map((v, i) => v === null ? "" : `${i && vs[i - 1] !== null ? "L" : "M"}${px(X[i]).toFixed(1)} ${py(v).toFixed(1)}`).join("");
  const xt = num ? ticks(x0, x1, false).map((t) => [px(t), fmt(t)]) : [...new Set([0, ...[1, 2, 3, 4].map((k) => Math.round(k * (data.length - 1) / 5)), data.length - 1])].map((i) => [px(i), data[i][0]]);
  const ends = names.map((n, k) => [n, ys[k].findLast((v) => v !== null), k]).filter(([, v]) => v !== undefined).map(([n, v, k]) => [n, py(v), k]).sort((a, b) => a[1] - b[1]);
  ends.forEach((e, j) => { if (j && e[1] - ends[j - 1][1] < 12) e[1] = ends[j - 1][1] + 12; });
  const svg = `<svg viewBox="0 0 ${CW} ${CH}" role="img" aria-label="${esc(names.join(", "))} by ${esc(head[0])}">`
    + yt.map((t) => `<line class="grid" x1="${L}" x2="${R}" y1="${py(t)}" y2="${py(t)}"/><text class="tick" x="${L - 6}" y="${py(t) + 3.5}" text-anchor="end">${esc(fmt(log ? 10 ** t : t))}</text>`).join("")
    + `<line class="axis" x1="${L}" x2="${R}" y1="${B}" y2="${B}"/>` + xt.map(([x, t]) => `<text class="tick" x="${x}" y="${B + 15}" text-anchor="middle">${esc(String(t))}</text>`).join("")
    + ys.map((vs, k) => `<path class="line" d="${path(vs)}" stroke="var(--series-${k + 1})"/>`).join("")
    + (multi && names.length <= 4 ? ends.map(([n, y]) => `<text class="end" x="${R + 6}" y="${y + 3.5}">${esc(n)}</text>`).join("") : "")
    + `<line class="xh" x1="0" x2="0" y1="${T}" y2="${B}"/>` + names.map((_, k) => `<circle class="dot" r="4" cx="0" cy="0" fill="var(--series-${k + 1})"/>`).join("") + "</svg>";
  const hover = esc(JSON.stringify({ xn: head[0], x: data.map((r) => r[0]), px: X.map(px), s: names.map((n, k) => [n, data.map((r) => r[k + 1] ?? ""), ys[k].map((v) => v === null ? null : py(v))]) }));
  const legend = `<div class="clegend">${names.map((n, k) => `<span>${multi ? `<i style="background:var(--series-${k + 1})"></i>` : ""}${esc(n)}</span>`).join("")}${head.length > 9 ? `<span class="more">+${head.length - 9} more in the table</span>` : ""}${log ? '<span class="more">log scale</span>' : ""}</div>`;
  const table = `<details class="ctable"><summary>Table</summary><table><thead><tr>${head.map((h) => `<th>${esc(h)}</th>`).join("")}</tr></thead><tbody>${data.map((r) => `<tr>${head.map((_, k) => `<td>${esc(r[k] ?? "")}</td>`).join("")}</tr>`).join("")}</tbody></table></details>`;
  return `<div class="chart" data-chart="${hover}">${legend}${svg}<div class="ctip" hidden></div>${table}</div>`;
}
document.addEventListener("pointermove", (e) => {
  const c = e.target.closest?.(".chart svg")?.parentNode;
  document.querySelectorAll(".chart.on").forEach((o) => o !== c && (o.classList.remove("on"), o.querySelector(".ctip").hidden = true));
  if (!c) return;
  const d = c._d ||= JSON.parse(c.dataset.chart), svg = c.querySelector("svg"), r = svg.getBoundingClientRect(), x = (e.clientX - r.left) / r.width * CW;
  const i = d.px.reduce((b, p, j) => Math.abs(p - x) < Math.abs(d.px[b] - x) ? j : b, 0), tip = c.querySelector(".ctip");
  c.classList.add("on");
  svg.querySelector(".xh").setAttribute("transform", `translate(${d.px[i]} 0)`);
  svg.querySelectorAll(".dot").forEach((dot, k) => { const y = d.s[k][2][i]; dot.style.display = y === null ? "none" : ""; if (y !== null) dot.setAttribute("transform", `translate(${d.px[i]} ${y})`); });
  tip.innerHTML = `<b>${esc(d.xn)} ${esc(d.x[i])}</b>` + d.s.map(([n, v], k) => `<div>${d.s.length > 1 ? `<i style="background:var(--series-${k + 1})"></i>` : ""}${esc(n)}<span>${esc(v[i] || "-")}</span></div>`).join("");
  tip.hidden = false;
  const box = c.getBoundingClientRect(), at = r.left - box.left + d.px[i] / CW * r.width, w = tip.offsetWidth;
  tip.style.left = `${at + 14 + w > box.width ? at - 14 - w : at + 14}px`; tip.style.top = `${r.top - box.top + 6}px`;
});

// references: i3 row, a2 result, q1 question, c5 comment, o… session, o…:i3 something in another session. Only ids that exist become links.
const REF = /(^|[^\w/#:.=?&-])(?:(o[0-9a-f]{11})(?::([icqa][1-9]\d*))?|([icqa][1-9]\d*))(?![\w-])/g;
const clip = (t, n = 34) => (t = (t || "").replace(/\s+/g, " ").trim()).length > n ? t.slice(0, n - 1) + "…" : t;
function refTarget(sid, id) {
  const s = S.sessions.find((x) => x.id === sid), d = S.detail[sid];
  if (!s) return null;
  if (!id) return s.title;
  if (!d) return sid === S.cur ? null : `${clip(s.title, 20)} › ${id}`;
  const x = { i: d.items, a: d.attachments, q: d.asks, c: d.comments }[id[0]][id];
  if (!x) return null;
  const label = id[0] === "i" ? x.title : id[0] === "a" ? (x.replaced_by ? `replaced by ${x.replaced_by}: ` : "") + (x.caption || x.name || x.url) : id[0] === "q" ? x.text : `${x.actor === "user" ? "you" : x.actor}: ${x.text}`;
  return (sid === S.cur ? "" : `${s.title} › `) + clip(label, 90);
}
// the pill's own text stays short: the id here, another session by the part of its title before any colon
const refName = (sid, id) => sid === S.cur && id ? id : [clip(S.sessions.find((x) => x.id === sid).title.split(":")[0], 18), id].filter(Boolean).join(" ");
const refLink = (sid, id, text, cls = "ref") => { const label = sid && refTarget(sid, id); return label ? `<a class="${cls}" href="#${sid}" data-ref="${sid}:${id || ""}" title="${esc(label)}">${text ?? esc(refName(sid, id))}</a>` : null; };
function refs(text) {
  let skip = 0;
  return text.split(/(<[^>]+>)/g).map((p) => {
    if (p.startsWith("<")) { if (/^<(a|code|svg)[\s>]/.test(p)) skip++; else if (/^<\/(a|code|svg)>/.test(p)) skip--; return p; }
    return skip ? p : p.replace(REF, (m, pre, sid, sub, local) => { const link = refLink(sid || S.cur, sid ? sub : local); return link ? pre + link : m; });
  }).join("");
}
async function follow(ref) {
  const [sid, id] = ref.split(":");
  if (S.overlay) set({ overlay: null });
  go(sid);
  if (!S.detail[sid]) await loadDetail(sid);
  const d = S.detail[sid], kind = id?.[0];
  if (kind === "q" && !d.asks[id].answer && !d.asks[id].cancelled) return needYou(sid, id);
  if (kind === "a") {
    let a = d.attachments[id];
    while (a.replaced_by) a = d.attachments[a.replaced_by];
    S.sel[sid] = a.target || null;
    S.res[`${sid}:${a.target || ""}`] = resultsFor(d, a.target).findIndex((x) => x.id === a.id || (a.hash && x.hash === a.hash));
    return set({ overlay: { kind: "look" } });
  }
  const x = kind === "i" ? d.items[id] : kind === "c" ? d.comments[id] : kind === "q" ? d.asks[id] : null;
  S.sel[sid] = kind === "i" ? id : x?.target || null;
  if (kind === "i" || kind === "c") show("detail");
  // a comment older than the visible chat is revealed, with everything after it
  if (kind === "c" && x) { const list = commentsFor(d, x.target || null), key = `${sid}:${x.target || ""}`; S.shown[key] = Math.max(S.shown[key] || CHAT_PAGE, list.length - list.findIndex((c) => c.id === id)); }
  paint();
  if (kind === "c") setTimeout(() => { const el = document.querySelector(`.detail [data-c="${id}"]`); if (el) { el.scrollIntoView({ block: "center" }); el.classList.remove("hl"); void el.offsetWidth; el.classList.add("hl"); } }, 120);
}
addEventListener("click", (e) => { const a = e.target.closest?.("a.ref"); if (a) { e.preventDefault(); e.stopPropagation(); follow(a.dataset.ref); } }, true);
const Md =({ text, cls = "" }) => html`<div class="md ${cls}" dangerouslySetInnerHTML=${{ __html: md(text) }} />`;

// ---------------------------------------------------------------- icons
const ICON = {
  planned: html`<circle cx="8" cy="8" r="5.6" fill="none" stroke="currentColor" stroke-width="1.6" stroke-dasharray="2.4 2.1" />`,
  working: html`<circle cx="8" cy="8" r="5.6" fill="none" stroke="currentColor" stroke-opacity=".22" stroke-width="1.9" />`,
  arc: html`<path d="M8 2.4a5.6 5.6 0 0 1 5.6 5.6" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" />`,
  ring: html`<circle cx="8" cy="8" r="6.6" fill="none" stroke="currentColor" stroke-width="1.3" />`,
  input: html`<circle cx="8" cy="8" r="5" fill="currentColor" /><path d="M6.6 6.5a1.45 1.45 0 1 1 2 1.33c-.4.18-.6.45-.6.9" fill="none" stroke="var(--bg)" stroke-width="1.35" stroke-linecap="round" /><circle cx="8" cy="10.75" r=".75" fill="var(--bg)" />`,
  blocked: html`<circle cx="8" cy="8" r="5.6" fill="none" stroke="currentColor" stroke-width="1.8" /><path d="M5.3 8h5.4" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" />`,
  done: html`<path d="M4.4 8.4l2.4 2.4 4.8-5.2" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" />`,
  failed: html`<circle cx="8" cy="8" r="6" fill="currentColor" /><path d="M5.9 5.9l4.2 4.2M10.1 5.9l-4.2 4.2" stroke="var(--bg)" stroke-width="1.6" stroke-linecap="round" />`,
  skipped: html`<circle cx="8" cy="8" r="5.6" fill="none" stroke="currentColor" stroke-width="1.5" /><path d="M5 11l6-6" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" />`,
  idle: html`<circle cx="8" cy="8" r="4.6" fill="none" stroke="currentColor" stroke-width="1.5" />`,
  closed: html`<rect x="3.2" y="3.2" width="9.6" height="9.6" rx="2.6" fill="none" stroke="currentColor" stroke-width="1.5" />`,
};
// status icon. The looping parts (working spinner, needs-you pulse) are their own HTML layers animating only transform and opacity,
// so the compositor runs them; animating SVG shapes or box-shadow repaints on the main thread every frame and makes typing lag
const LOOP = { working: ["spin", "arc"], input: ["pulse", "ring"] };
const SI = ({ s, sm }) => {
  const cls = `si ${sm ? "sm" : ""} ${s} s-${s}`, loop = LOOP[s];
  if (!loop) return html`<svg class=${cls} viewBox="0 0 16 16" aria-label=${STATUS[s]}>${ICON[s] || ICON.idle}</svg>`;
  return html`<span class=${cls} role="img" aria-label=${STATUS[s]}><svg viewBox="0 0 16 16">${ICON[s]}</svg><span class=${loop[0]}><svg viewBox="0 0 16 16">${ICON[loop[1]]}</svg></span></span>`;
};
const Pill = ({ s, lg }) => html`<span class="pill ${lg ? "lg" : ""} s-${s}"><${SI} s=${s} sm=${!lg} />${STATUS[s]}</span>`;
const G = {
  clock: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"><circle cx="8" cy="8" r="5.6"/><path d="M8 5v3.2l2.1 1.4"/></svg>`,
  chat: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4"><path d="M3 3.5h10v7H7l-3 2.5v-2.5H3z" stroke-linejoin="round"/></svg>`,
  clip: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4"><path d="M10.5 5.5l-4.6 4.6a1.4 1.4 0 0 0 2 2l5-5a2.8 2.8 0 0 0-4-4l-5 5a4.2 4.2 0 0 0 6 6l4-4" stroke-linecap="round"/></svg>`,
  tree: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4"><circle cx="4" cy="4" r="1.6"/><circle cx="12" cy="8" r="1.6"/><circle cx="12" cy="13" r="1.6"/><path d="M4 5.6V11a2 2 0 0 0 2 2h4.4M4 8h6.4"/></svg>`,
  file: html`<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M6 3h8l4 4v14H6z" stroke-linejoin="round"/><path d="M14 3v4h4"/></svg>`,
  play: html`<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="11" fill="rgba(8,10,14,.62)"/><path d="M10 8l6 4-6 4z" fill="#fff"/></svg>`,
  archive: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round"><rect x="2" y="2.8" width="12" height="3.2" rx="1"/><path d="M3.2 6v6.4a1 1 0 0 0 1 1h7.6a1 1 0 0 0 1-1V6M6.4 8.8h3.2"/></svg>`,
  unarchive: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round" stroke-linecap="round"><rect x="2" y="2.8" width="12" height="3.2" rx="1"/><path d="M3.2 6v6.4a1 1 0 0 0 1 1h7.6a1 1 0 0 0 1-1V6M8 12V8.2M6.3 9.8L8 8.1l1.7 1.7"/></svg>`,
  page: html`<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 8.5h18M9.5 12.5 7 15l2.5 2.5M14.5 12.5 17 15l-2.5 2.5"/></svg>`,
  pdf: html`<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M6 3h8l4 4v14H6z" stroke-linejoin="round"/><path d="M9 13h6M9 16.5h4"/></svg>`,
  link: html`<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M10 14a4 4 0 0 0 5.7 0l3-3a4 4 0 0 0-5.7-5.7l-1 1M14 10a4 4 0 0 0-5.7 0l-3 3a4 4 0 0 0 5.7 5.7l1-1" stroke-linecap="round"/></svg>`,
  send: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M8 13V3.5M3.8 7.6 8 3.4l4.2 4.2"/></svg>`,
  back: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M10 3 5 8l5 5"/></svg>`,
  more: html`<svg viewBox="0 0 16 16" fill="currentColor"><circle cx="3.2" cy="8" r="1.4"/><circle cx="8" cy="8" r="1.4"/><circle cx="12.8" cy="8" r="1.4"/></svg>`,
  plus: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><path d="M8 3v10M3 8h10"/></svg>`,
  menu: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M2.5 4.5h11M2.5 8h11M2.5 11.5h11"/></svg>`,
  answer: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="8" cy="8" r="6"/><path d="M6.3 6.3a1.8 1.8 0 1 1 2.4 1.7c-.5.2-.7.6-.7 1.1v.3"/><circle cx="8" cy="11.4" r=".5"/></svg>`,
  gauge: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M2.5 11a5.5 5.5 0 1 1 11 0M8 11l2.5-3.5"/></svg>`,
  gear: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="8" cy="8" r="2.2"/><path d="M8 1.8v1.8M8 12.4v1.8M1.8 8h1.8M12.4 8h1.8M3.6 3.6l1.3 1.3M11.1 11.1l1.3 1.3M3.6 12.4l1.3-1.3M11.1 4.9l1.3-1.3"/></svg>`,
  wifi: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M2 6.3a8.5 8.5 0 0 1 12 0M4.2 8.6a5.3 5.3 0 0 1 7.6 0M6.4 10.9a2.2 2.2 0 0 1 3.2 0"/><circle cx="8" cy="13" r=".5"/></svg>`,
  restart: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M12.5 8A4.5 4.5 0 1 1 11 4.6M12.5 2.5v2.8H9.7"/></svg>`,
  stop: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><rect x="4" y="4" width="8" height="8" rx="1.5"/></svg>`,
  play: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M5 3.5v9l7-4.5z"/></svg>`,
  close: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="m4 4 8 8M12 4l-8 8"/></svg>`,
  eye: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M1.5 8S4 3.5 8 3.5 14.5 8 14.5 8 12 12.5 8 12.5 1.5 8 1.5 8z"/><circle cx="8" cy="8" r="2"/></svg>`,
  db: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="8" cy="4" rx="5" ry="2"/><path d="M3 4v8c0 1.1 2.2 2 5 2s5-.9 5-2V4M3 8c0 1.1 2.2 2 5 2s5-.9 5-2"/></svg>`,
  search: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="7" cy="7" r="4.5"/><path d="m10.5 10.5 3 3"/></svg>`,
  chev: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="m6 3 5 5-5 5"/></svg>`,
  moon: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M13 9.5A5.5 5.5 0 0 1 6.5 3a5.5 5.5 0 1 0 6.5 6.5z"/></svg>`,
  device: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><rect x="4.5" y="1.5" width="7" height="13" rx="1.6"/><path d="M7 12.3h2"/></svg>`,
  cert: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M8 1.8 13 4v3.6c0 3-2.1 5.4-5 6.6-2.9-1.2-5-3.6-5-6.6V4z"/><path d="m5.8 8 1.6 1.6 3-3"/></svg>`,
  bell: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round"><path d="M4 11.5V7a4 4 0 0 1 8 0v4.5l1 1H3z"/><path d="M6.5 14a1.5 1.5 0 0 0 3 0"/></svg>`,
  lock: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round"><rect x="3.5" y="7" width="9" height="6.5" rx="1.5"/><path d="M5.5 7V5.2a2.5 2.5 0 0 1 5 0V7"/></svg>`,
  wifi: html`<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"><path d="M2 6.2a8.5 8.5 0 0 1 12 0M4.2 8.6a5.3 5.3 0 0 1 7.6 0M6.4 11a2.2 2.2 0 0 1 3.2 0"/><circle cx="8" cy="13.1" r=".6" fill="currentColor"/></svg>`,
  logo: html`<svg viewBox="0 0 32 32"><rect width="32" height="32" rx="8" fill="var(--raise)" stroke="var(--line2)"/><circle cx="10" cy="16" r="3.4" fill="var(--accent)"/><circle cx="22" cy="9" r="3" fill="var(--done)"/><circle cx="22" cy="23" r="3" fill="var(--input)"/><path d="M13 15l6-4.5M13 17l6 4.5" stroke="var(--faint)" stroke-width="1.6"/></svg>`,
};

// ---------------------------------------------------------------- derived views
// your order of the list first, then the sessions you never moved, oldest first; a child session stays under its parent. Sessions
// outside any group come first, then each of your groups in your order; a folded group shows none of its sessions
const byOrder = () => { const rank = new Map(S.order.map((id, n) => [id, n])); return (a, b) => (rank.get(a.id) ?? Infinity) - (rank.get(b.id) ?? Infinity) || a.created.localeCompare(b.created); };
function ordered() {
  const vis = S.sessions.filter((s) => S.closed || !s.closed || s.id === S.cur), ids = new Set(vis.map((s) => s.id)), kids = {}, by = byOrder(), out = [];
  for (const s of vis) { const p = s.parent?.split(":")[0]; (kids[p && ids.has(p) ? p : ""] ||= []).push(s); }
  const tree = (list, depth, up, g) => list.sort(by).forEach((s) => { out.push({ s, depth, up, g }); tree(kids[s.id] || [], depth + 1, s.id, g); });
  for (const g of ["", ...S.groups.groups.map((x) => x.id)]) {
    const at = out.length;
    tree((kids[""] || []).filter((s) => groupOf(s) === g), 0, "", g);
    if (S.folded[g]) out.length = at;
  }
  return out;
}
// groups are yours alone: no agent sees them and a group sends nothing. A session's top-level ancestor decides its group
const topOf = (s) => { for (let p; s.parent && (p = S.sessions.find((x) => x.id === s.parent.split(":")[0])); s = p); return s; };
const groupOf = (s) => { const g = S.groups.of[topOf(s).id]; return S.groups.groups.some((x) => x.id === g) ? g : ""; };
const groupName = (s) => S.groups.groups.find((x) => x.id === groupOf(s))?.name;
async function saveGroups(next, msg) {
  const was = S.groups;
  set({ groups: next });
  try { set({ groups: await api.post("/api/groups", next) }); if (msg) toast(msg); } catch (e) { set({ groups: was }); fail(e); }
}
// a session goes into a group (a new one when named), or out of any with no group; a child session takes its top-level session along
function moveToGroup(s, g, name) {
  const top = topOf(s), id = name ? `g${[...crypto.getRandomValues(new Uint8Array(3))].map((b) => b.toString(16).padStart(2, "0")).join("")}` : g;
  const groups = name ? [...S.groups.groups, { id, name }] : S.groups.groups, of = Object.fromEntries([...Object.entries(S.groups.of).filter(([k]) => k !== top.id), ...(id ? [[top.id, id]] : [])]);
  saveGroups({ groups, of }, `Moved ${top.id === s.id ? "" : `${top.title} and its sessions `}${id ? `to ${groups.find((x) => x.id === id).name}` : "out of its group"}`);
}
const deleteGroup = (g) => saveGroups({ groups: S.groups.groups.filter((x) => x.id !== g.id), of: Object.fromEntries(Object.entries(S.groups.of).filter(([, v]) => v !== g.id)) }, `Deleted the group ${g.name}; its sessions stay`);
const renameGroup = (g, name) => saveGroups({ ...S.groups, groups: S.groups.groups.map((x) => x.id === g.id ? { ...x, name } : x) });
// a group moves to just before or after another (a header dragged onto a header), or one step with the palette
function placeGroup(id, to, after) {
  const rest = S.groups.groups.filter((x) => x.id !== id);
  rest.splice(rest.findIndex((x) => x.id === to) + (after ? 1 : 0), 0, S.groups.groups.find((x) => x.id === id));
  saveGroups({ ...S.groups, groups: rest });
}
const shiftGroup = (id, delta) => { const list = S.groups.groups, to = list[list.findIndex((x) => x.id === id) + delta]; if (to) placeGroup(id, to.id, delta > 0); };
let draggedGroup = null;
// folding is this device's choice
function fold(g) { const { [g]: was, ...rest } = S.folded; set({ folded: was ? rest : { ...rest, [g]: true } }); store("folded", S.folded); }
function flatItems(d) {
  const kids = {};
  for (const i of Object.values(d.items)) (kids[i.parent || ""] ||= []).push(i);
  const out = [], walk = (k, depth) => (kids[k] || []).sort((a, b) => num(a.id) - num(b.id)).forEach((i) => { out.push({ i, depth }); walk(i.id, depth + 1); });
  walk("", 0);
  return out;
}
// rows you archived live in the scrollback; everything else, finished or not, stays current until you archive it
const trees = (d) => flatItems(d).reduce((t, r) => { if (r.depth && t.length) t[t.length - 1].push(r); else t.push([r]); return t; }, []);
const finishedTree = (d, t) => t.every((r) => ["done", "skipped"].includes(d.effective[r.i.id]));
function boardRows(d) {
  const all = trees(d);
  return { archived: all.filter((t) => t[0].i.archived).flat(), current: all.filter((t) => !t[0].i.archived).flat() };
}
const rootOf = (d, id) => { let i = d.items[id]; while (i.parent) i = d.items[i.parent]; return i.id; };
// archiving is your call: it moves a top-level row and everything under it to the scrollback, or brings it back. The row moves at
// once; if the server refuses, it moves back and the toast says why. A row with open work under it takes a second e.
const finishedRows = (d) => trees(d).filter((t) => !t[0].i.archived && finishedTree(d, t)).map((t) => t[0].i.id);
async function setArchived(d, ids, on, msg) {
  const was = ids.map((i) => d.items[i].archived);
  ids.forEach((i) => { d.items[i].archived = on ? new Date().toISOString() : null; });
  toast(msg);
  if (await act({ kind: "archive", items: ids, archived: on })) return;
  ids.forEach((i, n) => { d.items[i].archived = was[n]; });
  paint();
}
let confirming = null;
async function archive(all, id = S.sel[S.cur]) {
  const d = det(); if (!d) return;
  if (all) {
    const ids = finishedRows(d);
    if (!ids.length) return toast("No finished rows to archive");
    return setArchived(d, ids, true, `Archived ${ids.length} finished ${ids.length === 1 ? "row" : "rows"} · e on one brings it back`);
  }
  if (!id) return toast("Select a row first (j k or a click), or ⇧E archives every finished row");
  const root = rootOf(d, id), back = !!d.items[root].archived, tree = trees(d).find((t) => t[0].i.id === root);
  const open = tree.filter((r) => !["done", "skipped"].includes(d.effective[r.i.id])).map((r) => `${r.i.id} ${STATUS[d.effective[r.i.id]]}`);
  if (!back && open.length && !(confirming?.root === root && Date.now() < confirming.until)) {
    confirming = { root, until: Date.now() + 6000 };
    return toast(`${root} still has open work (${open.slice(0, 4).join(", ")}${open.length > 4 ? `, ${open.length - 4} more` : ""}). Archive again to hide it anyway`, true);
  }
  confirming = null;
  const sel = S.sel[S.cur];
  if (!back && sel && rootOf(d, sel) === root) { const { current } = boardRows(d), i = current.findIndex((r) => r.i.id === root), rest = current.filter((r) => rootOf(d, r.i.id) !== root); S.sel[S.cur] = (rest.find((r, n) => n >= i) || rest[rest.length - 1])?.i.id || null; }
  setArchived(d, [root], !back, back ? `${root} is current again` : `Archived ${root}${tree.length > 1 ? ` with ${tree.length - 1} rows under it` : ""} · e brings it back`);
}
const navRows = (d) => { const b = boardRows(d); return [...b.archived, ...b.current]; };
const resKey = (target) => `${S.cur}:${target || ""}`;
const resIdx = (target) => S.res[resKey(target)] ?? 0;
const cur = () => S.sessions.find((s) => s.id === S.cur);
const det = () => S.detail[S.cur];
const selected = () => { const d = det(); return d && S.sel[S.cur] && d.items[S.sel[S.cur]] ? d.items[S.sel[S.cur]] : null; };
const childrenOf = (sid, item) => S.sessions.filter((s) => item ? s.parent === `${sid}:${item}` : s.parent?.split(":")[0] === sid);
// an owner action past its expiry is closed, even before the server records it
const openAsks = (d) => Object.values(d.asks).filter((a) => !a.answer && !a.cancelled && !(a.expires && new Date(a.expires) <= Date.now()));
const commentsFor = (d, target) => [...Object.values(d.comments), ...(S.optimistic[S.cur] || [])].filter((c) => (c.target || null) === (target || null)).sort((a, b) => a.at.localeCompare(b.at));
// the same bytes attached to one row twice (an agent re-attaching a file under a better name) are one result: the first stays
// a row's current results, newest first: a result replaced by a newer version leaves the row (its id still leads to the newer one)
const group = (xs, key) => xs.reduce((m, x) => (m.get(key(x))?.push(x) ?? m.set(key(x), [x]), m), new Map());
// built once per load (a load replaces the detail object), so a board of hundreds of rows does not scan every result per row
const looked = new WeakMap();
const lookup = (d) => looked.get(d) || looked.set(d, {
  results: new Map([...group(Object.values(d.attachments).filter((a) => !a.replaced_by), (a) => a.target || null)].map(([t, xs]) => [t, xs.filter((a, n) => !a.hash || xs.findIndex((x) => x.hash === a.hash) === n).reverse()])),
  comments: group(Object.values(d.comments), (c) => c.target || null) }).get(d);
const resultsFor = (d, target) => lookup(d).results.get(target || null) || [];
const blobUrl = (a) => a.src || `/api/blob/${a.hash}?mime=${encodeURIComponent(a.mime || "")}&name=${encodeURIComponent(a.name)}`;
// agents often write JSON on one line; it reads indented, or as written when it does not parse
// CSV and TSV results read as tables. Quotes, doubled quotes, CRLF, newlines inside quotes and a BOM follow RFC 4180 (a stray quote
// stays literal); the separator is the one of , ; tab that splits the opening rows into the most columns consistently. Cells stay
// literal text: no formula is evaluated and no HTML rendered. Past 2 MB only the start is read; the file itself stays one download away.
const TABLE_CAP = 2 << 20, isTable = (a) => a?.kind === "text" && (/^text\/(csv|tab-separated-values)/.test(a.mime || "") || /\.(csv|tsv)$/i.test(a.name || ""));
const partial = (a) => isTable(a) && a.size > TABLE_CAP;
const textOf = (a) => fetch(blobUrl(a), partial(a) ? { headers: { Range: `bytes=0-${TABLE_CAP - 1}` } } : {}).then((r) => r.text());
function parseCsv(t, sep, limit = Infinity) {
  const x = sep === "\t" ? "\\t" : sep, re = new RegExp(`("(?:[^"]|"")*"|[^${x}\\r\\n]*)(${x}|\\r?\\n|$)`, "y"), rows = [[]];
  re.lastIndex = t.charCodeAt(0) === 0xfeff ? 1 : 0;
  for (let m; rows.length <= limit && (m = re.exec(t));) {
    rows[rows.length - 1].push(m[1][0] === '"' && m[1].length > 1 && m[1].endsWith('"') ? m[1].slice(1, -1).replace(/""/g, '"') : m[1]);
    if (!m[0]) break;
    if (m[2] !== sep) rows.push([]);
  }
  while (rows.length && rows[rows.length - 1].length <= 1 && !rows[rows.length - 1][0]) rows.pop();
  return rows.slice(0, limit);
}
const sepOf = (a, t) => /tab-separated|\.tsv$/i.test(`${a.mime} ${a.name}`) ? "\t" : [",", ";", "\t"].map((sep) => { const r = parseCsv(t.slice(0, 1 << 16), sep, 20), n = r[0]?.length || 0; return [sep, n > 1 ? r.filter((x) => x.length === n).length * n : 0]; }).reduce((b, c) => c[1] > b[1] ? c : b)[0];
const NUMERIC = /^[-+(]?[\d\s.,'\u2019]*\d[\d\s.,'\u2019]*%?\)?$/;
function Table({ a, text, max = 1000, rows: shown = max }) {
  const parsed = useMemo(() => parseCsv(text, sepOf(a, text), max + 2), [text]), cut = partial(a) ? parsed.slice(0, -1) : parsed;
  const [head = [], ...body] = cut, more = body.length > max || partial(a), width = Math.max(head.length, ...body.slice(0, shown).map((r) => r.length));
  const cols = [...Array(width).keys()], right = cols.map((c) => body.some((r) => r[c]) && body.every((r) => !r[c] || NUMERIC.test(r[c])));
  const count = more ? `over ${Math.min(body.length, max).toLocaleString()} rows` : `${body.length.toLocaleString()} ${body.length === 1 ? "row" : "rows"}`;
  return html`<div class="sheet"><div class="scroll"><table><thead><tr>${cols.map((c) => html`<th class=${right[c] ? "num" : ""}>${head[c] ?? ""}</th>`)}</tr></thead>
    <tbody>${body.slice(0, shown).map((r, k) => html`<tr key=${k}>${cols.map((c) => html`<td class=${right[c] ? "num" : ""}>${r[c] ?? ""}</td>`)}</tr>`)}</tbody></table></div>
    <div class="sfoot">${width} ${width === 1 ? "column" : "columns"} · ${count}${shown < Math.min(body.length, max) ? ` · ${shown} shown, open it for the rest` : more ? ` · the first ${Math.min(body.length, max).toLocaleString()} shown; download the file for all` : ""}</div></div>`;
}
const readable = (a, t) => { if (t === null || !/json/.test(a.mime || "")) return t; try { return JSON.stringify(JSON.parse(t), null, 2); } catch { return t; } };
// outside a secure context (a page served over plain HTTP from another address) there is no clipboard API: selection copy still works
const copyText = (t) => (navigator.clipboard ? navigator.clipboard.writeText(t) : new Promise((ok, no) => { const a = Object.assign(document.createElement("textarea"), { value: t }); document.body.append(a); a.select(); const done = document.execCommand("copy"); a.remove(); done ? ok() : no(new Error("This browser does not allow copying here")); })).then(() => toast("Copied"), fail);
const pulse = (id, kind) => { S.pulses[id] = { kind, n: (S.pulses[id]?.n || 0) + 1, at: Date.now() }; };

// ---------------------------------------------------------------- data flow
async function loadSessions() { S.sessions = await api.get("/api/sessions"); paint(); }
const pendingDetail = {};
function behind(s) { const d = s && S.detail[s.id]; return !!d && (d.seq < s.seq || d.summary.heard !== s.heard); }
function scheduleDetail(sid) { clearTimeout(pendingDetail[sid]); pendingDetail[sid] = setTimeout(() => loadDetail(sid).catch(fail), 60); }
async function loadDetail(sid) {
  const d = await api.get(`/api/session/${sid}`), old = S.detail[sid];
  if (old && d.seq < old.seq) return;  // two loads can overlap and answer out of order; a board never steps back
  d.unread ||= [];  // a server from before read tracking sends none
  if (old) {
    for (const [id, it] of Object.entries(d.items)) { if (!old.items[id]) pulse(id, "new"); else if (old.effective[id] !== d.effective[id]) pulse(id, "status"); }
    for (const c of Object.values(d.comments)) if (!old.comments[c.id] && c.actor !== "user") pulse(c.target || "session", "comment");
    for (const a of Object.values(d.attachments)) if (!old.attachments[a.id]) pulse(a.target || "session", "result");
  }
  S.detail[sid] = d;
  if (S.sel[sid] && !d.items[S.sel[sid]]) S.sel[sid] = null;
  S.optimistic[sid] = (S.optimistic[sid] || []).filter((o) => !Object.values(d.comments).some((c) => c.actor === "user" && c.text === o.text && c.target === o.target && (c.files || []).length === o.files.length));
  if (sid === S.cur) { S.seen[sid] = d.seq; store("seen", S.seen); dwell(); }
  paint();
}
function upsert(s) {
  const i = S.sessions.findIndex((x) => x.id === s.id), before = S.prev[s.id];
  if (i < 0) S.sessions.push(s); else S.sessions[i] = s;
  if (before && before !== s.status && s.status === "input" && s.id !== S.cur) toast(`${s.title} needs you`);
  if (before && before !== "done" && s.status === "done") pulse(s.id, "status");
  S.prev[s.id] = s.status;
}
// this tab tells the server whether it is on screen (keepalive: the hidden report still leaves as the phone sleeps), so a
// device showing orchestrate gets the toast instead of a push
const TAB = Math.random().toString(36).slice(2), onScreen = () => fetch("/api/push", { method: "POST", keepalive: true, headers: { "Content-Type": "application/json", "X-Orchestrate": "1" }, body: JSON.stringify({ tab: TAB, visible: document.visibilityState === "visible" }) }).catch(() => {});
document.addEventListener("visibilitychange", onScreen);
function connect() {
  const es = new EventSource(`/api/stream?tab=${TAB}`);
  es.onopen = () => (set({ conn: true }), onScreen());
  // a stream that ends because this device was disconnected (or the link renewed) shows how to sign in again, not "reconnecting"
  es.onerror = () => { set({ conn: false }); fetch("/api/meta").then((r) => r.status === 401 && (es.close(), locked())).catch(() => {}); };
  es.addEventListener("order", (e) => set({ order: JSON.parse(e.data) }));
  es.addEventListener("settings", (e) => set({ settings: JSON.parse(e.data) }));
  es.addEventListener("groups", (e) => set({ groups: JSON.parse(e.data) }));
  es.addEventListener("version", (e) => { const v = JSON.parse(e.data); if (!S.version) S.version = v; else if (v !== S.version) reloadInPlace(); });
  // the open session reloads on every change; a board cached from earlier reloads when it fell behind (or its agent received
  // words since), so switching back is current
  es.addEventListener("usage", (e) => set({ usage: JSON.parse(e.data) }));
  es.addEventListener("session", (e) => { const s = JSON.parse(e.data); upsert(s); if (s.id === S.cur || behind(s)) scheduleDetail(s.id); paint(); });
}

// ---------------------------------------------------------------- updates reload in place, never while you are mid-thought
function reloadInPlace() {
  const typing = document.activeElement?.matches("input, textarea") && document.activeElement.value.trim();
  if (S.overlay || typing || S.askFocus) return setTimeout(reloadInPlace, 1500);
  const b = document.querySelector(".center .scroll"), d = document.querySelector(".dscroll");
  try {
    sessionStorage.setItem("orch.restore", JSON.stringify({
      at: Date.now(), cur: S.cur, sel: S.sel, res: S.res, closed: S.closed, drafts: S.drafts, shown: S.shown,
      scroll: b ? { top: b.scrollTop, pinned: b.scrollHeight - b.scrollTop - b.clientHeight < 40 } : null, dscroll: d?.scrollTop || 0,
      composer: !!document.activeElement?.closest(".composer"),
    }));
  } catch {}
  location.reload();
}
function restored() {
  try { const r = JSON.parse(sessionStorage.getItem("orch.restore")); sessionStorage.removeItem("orch.restore"); return r && Date.now() - r.at < 120000 ? r : null; } catch { return null; }
}

// ---------------------------------------------------------------- navigation and actions
// nav: a choice the user made, which on a phone opens the session's board (boot picks a session quietly, the list stays in front)
function go(sid, nav = true) {
  if (!sid) return;
  const board = nav && (sid !== S.cur || S.pane === "sessions");
  const apply = () => {
    S.cur = sid; S.askFocus = null;
    if (board) show("board");
    const known = S.sessions.find((x) => x.id === sid);
    if (!S.detail[sid] || behind(known)) loadDetail(sid).catch(fail);
    else { S.seen[sid] = S.detail[sid].seq; store("seen", S.seen); }
    history.replaceState(history.state, "", `#${sid}`);
    paint();
  };
  return S.cur && sid !== S.cur || board && NARROW.matches ? transition(apply) : apply();
}
// selection: a row (the right pane shows the item) or none (the right pane shows the session); each row remembers its result
function select(id) { S.sel[S.cur] = id; S.askFocus = null; paint(); dwell(); }
// read state: a row counts as read once you stay on it for a second (or preview or open its results); rows with changes you
// have not seen are bright with a dot, read rows are quiet. Agents may archive only finished rows you have read.
let dwelling = null;
function dwell() {
  clearTimeout(dwelling);
  const sid = S.cur, id = S.sel[sid];
  if (id && det()?.unread.includes(id)) dwelling = setTimeout(() => S.cur === sid && S.sel[sid] === id && document.visibilityState === "visible" && markSeen([id]), 1000);
}
function markSeen(ids) {
  const sid = S.cur, d = S.detail[sid], fresh = d ? ids.filter((i) => d.unread.includes(i)) : [];
  if (!fresh.length) return;
  d.unread = d.unread.filter((i) => !fresh.includes(i));
  paint();
  api.post("/api/seen", { session: sid, items: fresh }).catch(fail);
}
function move(delta) {
  const d = det(); if (!d) return;
  const rows = navRows(d); if (!rows.length) return;
  const i = rows.findIndex((r) => r.i.id === S.sel[S.cur]), start = i < 0 && Math.abs(delta) < 1e9 && relevant(d);
  select(rows[start ? rows.findIndex((r) => r.i.id === start) : Math.max(0, Math.min(rows.length - 1, (i < 0 ? rows.length - 1 : i) + delta))].i.id);
}
function top() {
  const d = det(); if (!d) return;
  const { archived, current } = boardRows(d), rows = [...archived, ...current], i = rows.findIndex((r) => r.i.id === S.sel[S.cur]);
  if (rows.length) select(rows[current.length && (i < 0 || i > archived.length) ? archived.length : 0].i.id);
}
function rowResults() { const d = det(), it = selected(); return d ? resultsFor(d, it?.id) : []; }
function moveResult(delta) {
  const list = rowResults(), it = selected(); if (!list.length) return;
  S.res[resKey(it?.id)] = Math.max(0, Math.min(list.length - 1, resIdx(it?.id) + delta)); paint();
}
// links open in the browser; an app or command an agent attached starts on this Mac, through the server
const outside = (r) => r.kind === "link" || r.kind === "app";
// from a phone or tablet an app or command still starts on the computer: the board says on which, and asks first
const remote = () => S.net?.client === "lan", onHost = () => remote() ? ` on ${S.net.host || "the computer"}` : "";
const launchApp = async (a, sure = !remote()) => {
  if (!sure) return set({ overlay: { kind: "launch", a } });
  if (await act({ kind: "launch", attachment: a.id })) toast(a.run ? `Running in a new Terminal window${onHost()}: ${a.run}` : `Opening ${a.name}${onHost()}`);
};
const openOutside = (r) => r.kind === "app" ? launchApp(r) : window.open(r.url, "_blank", "noopener,noreferrer");
const appTitle = (a) => a.run ? `Runs in a new Terminal window${onHost()}, in ${home(a.cwd)}:\n${a.run}` : `Opens ${home(a.path)}${onHost()}`;
function look() { if (rowResults().length || selected()) set({ overlay: { kind: "look" } }); }
function openSelected() {
  const list = rowResults(), a = list[Math.min(list.length - 1, resIdx(selected()?.id))];
  if (!a) return false;
  if (outside(a)) openOutside(a); else set({ overlay: { kind: "look" } });
  return true;
}
function focusComposer() {
  S.askFocus = null; show("detail"); paint();
  requestAnimationFrame(() => { const t = document.querySelector(".composer textarea"); t?.focus(); });
}
function sessionChat() { select(null); focusComposer(); }
// closing names the follow-ups it suspends and the owner actions it leaves open; reopening, the follow-ups missed meanwhile and those to restore
const many = (n, one) => `${n} ${one}${n === 1 ? "" : "s"}`;
async function closeOrReopen(s) {
  const r = await act({ kind: s.closed ? "reopen" : "close" });
  if (r) toast([s.closed ? "Reopened" : "Closed · its board stays here", r.suspended.length && `${many(r.suspended.length, "follow-up")} ${s.closed ? "to restore on its row" : "suspended"}`, r.missed.length && `${many(r.missed.length, "follow-up")} missed while closed`,
    r.expired.length && `${many(r.expired.length, "action")} expired`, r.actions.length && `${many(r.actions.length, "action")} still open`].filter(Boolean).join(" · "));
}
async function act(body, okText) {
  try { const r = await api.post("/api/act", { session: S.cur, ...body }); if (okText) toast(okText); scheduleDetail(S.cur); return r; } catch (e) { fail(e); }
}
function fly(fromEl, toEl, text) {
  if (!fromEl || !toEl || matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  const a = fromEl.getBoundingClientRect(), b = toEl.getBoundingClientRect();
  const g = document.createElement("div");
  g.className = "ghost"; g.textContent = text.split("\n")[0].slice(0, 90);
  document.body.append(g);
  const x0 = a.left + 10, y0 = a.top + 4, x1 = b.left + Math.min(40, b.width / 3), y1 = b.top + b.height / 2 - 14;
  const mx = (x0 + x1) / 2, my = Math.min(y0, y1) - 70;
  g.animate([
    { transform: `translate(${x0}px, ${y0}px) scale(1)`, opacity: 1 },
    { transform: `translate(${mx}px, ${my}px) scale(.82)`, opacity: .95, offset: .45 },
    { transform: `translate(${x1}px, ${y1}px) scale(.42)`, opacity: 0 },
  ], { duration: 640, easing: "cubic-bezier(.45,.05,.25,1)" }).onfinish = () => {
    g.remove(); toEl.classList.remove("receive"); void toEl.offsetWidth; toEl.classList.add("receive");
  };
}
async function sendComment(text, target, fromEl, files = []) {
  const sid = S.cur, toEl = target ? document.querySelector(`.center [data-item="${target}"]`) || document.querySelector(".dhead") : document.querySelector(`.side [data-session="${sid}"]`) || document.querySelector(".shead h1");
  fly(fromEl, toEl, text || `${files.length} image${files.length > 1 ? "s" : ""}`);
  const mine = { id: "…", actor: "user", text, files: files.map(({ name, mime, src }) => ({ name, mime, src })), target: target || null, at: new Date().toISOString(), delivered: null, sending: true };
  (S.optimistic[sid] ||= []).push(mine);
  paint();
  try { await api.post("/api/act", { session: sid, kind: "comment", text, target: target || null, files: files.map(({ name, mime, data }) => ({ name, mime, data })) }); scheduleDetail(sid); }
  catch (e) {
    // nothing is lost: the text and images go back into the composer
    const key = `${sid}:${target || ""}`;
    S.optimistic[sid] = S.optimistic[sid].filter((o) => o !== mine);
    S.drafts[key] ||= text; S.attach[key] = [...files, ...(S.attach[key] || [])];
    fail(e);
  }
}

// images for a comment: pasted (⌘V), dropped on the detail pane, or picked; held per composer until sent
const IMAGE = /^image\/(png|jpeg|gif|webp|avif)$/;
const readImage = (f) => new Promise((ok, no) => { const r = new FileReader(); r.onload = () => ok({ name: f.name || "image.png", mime: f.type, size: f.size, src: URL.createObjectURL(f), data: r.result.split(",")[1] }); r.onerror = no; r.readAsDataURL(f); });
async function attachImages(key, list) {
  const all = [...list], imgs = all.filter((f) => IMAGE.test(f.type)), limit = S.meta?.image_limit || Infinity;
  if (!imgs.length) return all.length && toast("Only images (PNG, JPEG, GIF, WebP, AVIF) can be attached to comments", true);
  if (imgs.some((f) => f.size > limit)) return toast(`Images can be at most ${Math.round(limit / 2 ** 20)} MB`, true);
  if (imgs.length < all.length) toast("Only the images were attached", true);
  S.attach[key] = [...(S.attach[key] || []), ...await Promise.all(imgs.map(readImage))];
  paint();
  focusComposer();
}
function unattach(key, n) { URL.revokeObjectURL(S.attach[key][n].src); S.attach[key] = S.attach[key].filter((_, m) => m !== n); paint(); }
const dragsFiles = (e) => [...(e.dataTransfer?.types || [])].includes("Files");
const dropOver = (e) => { if (dragsFiles(e)) { e.preventDefault(); if (!S.drop) set({ drop: true }); } };
const dropLeave = (e) => !e.currentTarget.contains(e.relatedTarget) && S.drop && set({ drop: false });
const dropOn = (e, key) => { if (dragsFiles(e)) { e.preventDefault(); set({ drop: false }); attachImages(key, e.dataTransfer.files); } };
async function resolveAsk(ask, body, okText) {
  const el = document.querySelector(`[data-ask="${ask.id}"]`);
  el?.classList.add("answered");
  S.askFocus = null;
  await new Promise((r) => setTimeout(r, el ? 260 : 0));
  await act(body, okText);
  S.askPick[ask.id] = [];
}
// a credential card takes its values in its own fields (SecretFields), so the keys that answer other cards lead there
const answer = (ask, choices, text = "") => ask.kind === "secret" ? document.querySelector(`[data-ask="${ask.id}"] input`)?.focus() : resolveAsk(ask, { kind: "answer", ask: ask.id, choices, text }, ask.kind === "permission" ? `${choices[0]}` : ask.kind === "action" ? (choices[0] === "Done" ? "Marked done; the agent is told" : "Sent to the agent") : "Answer sent");
// what the agent waits on you for: a question, a permission, or an action only you can take (the agent's need)
const ASK_LABEL = { permission: "Permission", action: "Your action", question: "Question", secret: "Credentials" };
// a question the conversation has moved past: it leaves the board, and the agent is told it was dismissed unanswered
const dismiss = (ask) => ask.kind !== "permission" && resolveAsk(ask, { kind: "dismiss", ask: ask.id }, `${ask.id} dismissed; the agent is told`);
// what a question rests on: the results it names, then the other results on its row; pictures first, as they decide most
const isPic = (r) => r.kind === "image" || r.kind === "video";
function evidence(d, a) {
  const named = [...`${a.text} ${a.detail || ""}`.matchAll(/(?<![\w/#:.=?&-])a[1-9]\d*(?![\w-])/g)].map((m) => d.attachments[m[0]]).filter(Boolean);
  const all = [...named, ...(a.target ? resultsFor(d, a.target) : [])].filter((r, n, xs) => xs.findIndex((x) => x.id === r.id || (r.hash && x.hash === r.hash)) === n);
  return [...all.filter(isPic), ...all.filter((r) => !isPic(r))];
}
// what the agent wrote in the question's thread (its row, or the session) since the user last spoke there, up to the question:
// an explanation posted just before asking is on the card, not only in a thread the user has to find; the newest comes first
function lead(d, a) {
  const here = (x) => (x.target || null) === (a.target || null);
  const since = [...Object.values(d.comments).filter((c) => here(c) && c.actor === "user").map((c) => c.at), ...Object.values(d.asks).filter((q) => here(q) && q.answer).map((q) => q.answer.at)].filter((t) => t < a.at).reduce((m, t) => t > m ? t : m, "");
  return Object.values(d.comments).filter((c) => here(c) && c.actor !== "user" && c.at > since && c.at <= a.at).sort((x, y) => y.at.localeCompare(x.at)).slice(0, 3);
}
function lookEvidence(a, list, n) {
  const r = list[n];
  if (outside(r)) return openOutside(r);
  markSeen([...new Set(list.map((x) => x.target).filter(Boolean))]);
  set({ overlay: { kind: "look", files: list, i: n, label: `What ${a.id} rests on · ${clip(a.text, 80)}` } });
}
// the user said something on the question's row (or the session) after it was asked: it may be settled
const repliedSince = (d, a) => Object.values(d.comments).filter((c) => c.actor === "user" && (c.target || null) === (a.target || null) && c.at > a.at).pop();
function openResult(target, i) { S.res[resKey(target)] = i; set({ overlay: { kind: "look" } }); if (target) markSeen([target]); }

// ---------------------------------------------------------------- command registry (palette, help, keys)
// a new session stands alone; nesting it under the session or row at hand is a choice in the dialog, never implied by the key
const newSession = () => { const s = cur(), it = selected(); set({ overlay: { kind: "new", nest: s ? [[s.id, s.title], ...(it ? [[`${s.id}:${it.id}`, `${it.id} ${it.title}`]] : [])] : [] } }); };

function commands() {
  const s = cur(), it = selected(), d = det();
  return [
    { group: "Navigate", keys: ["1", "…", "9"], label: "Switch to session by number" },
    { group: "Navigate", keys: ["[", "]"], label: "Next session", run: () => cycle(1) },
    { group: "Navigate", keys: ["j", "k"], label: "Next / previous item", phone: false, run: () => move(1) },
    { group: "Navigate", keys: ["⌘", "↑"], label: "First current row; again for the archive (also g, Home)", phone: false, run: top },
    { group: "Navigate", keys: ["⌘", "↓"], label: "Last row (also G, End)", phone: false, run: () => move(1e9) },
    { group: "Navigate", keys: ["⌥", "↑↓"], label: "Page up / down (also PgUp, PgDn)", phone: false, run: () => move(10) },
    { group: "Navigate", keys: ["⌘", "[ ]"], label: "Previous / next session (also [ ])", phone: false, run: () => cycle(-1) },
    { group: "Items", keys: ["⌘", "← →"], label: "First / last result in the row", phone: false, run: () => moveResult(1e9) },
    { group: "Navigate", keys: ["Esc"], label: "Leave the row: session info and chat", run: () => select(null), when: it },
    { group: "Navigate", keys: ["p"], label: "Go to parent session", run: () => s?.parent && go(s.parent.split(":")[0]), when: s?.parent },
    { group: "Talk", keys: ["c"], label: it ? `Comment on ${it.id} · ${it.title}` : "Comment on the session", run: focusComposer },
    { group: "Talk", keys: ["⇧", "C"], label: "Comment on the whole session", run: sessionChat, phone: it ? undefined : false },
    { group: "Talk", keys: ["a"], label: "Answer the next question", run: () => focusAsk(), when: d && openAsks(d).length },
    { group: "Items", keys: ["s"], label: "Set item status", run: () => it && set({ overlay: { kind: "status", item: it.id } }), when: it },
    { group: "Items", keys: ["←", "→"], label: "Select a result (each row remembers its own)", phone: false, run: () => moveResult(1), when: it },
    { group: "Items", keys: ["Space"], label: "Quick Look: preview the result or row", run: look, when: d },
    { group: "Items", keys: ["e"], label: it && d?.items[rootOf(d, it.id)].archived ? "Bring the row back to current" : "Archive the finished row", run: () => archive(false), when: it },
    { group: "Items", keys: ["⇧", "E"], label: "Archive every finished row", run: () => archive(true), when: d },
    { group: "Items", keys: ["↵"], label: "Open the selected result (or o)", phone: false, run: () => openSelected(), when: d },
    { group: "Sessions", keys: ["n"], label: "New session", run: newSession },
    { group: "Sessions", keys: ["⌥", "⇧", "↑↓"], label: "Move the session up / down the list (or drag it there)", run: () => shiftSession(-1), when: s },
    { group: "Sessions", keys: ["r"], label: "Resume session", run: () => act({ kind: "resume" }, "Resuming…"), when: s && s.origin === "gui" && !s.live && !s.closed && s.runtime?.state !== "idle" },
    { group: "Sessions", keys: ["x"], label: "Stop session", run: () => act({ kind: "stop" }, "Stopping…"), when: s && s.origin === "gui" && s.live },
    { group: "Sessions", keys: ["⇧", "R"], label: "Restart session on its conversation (applies an agent update)", run: restartSession, when: s && s.agent },
    { group: "Sessions", keys: ["F2"], label: "Rename session (also a double-click on its name)", run: () => set({ renaming: s.id }), when: s },
    { group: "Sessions", keys: ["m"], label: s && groupName(s) ? `Move to another group (now in ${groupName(s)})` : "Put the session in a group (only for you; agents never see groups)", run: () => set({ overlay: { kind: "group" } }), when: s },
    { group: "Sessions", keys: [], label: `Rename the group ${s && groupName(s)}`, run: () => set({ renamingGroup: groupOf(s) }), when: s && groupName(s) },
    { group: "Sessions", keys: [], label: `Move the group ${s && groupName(s)} up the list`, run: () => shiftGroup(groupOf(s), -1), when: s && groupName(s) && S.groups.groups[0].id !== groupOf(s) },
    { group: "Sessions", keys: [], label: `Move the group ${s && groupName(s)} down the list`, run: () => shiftGroup(groupOf(s), 1), when: s && groupName(s) && S.groups.groups.at(-1).id !== groupOf(s) },
    { group: "Sessions", keys: [], label: `Delete the group ${s && groupName(s)} (its sessions stay)`, run: () => deleteGroup(S.groups.groups.find((x) => x.id === groupOf(s))), when: s && groupName(s) },
    { group: "Sessions", keys: ["⇧", "X"], label: s?.closed ? "Reopen session" : "Close session (keeps its board)", run: () => closeOrReopen(s), when: s },
    { group: "Sessions", keys: ["."], label: S.closed ? "Hide closed sessions" : "Show closed sessions", run: () => set({ closed: !S.closed }) },
    { group: "View", keys: [], label: "Credentials and logins: what agents' tools may use on this computer", run: () => set({ overlay: { kind: "credentials" } }) },
    { group: "View", keys: ["i"], label: "Convos on this computer: is the archive current, sync, relay, disk", run: () => set({ overlay: { kind: "convos" } }) },
    { group: "Sessions", keys: [], label: "Compact the conversation now (Claude Code's /compact)", run: () => act({ kind: "compact" }, "Compacting…"), when: s && s.origin === "gui" && s.provider === "claude-code" && !s.closed && !s.busy },
    { group: "View", keys: ["u"], label: S.settings.usage_share ? "Usage limits (5h, week) and each session's share" : "Usage limits (5h, week)", run: () => set({ overlay: { kind: "usage" } }), when: S.settings.usage },
    { group: "View", keys: [","], label: "Settings: notifications, theme, connection, context bars, usage limits", run: () => set({ overlay: { kind: "settings" } }) },
    { group: "View", keys: ["⇧", "L"], label: "Toggle light / dark", run: toggleTheme },
    { group: "View", keys: ["⌘", "K"], label: "Command palette", phone: false, run: () => set({ overlay: { kind: "palette" } }) },
    { group: "View", keys: ["?"], label: "Keyboard shortcuts", run: () => set({ overlay: { kind: "help" } }) },
  ];
}
// moves a session to just before or after a sibling in your order: the list changes at once and steps back if saving fails
async function place(id, to, after) {
  const was = S.order, all = [...S.sessions].sort(byOrder()).map((s) => s.id).filter((x) => x !== id);
  all.splice(all.indexOf(to) + (after ? 1 : 0), 0, id);
  set({ order: all });
  try { await api.post("/api/order", { order: all }); } catch (e) { set({ order: was }); fail(e); }
}
function shiftSession(delta) {
  const rows = ordered(), me = rows.find((r) => r.s.id === S.cur), sibs = rows.filter((r) => r.up === me?.up), to = sibs[sibs.indexOf(me) + delta];
  if (me && to) place(me.s.id, to.s.id, delta > 0);
}
// a dragged session lands beside the hovered row's ancestor that shares its parent: before it from that row's top half, after its
// whole subtree from anywhere lower; one line shows the spot, at the indent the session lands on
let dragged = null;
function dragOver(e, rows, i) {
  const me = rows.find((r) => r.s.id === dragged), at = (id) => rows.findIndex((r) => r.s.id === id);
  let j = i;
  while (me && j >= 0 && rows[j].up !== me.up) j = rows[j].up ? at(rows[j].up) : -1;
  if (!me || j < 0 || rows[j] === me) return S.dropAt && set({ dropAt: null });
  e.preventDefault();
  const r = e.currentTarget.getBoundingClientRect(), after = i !== j || e.clientY > r.top + r.height / 2;
  let end = j; while (after && rows[end + 1]?.depth > rows[j].depth) end++;
  const list = e.currentTarget.parentElement, el = (n) => list.querySelector(`[data-session="${rows[n].s.id}"]`).getBoundingClientRect(), top = list.getBoundingClientRect();
  const y = Math.round((after ? el(end).bottom : el(j).top) - top.top + list.scrollTop), x = Math.round(el(j).left - top.left);
  if (S.dropAt?.y !== y || S.dropAt.x !== x) set({ dropAt: { to: rows[j].s.id, after, y, x } });
}
// a top-level session dropped beside one in another group joins that group
function dropped(e) {
  e.preventDefault();
  const d = S.dropAt, rows = ordered(), me = rows.find((r) => r.s.id === dragged), to = d && rows.find((r) => r.s.id === d.to);
  set({ dropAt: null });
  if (d && me) place(me.s.id, d.to, d.after);
  if (me && to && me.up === "" && me.g !== to.g) moveToGroup(me.s, to.g);
  dragged = null;
}
function cycle(delta) { const o = ordered(), i = o.findIndex((r) => r.s.id === S.cur); if (o.length) go(o[(i + delta + o.length) % o.length].s.id); }
// every "needs you" signal lands here: the session, the row the question is on, and the question itself, ready for 1-9
async function needYou(sid = S.cur, ask = null) {
  await go(sid);  // the move to another session lands first, or it would clear the focus set below
  if (!S.detail[sid]) await loadDetail(sid);
  const a = ask ? S.detail[sid].asks[ask] : openAsks(S.detail[sid]).sort((x, y) => x.at.localeCompare(y.at))[0];
  if (!a) return;
  S.sel[sid] = a.target || null;
  show("board");
  set({ askFocus: a.id });
  requestAnimationFrame(() => document.querySelector(`.center [data-ask="${a.id}"]`)?.scrollIntoView({ block: "center", behavior: "smooth" }));
}
// a: the oldest open question; again: the next one
const focusAsk = () => { const d = det(), list = d ? openAsks(d) : [], i = list.findIndex((a) => a.id === S.askFocus); return needYou(S.cur, list.length ? list[(i + 1) % list.length].id : null); };
function setTheme(t) { const r = document.documentElement; if (t === "auto") delete r.dataset.theme; else r.dataset.theme = t; store("theme", t === "auto" ? null : t); paint(); }
function toggleTheme() { const r = document.documentElement, next = r.dataset.theme === "light" ? "dark" : r.dataset.theme === "dark" ? "light" : matchMedia("(prefers-color-scheme: light)").matches ? "dark" : "light"; r.dataset.theme = next; store("theme", next); }

function onKey(e) {
  for (let i = keyStack.length - 1; i >= 0; i--) if (keyStack[i](e)) return;
  const mod = e.metaKey || e.ctrlKey, k = e.key;
  if (mod && k.toLowerCase() === "k") { e.preventDefault(); return set({ overlay: S.overlay?.kind === "palette" ? null : { kind: "palette" } }); }
  if (S.overlay || e.target.matches("input, textarea, select, [contenteditable]")) return;
  const native = {
    "Meta+ArrowDown": () => { move(1e9); followLatest(); }, "Meta+ArrowUp": top, "End": () => { move(1e9); followLatest(); }, "Home": top,
    "Meta+ArrowRight": () => moveResult(1e9), "Meta+ArrowLeft": () => moveResult(-1e9),
    "Alt+ArrowDown": () => move(10), "Alt+ArrowUp": () => move(-10), "PageDown": () => move(10), "PageUp": () => move(-10),
    "Meta+[": () => cycle(-1), "Meta+]": () => cycle(1), "Meta+Enter": () => openSelected(), "Alt+Shift+ArrowUp": () => shiftSession(-1), "Alt+Shift+ArrowDown": () => shiftSession(1),
  }[`${e.metaKey ? "Meta+" : ""}${e.altKey ? "Alt+" : ""}${e.shiftKey && k.startsWith("Arrow") ? "Shift+" : ""}${k}`];
  if (native) { e.preventDefault(); return native(); }
  if (mod || e.altKey) return;
  const d = det(), it = selected(), s = cur();
  if (S.askFocus && d) {
    const a = d.asks[S.askFocus];
    if (a && /^[1-9]$/.test(k) && a.options[+k - 1]) {
      e.preventDefault(); const opt = a.options[+k - 1], pick = S.askPick[a.id] || [];
      if (!a.multi) return answer(a, [opt]);
      S.askPick[a.id] = pick.includes(opt) ? pick.filter((x) => x !== opt) : [...pick, opt]; return paint();
    }
    if (k === "Enter" && a) { e.preventDefault(); return answer(a, S.askPick[a.id] || [], document.querySelector(`[data-ask="${a.id}"] input`)?.value || ""); }
    if (k === "Tab" && a) { e.preventDefault(); return document.querySelector(`[data-ask="${a.id}"] input`)?.focus(); }
    if (k === " " && a) { const ev = evidence(d, a), n = ev.findIndex((r) => !outside(r)); e.preventDefault(); return n >= 0 && lookEvidence(a, ev, n); }
    if ((k === "Backspace" || k === "Delete") && a && a.kind !== "permission") { e.preventDefault(); return dismiss(a); }
    if (k === "Escape") return set({ askFocus: null });
  }
  if (/^[1-9]$/.test(k)) { const row = ordered()[+k - 1]; if (row) { e.preventDefault(); go(row.s.id); } return; }
  const map = {
    j: () => move(1), ArrowDown: () => move(1), k: () => move(-1), ArrowUp: () => move(-1), g: top, G: () => move(1e9),
    "[": () => cycle(-1), "]": () => cycle(1), Enter: () => openSelected(), l: () => moveResult(1), ArrowRight: () => moveResult(1), h: () => moveResult(-1), ArrowLeft: () => moveResult(-1),
    " ": look, Escape: () => select(null), e: () => archive(false), E: () => archive(true),
    c: focusComposer, C: sessionChat, a: focusAsk, i: () => set({ overlay: { kind: "convos" } }), u: () => S.settings.usage && set({ overlay: { kind: "usage" } }), ",": () => set({ overlay: { kind: "settings" } }),
    s: () => it && set({ overlay: { kind: "status", item: it.id } }), o: () => openSelected(),
    n: newSession, N: newSession,
    r: () => s?.origin === "gui" && !s.live && !s.closed && s.runtime?.state !== "idle" && act({ kind: "resume" }, "Resuming…"), x: () => s?.origin === "gui" && s.live && act({ kind: "stop" }, "Stopping…"),
    X: () => s && closeOrReopen(s), R: () => s?.agent && restartSession(),
    p: () => s?.parent && go(s.parent.split(":")[0]), ".": () => set({ closed: !S.closed }), F2: () => s && set({ renaming: s.id }), m: () => s && set({ overlay: { kind: "group" } }),
    L: toggleTheme, "?": () => set({ overlay: { kind: "help" } }), "/": () => set({ overlay: { kind: "palette" } }),
  };
  if (map[k]) { e.preventDefault(); map[k](); }
}

// ---------------------------------------------------------------- components
function Progress({ counts, big }) {
  const total = Object.values(counts || {}).reduce((a, b) => a + b, 0);
  if (!total) return html`<div class="progress ${big ? "big" : ""}" />`;
  return html`<div class="progress ${big ? "big" : ""}" title=${BAR.filter((k) => counts[k]).map((k) => `${counts[k]} ${STATUS[k]}`).join(" · ")}>${BAR.map((k) => counts[k] ? html`<span class="b-${k}" style=${{ flexGrow: counts[k] }} />` : null)}</div>`;
}

// how full a session's context window is: filled to what its next request sends, a solid tick where the agent auto-compacts and,
// for Claude Code, a dotted one from where it compacts a conversation left idle until just before its prompt cache expires
const tok = (n) => n >= 1e6 ? `${+(n / 1e6).toFixed(1)}M` : `${Math.round(n / 1e3)}k`;
function ContextBar({ c, busy, big }) {
  if (!c) return null;
  const at = (n) => `${Math.min(100, n / c.window * 100)}%`, near = c.used != null && c.compacts && c.used >= c.compacts * 0.85;
  const mark = S.settings.compact_mark, auto = !mark ? "" : ` · ${c.compacts ? `auto-compacts at ${tok(c.compacts)}${c.used < c.compacts ? `, ${tok(c.compacts - c.used)} left` : ""}` : "auto-compact off or unknown"}`;
  const size = c.used == null ? `Just compacted · its size shows with the next reply · ${tok(c.window)} window` : `${tok(c.used)} of ${tok(c.window)} context (${Math.round(c.used / c.window * 100)}%)${auto}`;
  const due = c.idle && c.used >= c.idle && !busy && new Date(+new Date(c.at) + c.idle_after * 1000);
  const idle = !c.idle || !S.settings.idle_mark ? null : due > Date.now() ? `Idle compaction at ${clock(due)} unless a message comes first` : c.used != null && c.used < c.idle ? `Idle compaction from ${tok(c.idle)}, ${tok(c.idle - c.used)} away` : `Idle compaction from ${tok(c.idle)} after ${Math.round(c.idle_after / 60)} min idle`;
  return html`<div class="ctx ${big ? "big" : ""}" title=${idle ? `${size}\n${idle}` : size}>
    <div class="ctxbar"><span class="fill ${near ? "near" : ""}" style=${{ width: at(c.used || 0) }} />${idle && c.idle < c.window ? html`<i class="mark idle" style=${{ left: at(c.idle) }} />` : null}${mark && c.compacts ? html`<i class="mark" style=${{ left: at(c.compacts) }} />` : null}</div>
    <span class="ctxn">${big ? html`${size}${idle ? html`<br />${idle}` : null}` : c.used == null ? "compacted" : tok(c.used)}</span>
  </div>`;
}

// a group's header folds it (marked when it holds the open session), moves when dragged onto another header, takes a top-level session
// dropped on it, and renames on a double-click or its pencil; its badge counts what needs you inside, a folded one shows a dot for unread
function GroupHead({ g, rows }) {
  const members = S.sessions.filter((s) => groupOf(s) === g.id && (S.closed || !s.closed)), folded = S.folded[g.id];
  const asks = members.reduce((n, s) => n + (s.asks || 0), 0), unread = members.some((s) => s.id !== S.cur && s.seq > (S.seen[s.id] || 0));
  const over = (e) => {
    if (draggedGroup) {
      if (draggedGroup === g.id) return;
      e.preventDefault();
      // before this group from the header's top half, after its whole section (header and sessions) from the lower half
      const head = e.currentTarget, r = head.getBoundingClientRect(), after = e.clientY > r.top + r.height / 2, list = head.parentElement;
      let end = head; while (after && end.nextElementSibling?.classList.contains("srow")) end = end.nextElementSibling;
      const y = Math.round((after ? end.getBoundingClientRect().bottom + 3 : r.top - 4) - list.getBoundingClientRect().top + list.scrollTop);
      if (S.groupAt?.id !== g.id || S.groupAt.y !== y) set({ groupAt: { id: g.id, after, y } });
      return;
    }
    if (rows.find((r) => r.s.id === dragged)?.up !== "") return;
    e.preventDefault(); e.stopPropagation();
    if (S.dropAt || S.dropGroup !== g.id) set({ dropAt: null, dropGroup: g.id });
  };
  const drop = (e) => {
    e.preventDefault(); e.stopPropagation();
    if (draggedGroup) { const at = S.groupAt, id = draggedGroup; draggedGroup = null; set({ groupAt: null }); if (at && id !== g.id) placeGroup(id, g.id, at.after); return; }
    const s = S.sessions.find((x) => x.id === dragged); dragged = null; set({ dropGroup: null }); if (s && groupOf(s) !== g.id) moveToGroup(s, g.id);
  };
  const leave = (e) => { if (e.currentTarget.contains(e.relatedTarget)) return; if (S.dropGroup === g.id || S.groupAt?.id === g.id) set({ dropGroup: null, groupAt: null }); };
  if (S.renamingGroup === g.id) {
    const save = (e) => { const t = e.currentTarget.value.trim().replace(/\s+/g, " "); if (e.currentTarget.dataset.done) return; e.currentTarget.dataset.done = 1; set({ renamingGroup: null }); if (t && t !== g.name) renameGroup(g, t); };
    const key = (e) => { e.stopPropagation(); if (e.key === "Enter") { e.preventDefault(); save(e); } if (e.key === "Escape") { e.preventDefault(); e.currentTarget.dataset.done = 1; set({ renamingGroup: null }); } };
    return html`<div class="ghead"><input class="grename" aria-label="Group name" value=${g.name} maxLength="60" ref=${(el) => el && document.activeElement !== el && (el.focus(), el.select())} onKeyDown=${key} onBlur=${save} /></div>`;
  }
  const here = folded && members.some((s) => s.id === S.cur);
  return html`<div class="ghead ${folded ? "folded" : ""} ${here ? "cur" : ""} ${S.dropGroup === g.id ? "drop" : ""}" title=${`${folded ? "Unfold" : "Fold"}${here ? " · the open session is in here" : ""} · drag to reorder · double-click to rename · only you see groups`} onClick=${() => fold(g.id)} onDblClick=${() => set({ renamingGroup: g.id })}
    draggable="true" onDragStart=${(e) => { draggedGroup = g.id; e.dataTransfer.effectAllowed = "move"; e.dataTransfer.setData("text/plain", g.name); }} onDragEnd=${() => { draggedGroup = null; set({ groupAt: null }); }}
    onDragOver=${over} onDragLeave=${leave} onDrop=${drop}>
    <svg class="caret" viewBox="0 0 10 10"><path d="M2.5 3.5 5 6.5l2.5-3" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" /></svg><span class="gname">${g.name}</span><span class="gn">${members.length}</span>
    ${asks ? html`<span class="badge">${asks}</span>` : folded && unread ? html`<span class="unread" />` : null}
    <button class="gx gren" aria-label="Rename group" title="Rename the group (or double-click its name)" onClick=${(e) => { e.stopPropagation(); set({ renamingGroup: g.id }); }}><svg viewBox="0 0 16 16"><path d="M10.8 2.7l2.5 2.5-7.6 7.6-3.2.7.7-3.2z" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round" /></svg></button>
    <button class="gx gdel" aria-label="Delete group" title="Delete the group: its sessions stay, outside any group" onClick=${(e) => { e.stopPropagation(); deleteGroup(g); }}>×</button>
  </div>`;
}

// a finger drags what a mouse drags: hold a session or a group header still for a moment, then move it. Browsers start no drag from
// a touch, so this plays the same drag events to the list's own handlers, and where it lands, the line and the groups work alike
function touchDrag(e) {
  const src = e.pointerType === "touch" && !e.target.closest("button, input") && e.target.closest(".sessions [draggable=true]");
  if (!src) return;
  const list = src.closest(".sessions"), st = list.scrollTop, h = { x0: e.clientX, y0: e.clientY, on: false, at: null, ok: false, dt: new DataTransfer() };
  const fire = (el, type, x, y, rel = null) => el?.dispatchEvent(new DragEvent(type, { bubbles: true, cancelable: true, clientX: x, clientY: y, dataTransfer: h.dt, relatedTarget: rel }));
  // the page must neither scroll, nor open the long-press menu, nor start the browser's own drag while a finger holds a row
  const hush = (x) => (h.on || x.type === "contextmenu") && x.cancelable && x.preventDefault(), own = (x) => x.isTrusted && x.preventDefault();
  const timer = setTimeout(() => { h.on = true; fire(src, "dragstart", h.x0, h.y0); src.classList.add("held"); navigator.vibrate?.(12); }, 400);
  const move = (m) => {
    if (m.pointerId !== e.pointerId) return;
    if (!h.on) return Math.hypot(m.clientX - h.x0, m.clientY - h.y0) > 8 && end();
    src.style.transform = `translateY(${m.clientY - h.y0 + list.scrollTop - st}px)`;
    const r = list.getBoundingClientRect(); if (m.clientY < r.top + 44) list.scrollTop -= 8; else if (m.clientY > r.bottom - 44) list.scrollTop += 8;
    // between rows or below the last one, the nearest row takes the finger
    const near = (y) => [...list.querySelectorAll("[draggable=true]:not(.held)")].map((el) => [el, el.getBoundingClientRect()]).sort(([, a], [, b]) => Math.max(a.top - y, y - a.bottom) - Math.max(b.top - y, y - b.bottom))[0]?.[0];
    const hit = document.elementFromPoint(m.clientX, m.clientY)?.closest(".sessions [draggable=true], .sessions"), t = hit === list ? near(m.clientY) : hit;
    if (t !== h.at) (fire(h.at, "dragleave", m.clientX, m.clientY, t), h.at = t);
    h.ok = !!t && !fire(t, "dragover", m.clientX, m.clientY);
  };
  const end = (u) => {
    if (u && u.pointerId !== e.pointerId) return;
    clearTimeout(timer); removeEventListener("pointermove", move); removeEventListener("pointerup", end); removeEventListener("pointercancel", end);
    list.removeEventListener("touchmove", hush); list.removeEventListener("contextmenu", hush); removeEventListener("dragstart", own, true);
    if (!h.on) return;
    src.classList.remove("held"); src.style.transform = "";
    if (u?.type === "pointerup" && h.ok) fire(h.at, "drop", u.clientX, u.clientY);
    fire(src, "dragend", 0, 0);
    // the lift ends in a click on the row, which is not a choice of session (or a fold of the group)
    const swallow = (c) => c.stopPropagation(); addEventListener("click", swallow, true); setTimeout(() => removeEventListener("click", swallow, true), 400);
  };
  addEventListener("pointermove", move); addEventListener("pointerup", end); addEventListener("pointercancel", end);
  list.addEventListener("touchmove", hush, { passive: false }); list.addEventListener("contextmenu", hush); addEventListener("dragstart", own, true);
}

function Sidebar() {
  const rows = ordered(), closedCount = S.sessions.filter((s) => s.closed).length;
  return html`<aside class="side">
    <h6><span class="grow">Sessions</span><${Hot} k="n">new<//></h6>
    <div class="sessions" onPointerDown=${touchDrag} onDragLeave=${(e) => !e.currentTarget.contains(e.relatedTarget) && set({ dropAt: null })}>
      ${["", ...S.groups.groups].map((g) => [g ? html`<${GroupHead} key=${`g-${g.id}`} g=${g} rows=${rows} />` : null, ...rows.map(({ s, depth, g: at }, i) => {
        if (at !== (g ? g.id : "")) return null;
        const unread = s.id !== S.cur && s.seq > (S.seen[s.id] || 0);
        return html`<div key=${s.id} data-session=${s.id} class="srow ${s.id === S.cur ? "cur" : ""} ${s.closed ? "closed" : ""} ${depth ? "child" : ""}" style=${depth > 1 ? { marginLeft: `${depth * 14}px` } : null} onClick=${() => go(s.id)}
          draggable="true" onDragStart=${(e) => { dragged = s.id; e.dataTransfer.effectAllowed = "move"; e.dataTransfer.setData("text/plain", s.id); }} onDragOver=${(e) => dragOver(e, rows, i)} onDrop=${dropped} onDragEnd=${() => { dragged = null; set({ dropAt: null, dropGroup: null }); }}>
          <${SI} s=${s.status} />
          <div style="min-width:0">
            <div class="title">${s.title}</div>
            <div class="sub">${s.limit ? html`<span class="lim" title=${s.limit.text}>${limitOf(s).short}</span>` : s.runtime?.error && !s.live && !s.closed ? html`<span class="lim" title="Orchestrate could not start this session's agent; it tries again once the tool and folder are there">${s.runtime.error}</span>` : s.unheard?.length ? html`<span class="lim" title=${DEAF(s)}>not taking your messages</span>` : s.status === "working" && s.activity ? html`<span class="act">${s.activity.text}</span>` : s.status === "blocked" && s.why ? html`<span class="why" title=${s.why}>${s.why}</span>` : html`<span>${base(s.cwd)}</span><span>·</span><span>${ago(s.updated)}</span>`}</div>
            ${s.items ? html`<div class="mini"><${Progress} counts=${s.counts} /></div>` : null}
            ${S.settings.list_context ? html`<${ContextBar} c=${s.context} busy=${s.busy} />` : null}
          </div>
          <div class="right">${i < 9 ? html`<kbd>${i + 1}</kbd>` : null}${s.asks ? html`<button class="badge" title="Go to what needs you" onClick=${(e) => { e.stopPropagation(); needYou(s.id); }}>${s.asks}</button>` : unread ? html`<span class="unread" />` : null}${s.live ? html`<span class="dot live" title="live" />` : null}</div>
        </div>`;
      })])}
      ${S.groupAt ? html`<div class="dropline" style=${{ top: `${S.groupAt.y}px`, left: "4px" }} />` : null}
      ${S.dropAt ? html`<div class="dropline" style=${{ top: `${S.dropAt.y}px`, left: `${S.dropAt.x}px` }} />` : null}
      ${!rows.length ? html`<div class="empty">No sessions yet.<br />Press ${K("n")} to start one, or type <code>/orchestrate</code> in any agent session.</div>` : null}
    </div>
    ${closedCount ? html`<h6 class="closedtoggle" style="margin-bottom:12px" onClick=${() => set({ closed: !S.closed })}><span class="grow">${closedCount} closed</span><span class="mshow">${S.closed ? "hide" : "show"}</span><${Hot} k=".">${S.closed ? "hide" : "show"}<//></h6>` : null}
  </aside>`;
}

function Crumbs({ s }) {
  const chain = [];
  let p = s.parent;
  while (p) { const [psid, item] = p.split(":"), ps = S.sessions.find((x) => x.id === psid); if (!ps) break; chain.unshift({ ps, item }); p = ps.parent; }
  if (!chain.length) return null;
  return html`<div class="crumbs">${chain.map(({ ps, item }) => html`<button onClick=${() => go(ps.id)}>${ps.title}</button>${item ? html`<span>›</span><span>${item}</span>` : null}<span>›</span>`)}<${Hot} k="p">parent<//></div>`;
}

// the center keeps one slim bar so the board never moves when the selection changes; the full session info lives in the right pane
function SessionBar({ s }) {
  return html`<header class="shead slim">
    <${Crumbs} s=${s} />
    <h1><span class="t">${s.title}</span>${s.status === "input" ? html`<button class="pillbtn" title="Go to what needs you" onClick=${() => needYou(s.id)}><${Pill} s="input" /><${Hot} k="a">answer<//></button>` : html`<${Pill} s=${s.status} />`}<${LimitPill} s=${s} /><${AgentChip} s=${s} /><button class="mbtn minfo" title="Session chat, info and controls" onClick=${sessionPane}>${G.chat}</button></h1>
  </header>`;
}
// on a phone the session's own pane (its info, controls and chat) is a step in from the board, as a row's is
function sessionPane() { select(null); show("detail"); }
// what a session started here runs, always in view; a click brings up its model, effort, permission and restart controls, which
// sit above a long chat that the pane opens at its newest message
function AgentChip({ s }) {
  if (s.origin !== "gui" || !s.model) return null;
  const info = () => { sessionPane(); requestAnimationFrame(() => { const b = document.querySelector(".dscroll"); if (b) b.scrollTop = 0; }); };
  return html`<button class="agentchip ${s.unheard?.length ? "deaf" : newer(s) ? "upd" : ""}" title=${s.unheard?.length ? DEAF(s) : newer(s) ? `${provName(s.provider)} ${s.agent.installed} is installed: restart to update` : "Model, effort, permissions, restart"} onClick=${info}><code>${s.model}</code>${s.effort ? ` · ${s.effort}` : ""}${s.unheard?.length ? " · not taking messages" : newer(s) ? " · update" : ""}</button>`;
}
// a live Claude Code agent that has not logged taking words written to its stdin minutes ago (it does within a second, even mid
// tool call): it stopped acting on its input, as Claude Code 2.1.327 did after a skill reload; a restart gives them to it again
const DEAF = (s) => ((it) => `Claude Code has not taken ${s.unheard.join(", ")} from its input, minutes after orchestrate wrote ${it} there: it no longer acts on what it reads. A restart gives ${it} to it again.`)(s.unheard.length === 1 ? "it" : "them");
// who this session works with: its collab rooms and teammates, each a jump to their board when they are on orchestrate
function WorksWith({ s }) {
  const rooms = (S.collab?.rooms || []).filter((r) => r.members?.some((m) => m.orchestrate === s.id));
  if (!rooms.length) return null;
  return html`<div class="works">${rooms.map((r) => html`<div key=${r.id}>
    <div class="rh">${G.tree}<span>Works with</span><b>${r.name}</b>${r.paused ? html`<span class="pill s-blocked">paused</span>` : null}</div>
    ${r.goal ? html`<div class="goal">${r.goal}</div>` : null}
    <div class="children" style="margin-top:6px">${r.members.filter((m) => m.orchestrate !== s.id).map((m) => {
      const o = S.sessions.find((x) => x.id === m.orchestrate), tip = [m.name, m.focus, m.report && `${m.report.state}: ${m.report.text}`].filter(Boolean).join("\n");
      return html`<button class="chip ${o ? "" : "off"}" title=${tip} onClick=${() => o && go(o.id)}>${o ? html`<${SI} s=${o.status} sm />` : html`<span class="dot ${m.active ? "on" : ""}" />`}<span class="ell">${o ? o.title : m.name}</span>${o ? null : html`<span style="color:var(--faint)">not on orchestrate</span>`}</button>`;
    })}</div>
  </div>`)}</div>`;
}
// a started session's permission changes in place: Claude Code switches at once, Codex and Muse with their next turn
// an agent started before it could be switched into bypassPermissions restarts on its conversation for it, once the user confirms
const APPLIES = { now: "now", "after turn": "after its current turn", "next turn": "from its next turn", "next start": "when it next starts", restart: "after a restart" };
function Permissions({ s }) {
  // a session with no permission stored runs Claude Code in default, which is no longer its first mode
  const modes = S.meta.providers[s.provider].permissions, on = s.permission || (s.provider === "claude-code" ? "default" : modes[0]), [asking, setAsking] = useState(null);
  const send = async (permission, confirm = false) => {
    const r = await act({ kind: "permission", permission, confirm });
    if (!r) return;
    if (r.applies === "confirm") return setAsking(permission);
    setAsking(null);
    if (r.applies !== "unchanged") toast(`${permission} ${APPLIES[r.applies]}`);
    await loadSessions();
  };
  const pick = (e, permission) => { e.currentTarget.blur(); setAsking(null); if (permission !== on || s.switching) send(permission); };
  const want = asking || (s.switching === "needs restart" ? on : null);
  return html`<div class="permline"><span>Permissions</span><div class="seg" aria-label="Session permissions">${modes.map((o) => html`<button type="button" tabIndex="-1" class=${o === on ? "on" : ""} onClick=${(e) => pick(e, o)}>${o}</button>`)}</div></div>
    ${want ? html`<div class="permask"><div>This agent was started before it could switch into ${want} while running, so it needs a restart on its conversation: right away while it waits on a permission prompt, otherwise once its current turn ends.</div>
      <div class="btns"><button class="abtn primary" onClick=${() => send(want, true)}>Restart into ${want}</button>${asking ? html`<button class="abtn" onClick=${() => setAsking(null)}>Cancel</button>` : null}</div></div>` : null}`;
}
// a started session's model and effort change in place: Codex and Muse take them with their next turn; a live Claude Code agent
// restarts on its conversation for them, at once when idle, otherwise once its current turn ends
const RESTARTS = { now: "restarting on its conversation", "after turn": "restarts on its conversation once its current turn ends", "next turn": "from its next turn", "next start": "when it next starts" };
function Tuning({ s }) {
  const models = S.meta.providers[s.provider].models, model = models.find((m) => m.id === s.model);
  // the model it runs stays listed after a newer one of its class replaces it
  const ids = [...models.map((m) => m.id), ...(s.model && !model ? [s.model] : [])];
  const send = async (id, effort) => {
    const r = await act({ kind: "tune", model: id, effort });
    if (!r) return;
    if (r.applies !== "unchanged") toast(`${id}${effort ? ` · ${effort}` : ""}: ${RESTARTS[r.applies]}`);
    await loadSessions();
  };
  const row = (label, options, on, pick, shown = options) => html`<div class="permline"><span>${label}</span><div class="seg" aria-label=${`Session ${label.toLowerCase()}`}>${shown.map((o) => html`<button type="button" tabIndex="-1" class=${o === on ? "on" : ""} onClick=${(e) => { e.currentTarget.blur(); if (o !== on) pick(o); }}>${o}</button>`)}<${More} rest=${options.filter((o) => !shown.includes(o))} pick=${pick} /></div></div>`;
  return html`${row("Model", ids, s.model, (id) => send(id, s.effort && effortFor(models.find((m) => m.id === id), s.effort)), pinned(s.provider, ids, s.model))}
    ${model?.efforts.length ? row("Effort", model.efforts, s.effort, (effort) => send(s.model, effort)) : null}`;
}
// a live Claude Code agent restarts on its conversation: how a Claude Code update reaches it (Codex and Muse start afresh each turn)
const restartSession = async () => { const r = await act({ kind: "restart" }); if (r) { toast(`Session ${RESTARTS[r.applies]}`); await loadSessions(); } };
const newer = (s) => s.agent?.running && s.agent.installed && s.agent.installed !== s.agent.running;
// a joined session moves into orchestrate: its terminal agent ends and the same conversation continues headless here, after the
// user has seen what ends and what it continues with
const movable = (s) => s.origin !== "gui" && !s.closed && ["claude-code", "codex", "antigravity"].includes(s.provider);
const planMove = async (s) => { try { set({ moving: { id: s.id, plan: await api.get(`/api/session/${s.id}/move`) } }); } catch (e) { fail(e); } };
function MoveBox({ plan }) {
  const [busy, setBusy] = useState(false), close = () => set({ moving: null });
  const go = async () => { setBusy(true); const r = await act({ kind: "move" }); setBusy(false); close(); if (r) { toast("Moved into orchestrate"); await loadSessions(); } };
  if (plan.blocked) return html`<div class="permask"><div>${plan.blocked}.</div><div class="btns"><button class="abtn" onClick=${close}>OK</button></div></div>`;
  const agent = provName(plan.provider);
  const how = html`<code>${plan.model}</code>${plan.effort ? ` · ${plan.effort}` : ""} · ${plan.permission}`;
  return html`<div class="permask"><div>Move this session into orchestrate? ${plan.pid ? html`This ends the ${agent} agent in its terminal (pid ${plan.pid}${plan.version ? `, ${agent} ${plan.version}` : ""}) and continues the same conversation headless here with ${how}.${plan.busy ? " It is in the middle of a turn: that turn stops, and the agent is told to continue here." : ""}` : html`No terminal runs it now; the same conversation continues headless here with ${how}.`} Don't resume it in a terminal while it runs here.</div>
    <div class="btns"><button class="abtn primary" disabled=${busy} onClick=${go}>${busy ? "Moving…" : "Move it here"}</button><button class="abtn" disabled=${busy} onClick=${close}>Cancel</button></div></div>`;
}

// the session's name, edited in place: Enter or leaving the field saves, Esc keeps the old one
function Title({ s }) {
  if (S.renaming !== s.id) return html`<h2 onDblClick=${() => set({ renaming: s.id })} title=${s.named ? "Your name for it · double-click or F2 to rename" : "Double-click or F2 to rename"}>${s.title}</h2>`;
  const save = (e) => { const t = e.currentTarget.value.trim(); if (e.currentTarget.dataset.done) return; e.currentTarget.dataset.done = 1; set({ renaming: null }); if (t && t !== s.title) act({ kind: "rename", session: s.id, title: t }, "Renamed"); };
  const key = (e) => { e.stopPropagation(); if (e.key === "Enter") { e.preventDefault(); save(e); } if (e.key === "Escape") { e.preventDefault(); e.currentTarget.dataset.done = 1; set({ renaming: null }); } };
  return html`<input class="rename" aria-label="Session name" value=${s.title} maxLength="200" ref=${(el) => el && document.activeElement !== el && (el.focus(), el.select())} onKeyDown=${key} onBlur=${save} />`;
}
function SessionInfo({ s, d }) {
  const kids = childrenOf(s.id), counts = s.counts || {}, lim = limitOf(s);
  const runtime = s.origin === "gui" ? (s.live ? (s.busy ? "running a turn" : "live, idle") : (d.runtime?.state === "failed" ? d.runtime.error ? `${d.runtime.error} · tries again once it is found` : `failed (exit ${d.runtime.code})` : d.runtime?.state === "idle" ? "ready · your next message starts a turn" : "stopped")) : s.provider === "codex" ? (s.wake?.startsWith("collab") ? `joined · run by ${s.wake}: a message asks collab for a turn` : s.wake === "daemon" ? "joined · a message wakes the thread through Codex's daemon" : s.live ? "joined · Codex running (messages arrive at its next turn)" : "joined · driven by codex exec (messages wait for its next turn)") : (s.live ? "joined · reachable" : "joined · offline (messages wait in its inbox)");
  return html`<div class="sinfo">
    <div class="actions">
      ${s.origin === "gui" && s.live ? html`<button class="abtn" onClick=${() => act({ kind: "stop" }, "Stopping…")}>${K("x")} Stop</button>` : null}
      ${s.agent ? html`<button class="abtn ${newer(s) ? "primary" : ""}" title=${newer(s) ? `Restart on its conversation into ${provName(s.provider)} ${s.agent.installed}` : "Start the agent again on its conversation"} onClick=${restartSession}>${K("⇧", "R")} ${newer(s) ? `Restart into ${s.agent.installed}` : "Restart"}</button>` : null}
      ${s.origin === "gui" && !s.live && !s.closed && s.runtime?.state !== "idle" ? html`<button class="abtn" onClick=${() => act({ kind: "resume" }, "Resuming…")}>${K("r")} Resume</button>` : null}
      <button class="abtn" onClick=${() => closeOrReopen(s)}>${K("⇧", "X")} ${s.closed ? "Reopen" : "Close"}</button>
      <button class="abtn" title="Give the session a name of your own; an agent's later title no longer replaces it" onClick=${() => set({ renaming: s.id })}>${K("F2")} Rename</button>
      <button class="abtn" title="Put the session in one of your groups in the list; agents never see groups" onClick=${() => set({ overlay: { kind: "group" } })}>${K("m")} ${groupName(s) ? `Group · ${groupName(s)}` : "Group"}</button>
      ${movable(s) ? html`<button class="abtn" title="End its terminal agent and continue the same conversation here, so restart, model and effort work on it" onClick=${() => planMove(s)}>Move into orchestrate</button>` : null}
    </div>
    ${S.moving?.id === s.id && movable(s) ? html`<${MoveBox} plan=${S.moving.plan} />` : null}
    <div class="metaline">
      <span class="m"><span class="dot ${s.live ? "live" : ""}" />${runtime}</span>
      <span class="m">${s.provider}${s.agent?.running ? ` ${s.agent.running}` : ""}${s.model ? html` · <code>${s.model}</code>` : null}${s.effort ? ` · ${s.effort}` : ""}</span>
      ${newer(s) ? html`<span class="m upd">${provName(s.provider)} ${s.agent.installed} is installed: restart to update</span>` : null}
      <span class="m"><code>${home(s.cwd)}</code></span>
      <span class="m"><code>${s.id}</code></span>
      ${s.provider_session ? html`<button class="m sidcopy" title=${`${provName(s.provider)}'s own session id${s.provider === "claude-code" ? ` (claude --resume ${s.provider_session})` : ""}: click to copy`} onClick=${() => copyText(s.provider_session)}>${provName(s.provider)} <code>${s.provider_session}</code></button>` : null}
      ${d.runtime?.cost ? html`<span class="m">$${d.runtime.cost.toFixed(2)}</span>` : null}
    </div>
    ${S.settings.panel_context ? html`<${ContextBar} c=${s.context} busy=${s.busy} big />` : null}
    <${SessionUsage} s=${s} />
    ${S.settings.panel_context && s.origin === "gui" && s.provider === "claude-code" && !s.closed && s.context ? html`<div class="btns ctxbtns"><button class="abtn" disabled=${s.busy} title=${s.busy ? "A turn is running; compact once it ends" : "Run Claude Code's /compact now: the conversation is summarized and continues from the summary"} onClick=${() => act({ kind: "compact" }, "Compacting…")}>Compact now</button></div>` : null}
    ${s.origin === "gui" && S.meta.providers?.[s.provider] ? html`<${Tuning} s=${s} /><${Permissions} s=${s} />` : null}
    ${s.unheard?.length ? html`<div class="limitline">${G.clock}<div>${DEAF(s)} A turn it may still run stops.<div class="btns resetbtn"><button class="abtn primary" onClick=${restartSession}>Restart and resend</button></div></div></div>`
      : s.switching?.startsWith("restarting") ? html`<div class="permask"><div>Restarts on its conversation once its current turn ends${s.switching === "restarting at prompt" ? ", or at its next permission prompt" : ""}.</div></div>` : null}
    ${lim?.released ? html`<div class="limitline">${G.clock}<div>Usage reset at ${lim.released}. ${s.origin === "gui" ? "The turn the limit stopped can carry on." : "Send a message to continue."}${s.origin === "gui" && !s.busy ? html`<div class="btns resetbtn"><button class="abtn primary" onClick=${() => act({ kind: "resume" }, "Continuing…")}>Continue</button></div>` : null}</div></div>`
      : lim ? html`<div class="limitline">${G.clock}<div>Stopped by the usage limit at ${lim.hit}. ${lim.wait ? (s.pending ? `${s.pending} message${s.pending === 1 ? " waits" : "s wait"} and go${s.pending === 1 ? "es" : ""} out at ${lim.go}, after it resets${sooner(s)}.` : `Messages you send wait and go out at ${lim.go}, after it resets${sooner(s)}.`) : lim.released ? `Your usage was reset at ${lim.released}; send a message to continue.` : lim.at ? `The limit reset at ${lim.at}; send a message to continue.` : "The notice names no reset time, so messages go out right away."}<div class="notice">${lim.title}</div>${lim.wait && s.provider === "codex" ? html`<${CodexReset} key=${s.id} />` : lim.wait ? html`<div class="btns resetbtn"><${Lift} s=${s} cls="abtn" label=${s.pending ? "Usage is back · send now" : "Usage is back · continue"} /></div>` : null}</div></div>` : null}
    <div class="activity">${s.status === "working" || s.busy ? html`<${SI} s="working" sm />` : null}${s.activity && !["done", "closed"].includes(s.status) ? html`<span class="txt" key=${s.activity.at}>${s.activity.text}</span><span style="color:var(--faint)">· ${ago(s.activity.at)}</span>` : html`<span style="color:var(--faint)">${s.items ? `${counts.done || 0} of ${s.items} done` : "No items yet"}</span>`}</div>
    ${s.items ? html`<div style="margin-top:10px"><${Progress} counts=${counts} big /></div>` : null}
    ${kids.length ? html`<div class="children">${kids.map((k) => html`<button class="chip" onClick=${() => go(k.id)}><${SI} s=${k.status} sm /><span class="ell">${k.title}</span></button>`)}</div>` : null}
    <${WorksWith} s=${s} />
  </div>`;
}

// several open questions read as one stack: the one in focus (else the oldest) is open, the rest are one line each
function Questions({ list, d, here }) {
  const open = list.find((a) => a.id === S.askFocus) || list[0];
  return list.map((a) => a === open ? html`<${Question} key=${a.id} a=${a} d=${d} here=${here} />` : html`<${QuestionLine} key=${a.id} a=${a} d=${d} />`);
}
function QuestionLine({ a, d }) {
  const r = repliedSince(d, a);
  return html`<button class="qline" data-ask=${a.id} onClick=${() => set({ askFocus: a.id })}>
    <${SI} s="input" sm /><code>${a.id}</code>${a.target ? html`<span class="on">on ${a.target}</span>` : null}<span class="ell">${a.text}</span>
    ${r ? html`<span class="since" title="You commented after this was asked; it may be settled">you replied since</span>` : null}<span class="age">${ago(a.at)}</span></button>`;
}
function nextAsk(a, d) {
  const list = openAsks(d), i = list.findIndex((x) => x.id === a.id), o = ordered().map((r) => r.s), k = o.findIndex((x) => x.id === S.cur);
  if (list.length > 1) return { label: "Next question", run: () => needYou(S.cur, list[(i + 1) % list.length].id) };
  const s = [...o.slice(k + 1), ...o.slice(0, k)].find((x) => x.status === "input" && !x.closed);
  return s && { label: `Next: ${s.title}`, run: () => needYou(s.id) };
}
// here: the row whose results the pane already shows under the card, so the card leaves them out
function Question({ a, d, here }) {
  const focus = S.askFocus === a.id, pick = S.askPick[a.id] || [], target = a.target && d.items[a.target];
  const note = useRef(), ctx = lead(d, a), ev = evidence(d, a).filter((x) => x.target !== here), pics = ev.filter(isPic), docs = ev.filter((r) => !isPic(r)), r = repliedSince(d, a), many = openAsks(d).length > 1;
  const peek = (x) => (e) => { e?.stopPropagation(); lookEvidence(a, ev, ev.indexOf(x)); }, next = NARROW.matches && nextAsk(a, d);
  return html`<div class="qcard ${a.kind} ${focus ? "focus" : ""}" data-ask=${a.id} onClick=${() => !focus && set({ askFocus: a.id })}>
    <div class="qh"><${SI} s="input" sm />${ASK_LABEL[a.kind]} <code>${a.id}</code> · ${a.actor !== "agent" ? html`<span class="who">${a.actor}</span>` : null}${target ? html`on <b style="color:var(--dim)">${target.id} ${target.title}</b>` : "for the session"}<span style="margin-left:auto">${a.expires ? html`<span class="qexp" title=${`Closes by itself at ${new Date(a.expires).toLocaleString()} if not done by then`}>expires ${new Date(a.expires).toLocaleString()} · </span>` : null}${ago(a.at)}</span>${!focus ? html`<span class="kh">${K("a")} answer</span>` : null}
      ${a.kind !== "permission" ? html`<button class="qx" title=${a.kind === "action" ? "No longer needed (⌫): the agent is told" : "Dismiss without answering (⌫): the agent is told"} onClick=${(e) => { e.stopPropagation(); dismiss(a); }}>×</button>` : null}</div>
    ${r ? html`<div class="qsince">You commented on ${a.target || "the session"} after this was asked (${ago(r.at)}). If that settled it, dismiss it.</div>` : null}
    <div class="qt md" dangerouslySetInnerHTML=${{ __html: refs(esc(a.text)) }} />
    ${pics.length ? html`<div class="qpics">${pics.map((x) => html`<button key=${x.id} class="qpic" title=${`${x.id} · ${x.caption || x.name}`} onClick=${peek(x)}><span class="th">${thumbOf(x, x.name)}</span><span class="cp"><b>${x.id}</b> ${x.caption || x.name}</span></button>`)}</div>` : null}
    ${docs.length ? html`<div class="rrow">${docs.map((x) => html`<${ResultChip} key=${x.id} a=${x} tag onOpen=${peek(x)} />`)}</div>` : null}
    ${a.detail ? html`<${Md} text=${a.detail} cls="qd" />` : null}
    ${ctx.length ? html`<div class="qctx"><div class="qcl">In the thread on ${a.target || "the session"} since you last wrote there</div>${ctx.map((c) => html`<div key=${c.id} class="qcm"><div class="qch"><span dangerouslySetInnerHTML=${{ __html: refLink(d.summary.id, c.id, c.id) || c.id }} />${c.actor !== "agent" ? html`<span>${c.actor}</span>` : null}<span>${ago(c.at)}</span></div><${Md} text=${c.text} /></div>`)}</div>` : null}
    ${a.kind === "secret" ? html`<${SecretFields} a=${a} />` : null}
    ${a.kind !== "secret" && a.options.length ? html`<div class="opts">${a.options.map((o, i) => html`<button class="opt ${pick.includes(o) ? "on" : ""}" onClick=${(e) => { e.stopPropagation(); if (!a.multi) return answer(a, [o], note.current?.value || ""); S.askPick[a.id] = pick.includes(o) ? pick.filter((x) => x !== o) : [...pick, o]; paint(); }}>${focus && i < 9 ? html`<kbd>${i + 1}</kbd>` : null}${o}</button>`)}</div>` : null}
    ${a.kind !== "secret" && (focus || !a.options.length) ? html`<div class="note"><input ref=${note} placeholder=${a.kind === "action" ? "Optional note: what you saw, why you can't" : a.options.length ? "Optional note" : "Your answer"} onKeyDown=${(e) => { if (e.key === "Enter") { e.preventDefault(); answer(a, pick, e.target.value); } if (e.key === "Escape") { e.target.blur(); set({ askFocus: null }); } }} /><button class="abtn primary" onClick=${(e) => { e.stopPropagation(); answer(a, pick, note.current?.value || ""); }}>Send ${K("↵")}</button></div>` : null}
    ${focus && a.kind !== "secret" ? html`<div style="margin-top:8px;color:var(--faint);font-size:11.5px;display:flex;flex-wrap:wrap;gap:6px 14px"><${Hot} k=${a.options.length ? ["1", "…", String(Math.min(9, a.options.length))] : "Tab"}>${a.multi ? "toggle" : "choose"}<//><${Hot} k="Tab">note<//><${Hot} k="↵">send<//>${ev.some((x) => !outside(x)) ? html`<${Hot} k="Space">results<//>` : null}${many ? html`<${Hot} k="a">next question<//>` : null}${a.kind !== "permission" ? html`<${Hot} k="⌫">dismiss<//>` : null}<${Hot} k="Esc">later<//></div>` : null}
    ${next ? html`<button class="mnext" onClick=${(e) => { e.stopPropagation(); next.run(); }}><span>${next.label}</span>${G.back}</button>` : null}
  </div>`;
}

// a credential card: its values go from this form straight into the keychain of the computer orchestrate runs on; the agent, the board
// and the archive only ever see the names. A name that reads like a user name shows as you type it
function SecretFields({ a }) {
  const form = useRef(), [busy, setBusy] = useState(false), user = (n) => /user|login|account|email/i.test(n);
  const save = async (e) => {
    e.preventDefault(); e.stopPropagation();
    const values = Object.fromEntries(a.options.map((n) => [n, form.current.elements[n].value]));
    if (Object.values(values).some((v) => !v)) return toast("Fill in every field", true);
    setBusy(true);
    try { await api.post("/api/credentials", { session: S.cur, ask: a.id, set: values }); form.current.reset(); toast("Saved in the keychain; the agent learns only that it is set"); loadDetail(S.cur); } catch (err) { fail(err); }
    setBusy(false);
  };
  return html`<form class="secret" ref=${form} onSubmit=${save} onClick=${(e) => e.stopPropagation()}>
    ${a.options.map((n) => html`<label key=${n}><code>${n}</code><input name=${n} type=${user(n) ? "text" : "password"} autocomplete=${user(n) ? "username" : "current-password"} autocapitalize="off" spellcheck="false" /></label>`)}
    <div class="shint">${G.lock}<span>Goes straight into this computer's keychain. The agent only learns that it is set.</span></div>
    <button class="abtn primary" disabled=${busy}>Save in keychain</button>
  </form>`;
}

const linkLabel = (url) => {
  try {
    const u = new URL(url), m = u.pathname.match(/\/(pull|issues|commit)\/([0-9a-f]+)/);
    if (u.hostname === "github.com" && m) return m[1] === "commit" ? `commit ${m[2].slice(0, 7)}` : `${m[1] === "pull" ? "PR" : "issue"} #${m[2]}`;
    return u.hostname.replace(/^www\./, "");
  } catch { return url; }
};
// the small preview of a result everywhere: images as themselves, videos as their first frame with a play badge, others as a glyph
const thumbOf = (a, alt = "") => a.kind === "image" ? html`<img src=${blobUrl(a)} alt=${alt} loading="lazy" />`
  : a.kind === "video" ? html`<span class="vthumb"><video src=${blobUrl(a) + "#t=0.1"} preload="metadata" muted playsinline />${G.play}</span>`
  : a.kind === "link" ? G.link : a.kind === "app" ? G.play : a.kind === "pdf" ? G.pdf : a.kind === "html" ? G.page : G.file;
function ResultChip({ a, on, onOpen, tag }) {
  const label = a.kind === "link" ? linkLabel(a.url) : a.caption || a.name;
  return html`<button class="rchip k-${a.kind} ${on ? "on" : ""}" title=${a.kind === "link" ? a.url : a.kind === "app" ? appTitle(a) : a.name} onClick=${(e) => { e.stopPropagation(); onOpen(); }}>
    ${thumbOf(a)}<span>${tag ? html`<b class="tag">${a.id}</b>` : null}${label}</span></button>`;
}

// a row's results on one line, newest first: as many as fit, the picked one always among them, +N for the rest
const CHIP_MIN = 180, GAP = 6, MORE_W = 52;
// one observer for every result line: an observer per row lays the whole board out again for each row it reports
const widths = new WeakMap(), lines = new ResizeObserver((es) => es.forEach((e) => widths.get(e.target)?.(Math.round(e.contentRect.width))));
function RowResults({ results, kids, ri, open }) {
  const box = useRef(), [w, setW] = useState(0);
  useLayoutEffect(() => { const el = box.current; widths.set(el, setW); lines.observe(el); return () => lines.unobserve(el); }, []);
  const slots = (room) => Math.floor((room + GAP) / (CHIP_MIN + GAP)) - kids.length;
  const n = results.length <= slots(w) ? results.length : Math.min(results.length, Math.max(1, slots(w - MORE_W - GAP))), first = [...Array(n).keys()];
  const shown = ri < n || !results[ri] ? first : [...first.slice(0, -1), ri], more = results.length - shown.length, chips = Math.max(1, shown.length + kids.length);
  const each = Math.min(320, Math.floor((w - (more ? MORE_W + GAP : 0) - GAP * (chips - 1)) / chips));
  return html`<div class="rrow line" ref=${box} style=${{ "--each": `${each}px` }}>
    ${kids.map((k) => html`<button class="rchip k-session" title=${k.title} onClick=${(e) => { e.stopPropagation(); go(k.id); }}><${SI} s=${k.status} sm /><span>${k.title}</span></button>`)}
    ${shown.map((k) => html`<${ResultChip} key=${results[k].id} a=${results[k]} on=${k === ri} onOpen=${() => open(k)} />`)}
    ${more ? html`<button class="rchip more" title="${more} more: select the row, then → or Space" onClick=${(e) => { e.stopPropagation(); open(ri >= n ? n - 1 : n); }}>+${more}</button>` : null}
  </div>`;
}
// a row takes only what it shows, not the board, so Board can keep its drawing while none of that changed
function ItemRow({ i, depth, eff, p, sel, ri, comments, results, kids, unread }) {
  const fresh = !!p, pick = () => { select(i.id); show("detail"); };
  const open = (n) => { S.sel[S.cur] = i.id; S.res[resKey(i.id)] = n; openSelected(); };
  return html`<div class="irow st-${eff} ${sel ? "sel" : ""} ${unread ? "unseen" : ""} ${fresh && p.kind === "new" ? "enter" : ""}" data-item=${i.id} style=${depth ? { marginLeft: `${depth * 22}px` } : null} onClick=${pick}>
    ${fresh ? html`<span class="flash ${p.kind === "new" ? "new" : ""}" key=${p.n} />` : null}
    <div class="ind"><${SI} s=${eff} /></div>
    <div class="body">
      <div class="tt"><span class="name">${i.title}</span>${!["agent", "user"].includes(i.actor) ? html`<span class="who"><span class="avatar sub" style="width:12px;height:12px;font-size:7px">${initials(i.actor)}</span>${i.actor}</span>` : null}</div>
      ${i.why ? html`<div class="why s-${i.status}" title=${i.why}>${i.why}</div>` : i.description ? html`<div class="desc">${i.description.split("\n").find((l) => l.trim()).replace(/\*\*|__|`|^#+\s*|^[-*]\s+/g, "")}</div>` : null}
    </div>
    ${results.length || kids.length ? html`<${RowResults} results=${results} kids=${kids} ri=${ri} open=${open} />` : null}
    <div class="tail">
      ${eff === "input" ? html`<span class="pill s-input">needs you</span>` : null}<${Eta} it=${i} />
      ${comments ? html`<span class="n">${G.chat}${comments}</span>` : null}
      ${unread ? html`<span class="udot" title="Changed since you last looked" />` : null}${i.archived && i.archived_by && i.archived_by !== "user" ? html`<span title="Archived by ${i.archived_by} after you had read it">archived by ${i.archived_by}</span>` : null}
      <span class="id">${i.id}</span><span>${ago(i.updated)}</span>
      ${depth ? null : html`<button class="arch" title=${i.archived ? "Bring back to current (e)" : "Archive this row and everything under it (e)"} onClick=${(e) => { e.stopPropagation(); archive(false, i.id); }}>${i.archived ? G.unarchive : G.archive}</button>`}
    </div>
  </div>`;
}

// what a row shows, and its drawing: a row draws again only when that changed, so j and k redraw two rows, not the board
const drawn = new Map();
function rowOf(d, sid, unseen, { i, depth }) {
  const p = S.pulses[i.id], sel = S.sel[S.cur] === i.id, e = etaOf(i), key = `${sid}:${i.id}`;
  const v = { i, depth, eff: d.effective[i.id], p: p && Date.now() - p.at < 1600 ? p : null, sel, ri: sel ? resIdx(i.id) : -1, comments: lookup(d).comments.get(i.id)?.length || 0, results: resultsFor(d, i.id), kids: childrenOf(sid, i.id), unread: unseen.has(i.id) };
  const shows = JSON.stringify([i.updated, i.archived, i.archived_by, i.wake, i.suspended, i.missed, ago(i.updated), e && [e.text, e.title], v.p && [v.p.kind, v.p.n], v.results.map((a) => a.id), v.kids.map((k) => [k.id, k.title, k.status]), depth, v.eff, sel, v.ri, v.comments, v.unread, onHost()]);
  if (drawn.get(key)?.[0] !== shows) drawn.set(key, [shows, html`<${ItemRow} key=${i.id} ...${v} />`]);
  return drawn.get(key)[1];
}
function relevant(d) {
  const rows = navRows(d), eff = d.effective;
  return [...rows].reverse().find((r) => eff[r.i.id] === "input")?.i.id || [...rows].reverse().find((r) => eff[r.i.id] === "working")?.i.id || rows[rows.length - 1]?.i.id;
}
// the board follows its newest rows while you are at the bottom. Scrolling up, or selecting an older row, stops following; a
// "Latest" button then shows how many rows arrived below and jumps back (as do ⌘↓ and Esc). Content that grows late, like
// thumbnails loading, keeps a following board at the bottom.
function Board({ s, d }) {
  const { archived, current } = boardRows(d), asks = openAsks(d), box = useRef(), stack = useRef(), pinned = useRef(true), sel = S.sel[S.cur];
  const [away, setAway] = useState(null), total = archived.length + current.length;  // away: the row count when following stopped
  const follow = () => { const b = box.current; pinned.current = true; setAway(null); if (b) b.scrollTop = b.scrollHeight; };
  useLayoutEffect(() => { const ro = new ResizeObserver(() => { const b = box.current; if (b && pinned.current) b.scrollTop = b.scrollHeight; }); ro.observe(stack.current); ro.observe(box.current); return () => ro.disconnect(); }, []);
  useLayoutEffect(() => { if (!sel) follow(); }, [sel]);
  followLatest = follow;
  let n;
  const unseen = new Set(d.unread), rowsOf = (list) => html`<div class="items">${list.map((r) => rowOf(d, s.id, unseen, r))}</div>`;
  useLayoutEffect(() => {
    const b = box.current, r = S.restore?.cur === s.id && S.restore.scroll;
    if (!b) return;
    pinned.current = !r || r.pinned;
    b.scrollTop = pinned.current ? b.scrollHeight : r.top;
    setAway(pinned.current ? null : total);
    if (r) S.restore.scroll = null;
  }, [s.id]);
  useLayoutEffect(() => {
    const b = box.current, el = b?.querySelector(`[data-item="${sel}"]`);
    if (!el) return;
    const r = el.getBoundingClientRect(), v = b.getBoundingClientRect();
    if (r.top < v.top + 8 || r.bottom > v.bottom - 8) el.scrollIntoView({ block: "nearest" });
  }, [sel]);
  const onScroll = (e) => {
    const b = e.currentTarget, at = b.scrollHeight - b.scrollTop - b.clientHeight < 40;
    if (at !== pinned.current) { pinned.current = at; setAway(at ? null : total); }
  };
  const fresh = away === null ? 0 : Math.max(0, total - away);
  return html`<div class="boardwrap"><div class="scroll anchored" ref=${box} onScroll=${onScroll}><div class="stack" ref=${stack}>
    ${archived.length ? html`<section class="section archive"><h5>Archive · ${archived.length}<span class="hint">archived rows · ${K("e")} brings one back · new activity does too</span></h5>${rowsOf(archived)}</section>` : null}
    <section class="section current">
      <h5>Current · ${current.length}${(n = finishedRows(d).length) ? html`<button class="cleanup" onClick=${() => archive(true)}>${G.archive}Archive ${n} finished ${K("⇧", "E")}</button>` : null}<span style="margin-left:auto;display:flex;gap:12px;text-transform:none;letter-spacing:0;font-weight:500"><${Hot} k=${["j", "k"]}>row<//><${Hot} k=${["←", "→"]}>result<//><${Hot} k="Space">preview<//><${Hot} k="c">comment<//><${Hot} k="s">status<//><${Hot} k="e">archive<//>${sel ? html`<${Hot} k="Esc">session<//>` : null}</span></h5>
      ${rowsOf(current)}
      ${!current.length && archived.length ? html`<div class="empty" style="padding:14px 8px">Nothing current. Archived rows are above.</div>` : null}
      ${!current.length && !archived.length ? html`<div class="empty">The agent has not published items yet.<br />Items appear here as it works: <code>convos orchestrate add "…"</code></div>` : null}
    </section>
    ${asks.length ? html`<section class="section"><h5><${SI} s="input" sm />Needs you · ${asks.length}</h5><${Questions} list=${asks} d=${d} /></section>` : null}
  </div></div>
  ${away !== null ? html`<button class="latest ${fresh ? "fresh" : ""}" onClick=${() => { move(1e9); follow(); }}>${fresh ? `${fresh} new ${fresh === 1 ? "row" : "rows"} below` : "Latest"}<span class="arrow">↓</span>${K("⌘", "↓")}</button>` : null}
  </div>`;
}

function Result({ a, target, i, on }) {
  const [text, setText] = useState(null);
  useEffect(() => { if (a.kind === "markdown" || a.kind === "text") textOf(a).then(setText).catch(() => setText("(unavailable)")); }, [a.hash]);
  if (a.kind === "app") return html`<button class="res app ${on ? "focus" : ""}" title=${appTitle(a)} onClick=${() => launchApp(a)}><div class="thumb">${G.play}${remote() ? html`<small>${onHost().trim()}</small>` : null}</div><div class="cap">${a.caption || a.name}</div></button>`;
  if (a.kind === "link") return html`<a class="res ${on ? "focus" : ""}" href=${a.url} target="_blank" rel="noopener noreferrer"><div class="thumb">${G.link}</div><div class="cap" title=${a.url}>${a.caption || a.name}</div></a>`;
  if (a.kind === "markdown" || a.kind === "text") return html`<div class="res wide ${on ? "focus" : ""}"><div class="cap" style="display:flex;gap:6px;cursor:pointer" onClick=${() => openResult(target, i)}>${a.name}${a.caption ? html`<span class="ell" style="color:var(--faint)">· ${a.caption}</span>` : null}${text !== null && !partial(a) ? html`<button class="copy" title="Copy its contents" onClick=${(e) => { e.stopPropagation(); copyText(readable(a, text)); }}>Copy</button>` : null}</div><div class="mdbox">${text === null ? "…" : a.kind === "markdown" ? html`<${Md} text=${text} />` : isTable(a) ? html`<${Table} a=${a} text=${text} rows=${5} />` : html`<pre style="margin:0;white-space:pre-wrap;font:11.5px var(--mono)">${readable(a, text)}</pre>`}</div></div>`;
  return html`<button class="res ${on ? "focus" : ""}" onClick=${() => openResult(target, i)}><div class="thumb">${thumbOf(a, a.name)}</div><div class="cap" title=${a.name}>${a.caption || a.name}</div></button>`;
}
function Results({ d, target }) {
  const list = resultsFor(d, target), on = Math.min(list.length - 1, resIdx(target));
  if (!list.length) return null;
  return html`<section class="dsec"><h5>Results · ${list.length}<span style="margin-left:auto;display:flex;gap:12px;text-transform:none;letter-spacing:0;font-weight:500"><${Hot} k=${["←", "→"]}>select<//><${Hot} k="Space">preview<//></span></h5><div class="results">${list.map((a, i) => html`<${Result} key=${a.id} a=${a} target=${target} i=${i} on=${i === on} />`)}</div></section>`;
}

function deliveryNote(c, s, d) {
  if (c.sending) return html`<span class="state q">sending…</span>`;
  // ✓ sent: handed to the session's channel; ✓✓ received: the agent's own transcript shows it, so it is in the agent's context
  if (c.delivered && d.received?.includes(c.id)) return html`<span class="state d" title="The agent has it: its transcript shows it">✓✓ received</span>`;
  // codex queue parks a message until the thread's next turn
  if (c.delivered && s.unheard?.includes(c.id)) return html`<span class="state q" title=${DEAF(s)}>✓ sent · not taken</span>`;
  if (c.delivered && d.received && s.provider === "codex") return html`<span class="state q" title="In Codex's queue: the thread takes it when its next turn starts">queued</span>`;
  if (c.delivered) return html`<span class="state s" title=${d.received ? "Handed to the session; ✓✓ once the agent has it in its context" : "Handed to the session"}>✓ sent</span>`;
  const l = limitOf(s);
  if (l?.wait) return html`<span class="state q" title=${l.title}>waits for the usage limit to reset (${l.at})</span>`;
  return html`<span class="state q">${s.origin === "gui" ? "queued" : s.live ? "delivering…" : "waits for the agent"}</span>`;
}
// chat is conversation, not record (rows and results hold what lasts), so a thread shows its newest messages and pages back on request
const CHAT_PAGE = 10;
function Thread({ d, s, target }) {
  const all = commentsFor(d, target), byId = Object.fromEntries(Object.values(d.comments).map((c) => [c.id, c])), key = `${s.id}:${target || ""}`;
  if (!all.length) return html`<div class="empty" style="padding:16px 8px">No messages yet. ${K(target ? "c" : "⇧", ...(target ? [] : ["C"]))} to write one.</div>`;
  const list = all.slice(-(S.shown[key] || CHAT_PAGE)), hidden = all.length - list.length;
  return html`<div class="thread">${hidden ? html`<button class="earlier" onClick=${() => { holdDetail(); S.shown[key] = list.length + CHAT_PAGE; paint(); }}>Show ${Math.min(hidden, CHAT_PAGE)} earlier<span>${hidden} not shown</span></button>` : null}${list.map((c) => html`<div class="msg ${c.actor === "user" ? "user" : ""}" key=${c.id + c.at} data-c=${c.id}>
    <div class="mh">${c.actor !== "user" ? html`<span class="avatar ${c.actor === "agent" ? "agent" : c.actor === "orchestrate" ? "sys" : "sub"}">${initials(c.actor)}</span>` : null}<span>${c.actor === "user" ? "you" : c.actor}</span>${c.by ? html`<button class="from" title="Written by another session's agent; this session's agent got it like your words, and answers in that session" onClick=${() => go(c.by)}>from ${S.sessions.find((x) => x.id === c.by)?.title || c.by}</button>` : null}<span>· ${ago(c.at)}</span>${c.actor === "user" ? deliveryNote(c, s, d) : null}</div>
    <div class="bub">${c.reply_to && byId[c.reply_to] ? html`<div class="quote">${byId[c.reply_to].text}</div>` : null}${c.text ? html`<${Md} text=${c.text} />` : null}
      ${c.files?.length ? html`<div class="cimgs">${c.files.map((f, n) => html`<button key=${n} title=${f.name} onClick=${() => set({ overlay: { kind: "look", files: c.files, i: n, from: c } })}><img src=${blobUrl(f)} alt=${f.name} loading="lazy" /></button>`)}</div>` : null}</div>
  </div>`)}</div>`;
}

// what # can point at from the composer: rows (newest first), results, open questions, other sessions
function refCandidates(q) {
  const d = det(); if (!d) return [];
  const all = [...navRows(d).reverse().map(({ i }) => ({ id: i.id, label: i.title, icon: d.effective[i.id] })), ...Object.values(d.attachments).reverse().map((a) => ({ id: a.id, label: a.caption || a.name || a.url, kind: a.kind })),
    ...openAsks(d).map((a) => ({ id: a.id, label: a.text, icon: "input" })), ...S.sessions.filter((x) => x.id !== S.cur && !x.closed).map((x) => ({ id: x.id, label: x.title, icon: x.status }))];
  const t = q.toLowerCase();
  return all.filter((c) => !t || c.id.startsWith(t) || c.label.toLowerCase().includes(t)).slice(0, 8);
}
function Composer({ s, target, label }) {
  const key = `${s.id}:${target || ""}`, ref = useRef(), [focus, setFocus] = useState(false), [pick, setPick] = useState(null), [typed, setTyped] = useState(false);
  const pending = S.attach[key] || [], picker = useRef(), lim = limitOf(s);
  const submit = () => { const text = (S.drafts[key] || "").trim(); if (!text && !pending.length) return; S.drafts[key] = ""; S.attach[key] = []; ref.current.value = ""; grow(); sendComment(text, target, ref.current.parentElement, pending); ref.current.blur(); };
  const paste = (e) => { const fs = [...(e.clipboardData?.files || [])]; if (fs.some((f) => f.type.startsWith("image/"))) { e.preventDefault(); attachImages(key, fs); } };
  const grow = () => { const t = ref.current; if (t) { t.style.height = "auto"; t.style.height = Math.min(160, t.scrollHeight) + "px"; setTyped(!!t.value.trim()); } };
  useEffect(() => { if (ref.current) { ref.current.value = S.drafts[key] || ""; grow(); } setPick(null); }, [key]);
  const cands = pick ? refCandidates(pick.q) : [];
  const watch = (t) => { const m = t.value.slice(0, t.selectionStart).match(/(^|\s)#([\w-]*)$/); setPick(m ? { q: m[2], at: t.selectionStart - m[2].length - 1, i: 0 } : null); };
  const insert = (c) => {
    const t = ref.current, v = t.value, end = pick.at + 1 + pick.q.length, text = `${c.id} `;
    t.value = v.slice(0, pick.at) + text + v.slice(end);
    t.selectionStart = t.selectionEnd = pick.at + text.length;
    S.drafts[key] = t.value; setPick(null); grow(); t.focus();
  };
  const keys = (e) => {
    if (pick && cands.length) {
      const move = { ArrowDown: 1, ArrowUp: -1 }[e.key];
      if (move) { e.preventDefault(); return setPick({ ...pick, i: (pick.i + move + cands.length) % cands.length }); }
      if (e.key === "Enter" || e.key === "Tab") { e.preventDefault(); return insert(cands[pick.i]); }
      if (e.key === "Escape") { e.preventDefault(); return setPick(null); }
    }
    if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) { e.preventDefault(); submit(); }  // a bare Enter is a new line
    if (e.key === "Enter" && e.altKey) { e.preventDefault(); document.execCommand("insertText", false, "\n"); }  // the browser does nothing for Option Enter
    if (e.key === "Escape") { e.preventDefault(); e.target.blur(); }
    if (e.key === "Backspace" && !e.target.value && pending.length) { e.preventDefault(); unattach(key, pending.length - 1); }
  };
  return html`<div class="composer ${S.drop ? "over" : ""}">
    ${pick && cands.length ? html`<div class="refpick">${cands.map((c, n) => html`<div class=${n === pick.i ? "on" : ""} onMouseDown=${(e) => { e.preventDefault(); insert(c); }}>${c.icon ? html`<${SI} s=${c.icon} sm />` : html`<span class="g">${G[c.kind === "pdf" ? "pdf" : c.kind === "link" ? "link" : "file"]}</span>`}<code>${c.id}</code><span class="ell">${c.label}</span></div>`)}<div class="hint">${K("↑", "↓")} pick · ${K("↵")} insert · ${K("Esc")}</div></div>` : null}
    <div class="target">to <span class="to" key=${key}>${label}</span><span style="margin-left:auto;display:flex;gap:10px"><${Hot} k="#">reference<//><${Hot} k="c">row<//><${Hot} k=${["⇧", "C"]}>session<//></span></div>
    ${lim?.wait ? html`<div class="limitnote" title=${lim.title}>${G.clock}<span>Usage limit: this goes out at ${lim.go}, after the limit resets${sooner(s)}.</span><${Lift} s=${s} label=${s.pending ? "Usage is back · send now" : "Usage is back · continue"} /></div>` : null}
    ${pending.length ? html`<div class="pend">${pending.map((f, n) => html`<span class="pimg" key=${f.src}><img src=${f.src} alt=${f.name} title=${f.name} /><button title="Remove (⌫ in an empty composer)" onMouseDown=${(e) => { e.preventDefault(); unattach(key, n); }}>×</button></span>`)}</div>` : null}
    <div class="box ${focus ? "focus" : ""}">
      <button class="clip" title="Attach images: or paste them (⌘V), or drop them here" onMouseDown=${(e) => e.preventDefault()} onClick=${() => picker.current.click()}>${G.clip}</button>
      <input ref=${picker} type="file" hidden multiple accept="image/png,image/jpeg,image/gif,image/webp,image/avif" onChange=${(e) => { attachImages(key, e.target.files); e.target.value = ""; }} />
      <textarea ref=${ref} rows="1" placeholder=${NARROW.matches ? (target ? "Comment on this row…" : "Message the session…") : target ? "Comment on this item: ask, redirect, add context… # to reference, ⌘V an image" : "Message the session… # to reference, ⌘V an image"} onFocus=${() => setFocus(true)} onBlur=${() => { setFocus(false); setPick(null); }}
        onInput=${(e) => { S.drafts[key] = e.target.value; grow(); watch(e.target); }}
        onKeyDown=${keys} onPaste=${paste} />
      <span class="send">${K("⌘", "↵")} send · ${K("Esc")}</span>
      <button class="sendbtn" title="Send" aria-label="Send" disabled=${!typed && !pending.length} onMouseDown=${(e) => e.preventDefault()} onClick=${submit}>${G.send}</button>
    </div>
  </div>`;
}

function Detail({ s, d }) {
  const it = selected(), pinned = useRef(true), view = `${s.id}:${it?.id || ""}`;
  // one scroll for the whole pane: header, results, chat. The session opens at its newest chat, a row at its header
  useLayoutEffect(() => { pinned.current = !it; const b = document.querySelector(".dscroll"); if (b && it) b.scrollTop = 0; }, [view]);
  useLayoutEffect(() => { const b = document.querySelector(".dscroll"); if (b && pinned.current && !(S.restore?.cur === s.id && S.restore.dscroll != null)) b.scrollTop = b.scrollHeight; });
  const onScroll = (e) => { const b = e.currentTarget; pinned.current = !it && b.scrollHeight - b.scrollTop - b.clientHeight < 60; };
  holdDetail = () => { pinned.current = false; };  // paging back in the chat keeps your place
  useLayoutEffect(() => { const r = S.restore; if (r?.cur === s.id && r.dscroll != null) { const el = document.querySelector(".dscroll"); if (el) { el.scrollTop = r.dscroll; r.dscroll = null; } } });
  if (!it) {
    const asks = openAsks(d).filter((a) => !a.target);
    return html`<aside class="detail" onDragOver=${dropOver} onDragLeave=${dropLeave} onDrop=${(e) => dropOn(e, `${s.id}:`)}>
      ${S.drop ? html`<div class="dropzone">Drop images to attach them to a message in the session chat</div>` : null}
      <div class="dscroll" onScroll=${onScroll}>
        <div class="dhead"><div class="lbl">Session · ${s.moved ? `joined ${ago(s.created)}, moved here from its terminal ${ago(s.moved)}` : `${s.origin === "gui" ? "started here" : "joined"} · ${ago(s.created)}`}<span style="margin-left:auto"><${Hot} k=${["j", "k"]}>pick a row<//></span></div><${Title} s=${s} />
          <${SessionInfo} s=${s} d=${d} /></div>
        ${d.prompt ? html`<section class="dsec"><h5>Starting prompt</h5><div class="bub" style="padding:9px 11px;border-radius:10px;border:1px solid var(--line);background:var(--panel2)"><${Md} text=${d.prompt} /></div></section>` : null}
        ${asks.length ? html`<section class="dsec"><h5>Questions</h5><${Questions} list=${asks} d=${d} /></section>` : null}
        <${Results} d=${d} target=${null} />
        <section class="dsec"><h5>Session chat</h5><${Thread} d=${d} s=${s} target=${null} /></section>
      </div>
      <${Composer} s=${s} target=${null} label=${`session · ${s.title}`} />
    </aside>`;
  }
  const eff = d.effective[it.id], asks = openAsks(d).filter((a) => a.target === it.id), kids = childrenOf(s.id, it.id), p = S.pulses[it.id];
  return html`<aside class="detail" onDragOver=${dropOver} onDragLeave=${dropLeave} onDrop=${(e) => dropOn(e, `${s.id}:${it.id}`)}>
    ${S.drop ? html`<div class="dropzone">Drop images to attach them to a comment on ${it.id}</div>` : null}
    <div class="dscroll">
      <div class="dhead ${p && Date.now() - p.at < 1600 ? "receive" : ""}" key=${it.id}>
        <div class="lbl"><code>${it.id}</code>${!["agent", "user"].includes(it.actor) ? html`<span class="who">${it.actor}</span>` : null}<span>created ${ago(it.created)}</span>${it.parent ? html`<span>· under ${it.parent}</span>` : null}<span style="margin-left:auto"><${Hot} k="Esc">session<//></span></div>
        <h2>${it.title}</h2>
        <div class="row"><button onClick=${() => set({ overlay: { kind: "status", item: it.id } })}><${Pill} s=${eff} /></button><${Hot} k="s">change<//><${Eta} it=${it} />
          <button class="ghostbtn" style="margin-left:auto" onClick=${() => archive(false, it.id)}>${d.items[rootOf(d, it.id)].archived ? G.unarchive : G.archive}${d.items[rootOf(d, it.id)].archived ? "Bring back" : "Archive"}${it.parent ? ` ${rootOf(d, it.id)}` : ""}</button><${Hot} k="e" /></div>
        ${it.why ? html`<div class="whyline s-${it.status}"><${SI} s=${it.status} sm /><div>${it.why}</div></div>` : null}
      </div>
      ${it.description ? html`<section class="dsec"><${Md} text=${it.description} /></section>` : null}
      ${asks.length ? html`<section class="dsec"><h5>Needs you</h5><${Questions} list=${asks} d=${d} here=${it.id} /></section>` : null}
      <${Results} d=${d} target=${it.id} />
      ${kids.length ? html`<section class="dsec"><h5>Child sessions</h5><div class="children" style="margin-top:0">${kids.map((k) => html`<button class="chip" onClick=${() => go(k.id)}><${SI} s=${k.status} sm /><span class="ell">${k.title}</span></button>`)}</div></section>` : null}
      <section class="dsec"><h5>Thread</h5><${Thread} d=${d} s=${s} target=${it.id} /></section>
    </div>
    <${Composer} s=${s} target=${it.id} label=${`${it.id} · ${it.title}`} />
  </aside>`;
}

function Center() {
  const s = cur(), d = det();
  if (!s) return html`<main class="center"><div class="empty" style="margin:auto">${S.sessions.length ? html`Press ${K("1")} to open a session.` : html`Press ${K("n")} to start a session, or type <code>/orchestrate</code> in any agent session to bring it here.`}</div></main>`;
  if (!d) return html`<main class="center"><div class="empty" style="margin:auto">Loading…</div></main>`;
  return html`<main class="center"><${SessionBar} s=${s} /><${Board} s=${s} d=${d} />
    <button class="mchat" onClick=${() => { sessionPane(); focusComposer(); }}><span>Message the session…</span>${G.chat}</button></main>`;
}

// ---------------------------------------------------------------- overlays
function LaunchSure({ a }) {
  const close = () => set({ overlay: null }), go = () => { close(); launchApp(a, true); };
  useKeys((e) => { if (e.key === "Escape") { e.preventDefault(); close(); return true; } return false; });
  return html`<${Modal} title=${a.caption || a.name} onClose=${close}>
    <div class="mbody launch"><p>${a.run ? html`This runs in a new Terminal window${onHost()}, not on this device:` : html`This opens${onHost()}, not on this device:`}</p><pre>${a.run ? `${home(a.cwd)}\n$ ${a.run}` : home(a.path)}</pre>
      <div class="acts"><button class="abtn" onClick=${close}>Cancel</button><button class="abtn primary" onClick=${go}>${a.run ? "Run" : "Open"}${onHost()}</button></div></div>
  <//>`;
}
// a page opened from the phone's menu (or from Settings) is a sheet like the menu, with a chip back to where it came from
const BACK = { menu: "Menu", settings: "Settings", palette: "Search" }, backTo = () => S.overlay?.from && BACK[S.overlay.from.kind];
const BackChip = () => backTo() ? html`<button class="mback" onClick=${() => set({ overlay: S.overlay.from })}>${G.back}<span>${backTo()}</span></button>` : null;
function Modal({ title, onClose, children, footer, wide }) {
  return html`<div class="scrim" onMouseDown=${(e) => e.target === e.currentTarget && onClose()}><div class="modal ${backTo() ? "sub" : ""}" style=${wide ? "width:min(760px,94vw)" : ""}><header><${BackChip} /><span class="grow">${title}</span><${Hot} k="Esc">close<//><button class="mbtn" aria-label="Close" onClick=${onClose}>×</button></header>${children}${footer ? html`<footer>${footer}</footer>` : null}</div></div>`;
}

// ←/→ step through every option, also those only the menu shows
function Seg({ options, value, onChange, label, names = {}, shown = options }) {
  return html`<div class="seg" tabIndex="0" aria-label=${label} onKeyDown=${(e) => { const i = options.indexOf(value); if (e.key === "ArrowRight" || e.key === "l") { e.preventDefault(); onChange(options[(i + 1) % options.length]); } if (e.key === "ArrowLeft" || e.key === "h") { e.preventDefault(); onChange(options[(i - 1 + options.length) % options.length]); } }}>
    ${shown.map((o) => html`<button type="button" tabIndex="-1" class=${o === value ? "on" : ""} onClick=${() => onChange(o)}>${names[o] || o}</button>`)}
    <${More} rest=${options.filter((o) => !shown.includes(o))} pick=${onChange} />
  </div>`;
}
// a long model list (Antigravity offers a dozen) shows four as buttons: the one chosen, the agent's default, the ones last used
// with that agent, then the agent's next in its own order; the rest wait in one menu, grouped by family (gemini, claude, gpt)
const pinned = (provider, ids, value) => {
  if (ids.length <= 5) return ids;
  const used = S.sessions.filter((s) => s.provider === provider && s.model).sort((a, b) => b.updated.localeCompare(a.updated)).map((s) => s.model);
  const keep = [...new Set([value, ids[0], ...used, ...ids])].filter((id) => ids.includes(id)).slice(0, 4);
  return ids.filter((id) => keep.includes(id));
};
function More({ rest, pick }) {
  if (!rest.length) return null;
  const fams = rest.reduce((g, id) => ({ ...g, [id.split(/[-.]/)[0]]: [...(g[id.split(/[-.]/)[0]] || []), id] }), {});
  const opts = (ids) => ids.map((id) => html`<option value=${id}>${id}</option>`);
  // the menu lies unseen over its label, which keeps it as narrow as "+7 more" instead of its longest model
  return html`<label class="more" title="More models">+${rest.length} more ▾<select tabIndex="-1" value="" onChange=${(e) => { const id = e.currentTarget.value; e.currentTarget.value = ""; e.currentTarget.blur(); if (id) pick(id); }}>
    <option value="" disabled hidden>+${rest.length} more</option>
    ${Object.keys(fams).length > 1 ? Object.entries(fams).map(([f, ids]) => html`<optgroup label=${f}>${opts(ids)}</optgroup>`) : opts(rest)}
  </select></label>`;
}

// each provider brings its current models (the newest of each class), the efforts each model takes, and its permission modes
const effortFor = (m, want) => !m?.efforts.length ? null : m.efforts.includes(want) ? want : m.efforts.includes("high") ? "high" : m.effort || m.efforts[0];
function NewSession({ nest }) {
  const [parent, setParent] = useState("");
  const provs = S.meta.providers;
  const choose = (provider, effort) => { const p = provs[provider], m = p.models[0]; return { provider, model: m?.id, effort: effortFor(m, effort), permission: p.permissions[0] }; };
  const last = (() => { try { return localStorage.getItem("orch.provider"); } catch { return null; } })();
  const [f, setF] = useState({ cwd: home(cur()?.cwd || S.meta.recent[0] || S.meta.home), title: "", ...choose(provs[last] ? last : Object.keys(provs)[0], "high"), skills: ["orchestrate"], prompt: "" });
  const prov = provs[f.provider], model = prov.models.find((m) => m.id === f.model);
  const [sugg, setSugg] = useState([]), [si, setSi] = useState(-1), [skills, setSkills] = useState([]), [ki, setKi] = useState(0), [busy, setBusy] = useState(false);
  const up = (patch) => setF((x) => ({ ...x, ...patch }));
  const abs = (p) => p.startsWith("~") ? S.meta.home + p.slice(1) : p;
  useEffect(() => { const t = setTimeout(() => api.get(`/api/skills?cwd=${encodeURIComponent(abs(f.cwd))}&provider=${f.provider}`).then(setSkills).catch(() => {}), 150); return () => clearTimeout(t); }, [f.cwd, f.provider]);
  const complete = (v) => api.get(`/api/dirs?prefix=${encodeURIComponent(abs(v))}`).then((r) => { setSugg(r.map(home)); setSi(-1); }).catch(() => {});
  const submit = async () => {
    if (!f.prompt.trim()) return toast("Write a starting prompt", true);
    if (!f.model) return toast(`${prov.label} has no model to run`, true);
    setBusy(true);
    try { const r = await api.post("/api/spawn", { ...f, cwd: abs(f.cwd), parent: parent || null }); try { localStorage.setItem("orch.provider", f.provider); } catch {} set({ overlay: null }); await loadSessions(); go(r.session); toast("Session started"); }
    catch (e) { fail(e); setBusy(false); }
  };
  useKeys((e) => {
    if (e.key === "Escape") { e.preventDefault(); set({ overlay: null }); return true; }
    if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) { e.preventDefault(); submit(); return true; }
    return false;
  });
  const toggle = (name) => name !== "orchestrate" && up({ skills: f.skills.includes(name) ? f.skills.filter((x) => x !== name) : [...f.skills, name] });
  return html`<${Modal} title="New session" onClose=${() => set({ overlay: null })}
    footer=${html`<span class="grow">${["claude-code", "antigravity"].includes(f.provider) ? "Runs headless" : "Runs headless, one turn per message"}; you steer it from this board. ${K("Tab")} next field</span><button class="abtn" onClick=${() => set({ overlay: null })}>Cancel</button><button class="abtn primary" disabled=${busy} onClick=${submit}>${busy ? "Starting…" : "Start"} ${K("⌘", "↵")}</button>`}>
    <div class="mbody">
      <div class="field"><label>Path<span class="hint">${K("Tab")} complete · ${K("↑", "↓")} pick</span></label>
        <input type="text" class="mono" autoFocus value=${f.cwd} onInput=${(e) => { up({ cwd: e.target.value }); complete(e.target.value); }}
          onKeyDown=${(e) => {
            if (e.key === "ArrowDown" && sugg.length) { e.preventDefault(); setSi((si + 1) % sugg.length); }
            else if (e.key === "ArrowUp" && sugg.length) { e.preventDefault(); setSi((si - 1 + sugg.length) % sugg.length); }
            else if (e.key === "Tab" && !e.shiftKey && sugg.length) { e.preventDefault(); const v = sugg[Math.max(0, si)] + "/"; up({ cwd: v }); complete(v); }
            else if (e.key === "Enter" && si >= 0) { e.preventDefault(); up({ cwd: sugg[si] }); setSugg([]); }
          }} onBlur=${() => setTimeout(() => setSugg([]), 120)} />
        ${sugg.length ? html`<div class="sugg">${sugg.map((p, i) => html`<div class=${i === si ? "on" : ""} onMouseDown=${() => { up({ cwd: p }); setSugg([]); }}>${p}</div>`)}</div>` : null}
      </div>
      ${Object.keys(provs).length > 1 ? html`<div class="field"><label>Agent<span class="hint">${K("←", "→")}</span></label><${Seg} label="Agent" options=${Object.keys(provs)} names=${Object.fromEntries(Object.entries(provs).map(([k, v]) => [k, v.label]))} value=${f.provider} onChange=${(provider) => up({ ...choose(provider, f.effort), skills: ["orchestrate"] })} /></div>` : null}
      <div class="field"><label>Model<span class="hint">${K("←", "→")}</span></label>${prov.models.length ? html`<${Seg} label="Model" options=${prov.models.map((m) => m.id)} shown=${pinned(f.provider, prov.models.map((m) => m.id), f.model)} value=${f.model} onChange=${(id) => up({ model: id, effort: effortFor(prov.models.find((m) => m.id === id), f.effort) })} />` : html`<div class="empty" style="padding:4px 0">${prov.label} lists no models yet; run it once to fetch them.</div>`}</div>
      <div style="display:flex;gap:18px;flex-wrap:wrap">
        ${model?.efforts.length ? html`<div class="field"><label>Effort<span class="hint">${K("←", "→")}</span></label><${Seg} label="Effort" options=${model.efforts} value=${f.effort} onChange=${(effort) => up({ effort })} /></div>` : null}
        <div class="field"><label>Permissions<span class="hint">${K("←", "→")}</span></label><${Seg} label="Permissions" options=${prov.permissions} value=${f.permission} onChange=${(permission) => up({ permission })} /></div>
      </div>
      <div class="field"><label>Skills<span class="hint">${K("↑", "↓")} move · ${K("Space")} toggle · orchestrate is always on</span></label>
        <div class="skills" tabIndex="0" onKeyDown=${(e) => {
          if (e.key === "ArrowDown" || e.key === "j") { e.preventDefault(); setKi(Math.min(skills.length - 1, ki + 1)); }
          if (e.key === "ArrowUp" || e.key === "k") { e.preventDefault(); setKi(Math.max(0, ki - 1)); }
          if (e.key === " " && skills[ki]) { e.preventDefault(); toggle(skills[ki].name); }
        }}>
          ${skills.map((sk, i) => html`<div class="skill ${i === ki ? "on" : ""} ${f.skills.includes(sk.name) || sk.name === "orchestrate" ? "checked" : ""} ${sk.name === "orchestrate" ? "locked" : ""}" onClick=${() => { setKi(i); toggle(sk.name); }}>
            <span class="box" /><div style="min-width:0"><div class="nm">${sk.name}${sk.scope === "project" ? html`<span class="tag">project</span>` : null}</div><div class="ds">${sk.description}</div></div></div>`)}
        </div>
      </div>
      ${nest.length ? html`<div class="field"><label>Part of<span class="hint">${K("←", "→")} · a parent's agent hears when this session finishes or needs you</span></label><${Seg} label="Part of" options=${["", ...nest.map(([k]) => k)]} names=${{ "": "Nothing, its own session", ...Object.fromEntries(nest.map(([k, v]) => [k, clip(v)])) }} value=${parent} onChange=${setParent} /></div>` : null}
      <div class="field"><label>Title<span class="hint">optional · defaults to the prompt's first line</span></label><input type="text" value=${f.title} onInput=${(e) => up({ title: e.target.value })} /></div>
      <div class="field"><label>Starting prompt<span class="hint">${K("⌘", "↵")} start</span></label><textarea value=${f.prompt} placeholder="What should this session do?" onInput=${(e) => up({ prompt: e.target.value })} /></div>
    </div>
  <//>`;
}

// a phone opens its keyboard only for a focus inside the tap itself: a stand-in field takes the focus at once, and the search
// field takes it over once drawn, so the menu's search box types on the first tap
const typeAway = () => { const t = Object.assign(document.createElement("input"), { style: "position:fixed;top:0;left:0;width:1px;height:1px;opacity:0;font-size:16px", ariaHidden: "true" }); document.body.append(t); t.focus({ preventScroll: true }); setTimeout(() => t.remove(), 1000); };
function Palette() {
  const [q, setQ] = useState(""), [i, setI] = useState(0), field = useRef();
  useLayoutEffect(() => { if (S.overlay.typing) field.current.focus({ preventScroll: true }); }, []);
  const phone = NARROW.matches, sessions = ordered().map(({ s }, n) => ({ group: "Sessions", label: s.title, keys: n < 9 ? [String(n + 1)] : [], icon: s.status, run: () => go(s.id) }));
  const cmds = commands().filter((c) => c.run && c.when !== false && c.when !== null && c.when !== 0 && c.when !== "" && !(phone && c.phone === false)), all = phone ? [...cmds, ...sessions] : [...sessions, ...cmds];
  const list = all.filter((c) => !q || c.label.toLowerCase().includes(q.toLowerCase()) || c.group.toLowerCase().includes(q.toLowerCase()));
  const run = (c) => { if (history.state?.ov) addEventListener("popstate", () => setTimeout(c.run, 0), { once: true }); else setTimeout(c.run, 0); set({ overlay: null }); };
  useKeys((e) => {
    if (e.key === "Escape") { e.preventDefault(); set({ overlay: null }); return true; }
    if (e.key === "ArrowDown" || (e.ctrlKey && e.key === "n")) { e.preventDefault(); setI(Math.min(list.length - 1, i + 1)); return true; }
    if (e.key === "ArrowUp" || (e.ctrlKey && e.key === "p")) { e.preventDefault(); setI(Math.max(0, i - 1)); return true; }
    if (e.key === "Enter" && list[i]) { e.preventDefault(); run(list[i]); return true; }
    return false;
  });
  let last = null;
  return html`<div class="scrim" onMouseDown=${(e) => e.target === e.currentTarget && set({ overlay: null })}><div class="modal palette ${backTo() ? "sub" : ""}">
    ${backTo() ? html`<header><${BackChip} /><span class="grow">Search</span><button class="mbtn" aria-label="Close" onClick=${() => set({ overlay: null })}>×</button></header>` : null}
    <input ref=${field} autoFocus=${!phone} placeholder=${phone ? "Search commands and sessions" : "Type a command or session…"} value=${q} onInput=${(e) => { setQ(e.target.value); setI(0); }} />
    <div class="list">${list.map((c, n) => { const head = c.group !== last ? html`<div class="group">${c.group}</div>` : null; last = c.group; return html`${head}<div class="pi ${n === i ? "on" : ""}" onMouseMove=${() => setI(n)} onClick=${() => run(c)}>${c.icon ? html`<${SI} s=${c.icon} sm />` : null}<span class="grow">${c.label}</span>${c.keys?.map((k) => html`<kbd>${k}</kbd>`)}</div>`; })}${!list.length ? html`<div class="empty">Nothing matches.</div>` : null}</div>
  </div></div>`;
}

function Help() {
  useKeys((e) => { if (e.key === "Escape" || e.key === "?") { e.preventDefault(); set({ overlay: null }); return true; } return false; });
  const extra = [{ group: "Talk", keys: ["1", "…", "9"], label: "Choose an option (while answering)" }, { group: "Talk", keys: ["⌘", "↵"], label: "Send comment" }, { group: "Talk", keys: ["↵"], label: "New line in a comment (also ⌥↵, ⇧↵)" }, { group: "Talk", keys: ["↵"], label: "Send answer" }, { group: "New session", keys: ["Tab"], label: "Next field · complete path" }, { group: "New session", keys: ["←", "→"], label: "Change model, effort, permissions" }, { group: "New session", keys: ["Space"], label: "Toggle skill" }, { group: "New session", keys: ["⌘", "↵"], label: "Start" }];
  const groups = [...commands(), ...extra].reduce((g, c) => ((g[c.group] ||= []).push(c), g), {});
  return html`<${Modal} title="Keyboard" wide onClose=${() => set({ overlay: null })}><div class="mbody"><div class="helpgrid">
    ${Object.entries(groups).map(([g, cs]) => html`<h5>${g}</h5>${cs.map((c) => html`<div class="hk"><span>${c.label}</span><span>${c.keys.map((k) => html`<kbd>${k}</kbd>`)}</span></div>`)}`)}
  </div></div><//>`;
}

function StatusPicker({ item }) {
  const d = det(), it = d?.items[item], [i, setI] = useState(Math.max(0, ITEM_STATUSES.indexOf(it?.status)));
  const pick = (st) => { set({ overlay: null }); if (st !== it.status) act({ kind: "set", item, status: st }); };
  useKeys((e) => {
    if (e.key === "Escape") { e.preventDefault(); set({ overlay: null }); return true; }
    if (/^[1-6]$/.test(e.key)) { e.preventDefault(); pick(ITEM_STATUSES[+e.key - 1]); return true; }
    if (e.key === "j" || e.key === "ArrowDown") { e.preventDefault(); setI((i + 1) % 6); return true; }
    if (e.key === "k" || e.key === "ArrowUp") { e.preventDefault(); setI((i + 5) % 6); return true; }
    if (e.key === "Enter") { e.preventDefault(); pick(ITEM_STATUSES[i]); return true; }
    return true;
  });
  if (!it) return null;
  const row = document.querySelector(`.center [data-item="${item}"]`)?.getBoundingClientRect();
  return html`<div class="scrim" style="background:transparent;backdrop-filter:none" onMouseDown=${(e) => e.target === e.currentTarget && set({ overlay: null })}>
    <div class="picker" style=${{ left: `${Math.max(8, Math.min(innerWidth - 190, (row?.left || 300) + 40))}px`, top: `${Math.max(8, Math.min(innerHeight - 260, (row?.bottom || 200) + 4))}px` }}>
      ${ITEM_STATUSES.map((st, n) => html`<button class=${n === i ? "on" : ""} onClick=${() => pick(st)}><${SI} s=${st} /><span class="grow">${STATUS[st]}</span><kbd>${n + 1}</kbd></button>`)}
    </div></div>`;
}

// image viewer: fits the image to the stage; zoom (+ − 0, pinch, ⌘-scroll) around the pointer, click toggles fit and 100%, pan by
// drag or scroll, and a minimap that shows and moves the visible part whenever the image is larger than the view. Every frame is
// drawn into a canvas from the full-resolution original at device pixels, so zooming never shows a lower-resolution copy.
function ImageView({ a, api }) {
  const box = useRef(), cv = useRef(), drag = useRef(null), dragged = useRef(false), pts = useRef(new Map()), pinch = useRef(null), [pic, setPic] = useState(null), [size, setSize] = useState(null), [v, setV] = useState({ z: 1, x: 0, y: 0 }), [grab, setGrab] = useState(false);
  useLayoutEffect(() => { const el = box.current, ro = new ResizeObserver(() => setSize({ w: el.clientWidth, h: el.clientHeight })); ro.observe(el); return () => ro.disconnect(); }, []);
  useEffect(() => { let live = true; const im = new Image(); im.src = blobUrl(a); im.decode().then(() => live && setPic(im.naturalWidth ? im : false), () => live && setPic(false)); return () => { live = false; }; }, [a.hash]);
  // a very tall image (a whole-page capture) would shrink to a sliver if fitted whole, so it fits the width instead, opens at its top
  // and scrolls; − still zooms out to the whole image
  const nat = pic && { w: pic.naturalWidth, h: pic.naturalHeight }, ready = nat && size, whole = ready ? Math.min(size.w / nat.w, size.h / nat.h, 1) : 1, across = ready ? Math.min(size.w / nat.w, 1) : 1;
  const tall = ready && nat.h > 2.4 * nat.w && whole < across, fit = tall ? across : whole, low = whole / fit, s = fit * v.z, w = ready ? nat.w * s : 0, h = ready ? nat.h * s : 0;
  const cx = (x, w) => w <= size.w ? (size.w - w) / 2 : Math.min(0, Math.max(size.w - w, x)), cy = (y, h) => h <= size.h ? (size.h - h) / 2 : Math.min(0, Math.max(size.h - h, y));
  const x = ready ? cx(v.x, w) : 0, y = ready ? cy(v.y, h) : 0, zoomed = ready && (w > size.w + 1 || h > size.h + 1), top = Math.max(1, 6 / fit);
  // the visible part of the image, in view pixels relative to the image's top-left corner (the canvas covers exactly this)
  const vis = ready ? { l: Math.max(0, -x), t: Math.max(0, -y), r: Math.min(w, size.w - x), b: Math.min(h, size.h - y) } : null;
  const zoomAt = (factor, px = size.w / 2, py = size.h / 2) => ready && setV((o) => {
    const z = Math.min(top, Math.max(low, o.z * factor)), s0 = fit * o.z, s1 = fit * z, x0 = cx(o.x, nat.w * s0), y0 = cy(o.y, nat.h * s0);
    return { z, x: px - (px - x0) * s1 / s0, y: py - (py - y0) * s1 / s0 };
  });
  const fitView = () => setV({ z: 1, x: 0, y: 0 });
  const pan = (dx, dy) => setV((o) => ({ ...o, x: x + dx, y: y + dy }));
  useEffect(() => { api.current = { zoom: (f) => zoomAt(f), fit: fitView, pan }; });
  useEffect(() => () => { api.current = null; }, []);
  useLayoutEffect(() => {
    const c = cv.current;
    if (!c || !vis) return;
    const r = devicePixelRatio || 1, W = Math.max(1, Math.round((vis.r - vis.l) * r)), H = Math.max(1, Math.round((vis.b - vis.t) * r));
    if (c.width !== W || c.height !== H) { c.width = W; c.height = H; }
    const g = c.getContext("2d");
    g.imageSmoothingEnabled = s < 2;
    g.imageSmoothingQuality = "high";
    g.clearRect(0, 0, W, H);
    g.drawImage(pic, vis.l / s, vis.t / s, (vis.r - vis.l) / s, (vis.b - vis.t) / s, 0, 0, W, H);
  });
  const at = (e) => { const r = box.current.getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top]; };
  const wheel = (e) => { if (!ready) return; e.preventDefault(); if (e.ctrlKey || e.metaKey) zoomAt(Math.exp(-e.deltaY * 0.01), ...at(e)); else if (zoomed) pan(-e.deltaX, -e.deltaY); };
  // one pointer drags (when zoomed); two pinch: the scale follows the finger spread freely and the image point under the fingers'
  // midpoint stays under it, so a pinch also pans. A pinch never counts as a click, and lifting one finger carries on as a drag
  const two = () => { const [p, q] = [...pts.current.values()]; return { d: Math.hypot(p[0] - q[0], p[1] - q[1]) || 1, m: [(p[0] + q[0]) / 2, (p[1] + q[1]) / 2] }; };
  const down = (e) => {
    if (e.button || !ready) return; pts.current.set(e.pointerId, at(e)); e.currentTarget.setPointerCapture(e.pointerId);
    if (pts.current.size === 1) { dragged.current = false; drag.current = zoomed ? { px: e.clientX, py: e.clientY, x, y } : null; setGrab(zoomed); }
    else if (pts.current.size === 2) { dragged.current = true; drag.current = null; pinch.current = { ...two(), s, x, y }; }
  };
  const dragTo = (e) => {
    if (!pts.current.has(e.pointerId)) return; pts.current.set(e.pointerId, at(e));
    const g = drag.current, p = pinch.current;
    if (p && pts.current.size > 1) { const { d, m } = two(), z = Math.min(top, Math.max(low, p.s * d / p.d / fit)), k = fit * z / p.s; return setV({ z, x: m[0] - (p.m[0] - p.x) * k, y: m[1] - (p.m[1] - p.y) * k }); }
    if (!g) return; dragged.current ||= Math.abs(e.clientX - g.px) + Math.abs(e.clientY - g.py) > 3; setV((o) => ({ ...o, x: g.x + e.clientX - g.px, y: g.y + e.clientY - g.py }));
  };
  const up = (e) => {
    pts.current.delete(e.pointerId);
    const [rest] = pts.current.entries(); pinch.current = pts.current.size > 1 ? { ...two(), s, x, y } : null;
    if (pinch.current) drag.current = null; else if (rest) { const r = box.current.getBoundingClientRect(); drag.current = { px: rest[1][0] + r.left, py: rest[1][1] + r.top, x, y }; } else { drag.current = null; setGrab(false); }
  };
  // a click zooms in to 100% (or 200% for images smaller than the view) and anything zoomed back to fit; a drag never counts as a click
  const inward = ready && (s < 0.995 || fit === 1 && v.z === 1), click = (e) => { if (!ready || e.detail > 1 || dragged.current) return; if (inward) zoomAt(s < 0.995 ? 1 / s : 2, ...at(e)); else fitView(); };
  const m = ready ? Math.min(176 / nat.w, 124 / nat.h) : 0, centre = (e) => { const r = e.currentTarget.getBoundingClientRect(); setV((o) => ({ ...o, x: size.w / 2 - (e.clientX - r.left) / m * s, y: size.h / 2 - (e.clientY - r.top) / m * s })); };
  return html`<div class="viewer ${zoomed ? "zoomed" : inward ? "" : "out"} ${grab ? "grabbing" : ""}" ref=${box} onWheel=${wheel} onPointerDown=${down} onPointerMove=${dragTo} onPointerUp=${up} onPointerCancel=${up} onClick=${click}>
    ${vis ? html`<canvas ref=${cv} class=${zoomed ? "" : "framed"} role="img" aria-label=${a.name} style=${{ left: `${x + vis.l}px`, top: `${y + vis.t}px`, width: `${vis.r - vis.l}px`, height: `${vis.b - vis.t}px` }} />`
      : html`<div class="vload">${pic === false ? "This image could not be decoded" : "Loading full resolution…"}</div>`}
    ${ready ? html`<div class="zoomlbl">${Math.round(s * 100)}%${v.z === 1 ? (tall ? " · fit width" : " · fit") : v.z <= low ? " · whole" : ""}<span>${K("+", "−")} zoom · ${K("0")} ${tall ? "top" : "fit"} · click ${inward ? (s < 0.995 ? "100%" : "200%") : tall ? "fit width" : "fit"}${zoomed ? (tall ? " · scroll or drag" : " · drag to pan") : ""}</span></div>` : null}
    ${zoomed ? html`<div class="mini" style=${{ width: `${nat.w * m}px`, height: `${nat.h * m}px` }} onClick=${(e) => e.stopPropagation()} onPointerDown=${(e) => { e.stopPropagation(); centre(e); e.currentTarget.setPointerCapture(e.pointerId); }} onPointerMove=${(e) => e.buttons && centre(e)}>
      <img src=${blobUrl(a)} alt="" draggable="false" /><span class="vp" style=${{ left: `${vis.l / s * m}px`, top: `${vis.t / s * m}px`, width: `${(vis.r - vis.l) / s * m}px`, height: `${(vis.b - vis.t) / s * m}px` }} /></div>` : null}
  </div>`;
}

// video: starts playing when it opens (muted only if the browser refuses sound), native controls; p play/pause, m mute, ⇧← ⇧→ seek 5 s
function VideoView({ a, api }) {
  const ref = useRef(), [bad, setBad] = useState(false);
  useEffect(() => { const v = ref.current; v.play().catch(() => { v.muted = true; return v.play(); }).catch(() => {}); }, [a.hash]);  // refused autoplay just leaves it paused
  useEffect(() => { const v = ref.current; api.current = { toggle: () => v.paused ? v.play() : v.pause(), mute: () => { v.muted = !v.muted; }, seek: (dt) => { v.currentTime = Math.max(0, Math.min(v.duration || 0, v.currentTime + dt)); } }; });
  useEffect(() => () => { api.current = null; }, []);
  return html`<div class="viewer video">${bad ? html`<div class="vload">This video format does not play in the browser. ${K("↵")} opens the file.</div>` : null}
    <video ref=${ref} src=${blobUrl(a)} controls playsinline tabindex="-1" onError=${() => setBad(true)} style=${bad ? "display:none" : ""} />
    <div class="zoomlbl">${K("p")} play/pause · ${K("m")} mute · ${K("⇧", "←")} ${K("⇧", "→")} 5 s</div></div>`;
}

// Quick Look: previews whatever is selected and follows the selection; ← → results, ↑ ↓ rows, Space or Esc closes
function Look() {
  // own: a fixed list instead of the selection's results: a comment's images, or what a question rests on
  const o = S.overlay, own = o.files?.map((f) => f.kind ? f : { ...f, kind: "image" }), d = det(), s = cur(), it = selected(), list = own || (d ? resultsFor(d, it?.id) : []), i = Math.min(list.length - 1, own ? o.i : resIdx(it?.id)), a = list[i];
  const step = (n) => own ? set({ overlay: { ...o, i: Math.max(0, Math.min(list.length - 1, o.i + n)) } }) : moveResult(n), row = (n) => own || move(n), pick = (n) => own ? set({ overlay: { ...o, i: n } }) : (S.res[resKey(it?.id)] = n, paint());
  const [text, setText] = useState(null), zoom = useRef(null);
  useEffect(() => { if (it && !own) markSeen([it.id]); }, [it?.id]);
  useEffect(() => { setText(null); if (a && (a.kind === "markdown" || a.kind === "text")) textOf(a).then(setText).catch(() => setText("(unavailable)")); }, [a?.id]);
  const copyable = text !== null && (a?.kind === "markdown" || a?.kind === "text") && !partial(a), copy = () => copyText(readable(a, text));
  useKeys((e) => {
    const k = e.key, z = zoom.current;
    // c copies the whole result; with text selected, ⌘C copies just that as usual, and without, all of it
    if (copyable && k === "c" && (!(e.metaKey || e.ctrlKey) || window.getSelection().isCollapsed)) { e.preventDefault(); copy(); return true; }
    if (z?.seek && e.shiftKey && (k === "ArrowLeft" || k === "ArrowRight")) { e.preventDefault(); z.seek(k === "ArrowLeft" ? -5 : 5); return true; }
    if (z?.pan && e.shiftKey && k.startsWith("Arrow")) { e.preventDefault(); z.pan(...{ ArrowLeft: [120, 0], ArrowRight: [-120, 0], ArrowUp: [0, 120], ArrowDown: [0, -120] }[k]); return true; }
    const run = { "+": () => z?.zoom?.(1.25), "=": () => z?.zoom?.(1.25), "-": () => z?.zoom?.(0.8), "0": () => z?.fit?.(), p: () => z?.toggle?.(), m: () => z?.mute?.(), " ": () => set({ overlay: null }), Escape: () => set({ overlay: null }), ArrowRight: () => step(1), l: () => step(1), ArrowLeft: () => step(-1), h: () => step(-1),
      ArrowDown: () => row(1), j: () => row(1), ArrowUp: () => row(-1), k: () => row(-1), Enter: () => a && (outside(a) ? openOutside(a) : window.open(blobUrl(a), "_blank", "noopener")) }[k];
    if (run) { e.preventDefault(); run(); }
    return true;
  });
  useLayoutEffect(() => { document.querySelector(".lightbox .card.on")?.scrollIntoView({ block: "nearest", inline: "nearest" }); });
  if (!d || (!a && !it)) return null;
  const close = (e) => e.target === e.currentTarget && set({ overlay: null }), title = (r) => r.caption || (r.kind === "link" ? linkLabel(r.url) : r.name);
  return html`<div class="lightbox" onMouseDown=${close}>
    <header><div class="grow ttl"><div class="t1">${a ? title(a) : it.title}</div><div class="t2">${own && o.label ? `${a.id} · ${o.label}` : own ? `${o.from.id === "…" ? "your comment" : `${o.from.id} · ${o.from.actor === "user" ? "your" : o.from.actor + "'s"} comment`} on ${o.from.target ? `${o.from.target} · ${d?.items[o.from.target]?.title}` : "the session"}` : it ? `${it.id} · ${it.title}` : `Session · ${s.title}`}${a && a.caption && a.kind !== "link" ? ` · ${a.name}` : ""}</div></div>
      ${list.length ? html`<span>${i + 1} / ${list.length}</span><${Hot} k=${["←", "→"]}>${own && !o.label ? "image" : "result"}<//>` : null}${own ? null : html`<${Hot} k=${["↑", "↓"]}>row<//>`}${copyable ? html`<button class="copy" onClick=${copy}>Copy</button><${Hot} k="c">copy<//>` : null}${a ? html`<${Hot} k="↵">open<//>` : null}<${Hot} k="Space">close<//><button class="lbx" title="Close (Space, Esc)" aria-label="Close" onClick=${() => set({ overlay: null })}>×</button></header>
    <div class="stage" onMouseDown=${close} key=${a?.id || a?.hash || a?.src || it?.id}>
      ${!a ? html`<div class="doc"><div style="display:flex;gap:10px;align-items:center;margin-bottom:12px"><${Pill} s=${d.effective[it.id]} /><span style="color:var(--faint)">${it.id} · updated ${ago(it.updated)}</span></div><h2 style="margin:0 0 10px">${it.title}</h2>${it.description ? html`<${Md} text=${it.description} />` : html`<p style="color:var(--faint)">No description and no results on this row.</p>`}</div>`
        : a.kind === "image" ? html`<${ImageView} key=${a.id || a.hash || a.src} a=${a} api=${zoom} />`
        : a.kind === "video" ? html`<${VideoView} key=${a.id} a=${a} api=${zoom} />`
        : a.kind === "pdf" ? html`<iframe src=${blobUrl(a)} title=${a.name} />`
        : a.kind === "html" ? html`<iframe class="page" src=${blobUrl(a)} title=${a.name} sandbox="allow-scripts allow-popups allow-popups-to-escape-sandbox" />`
        : a.kind === "link" ? html`<div class="doc" style="height:auto"><div style="color:var(--faint);margin-bottom:6px">${linkLabel(a.url)}</div><h2 style="margin:0 0 10px">${a.caption || a.name}</h2><a href=${a.url} target="_blank" rel="noopener noreferrer" style="word-break:break-all">${a.url}</a><p style="color:var(--faint);margin-top:14px">${K("↵")} opens it in your browser.</p></div>`
        : a.kind === "app" ? html`<div class="doc" style="height:auto"><h2 style="margin:0 0 10px">${a.caption || a.name}</h2><pre style="white-space:pre-wrap;font:12px var(--mono)">${appTitle(a)}</pre><button class="abtn primary" onClick=${() => launchApp(a)}>${a.run ? "Run" : "Open"}</button><p style="color:var(--faint);margin-top:14px">${K("↵")} ${a.run ? `runs it in a new Terminal window${onHost()}` : `opens it${onHost() || " on this Mac"}`}.</p></div>`
        : a.kind === "markdown" ? html`<div class="doc">${text === null ? "…" : html`<${Md} text=${text} />`}</div>`
        : a.kind === "text" && isTable(a) ? html`<div class="doc wide">${text === null ? "…" : html`<${Table} a=${a} text=${text} />`}<p class="dl"><a href=${blobUrl(a)} download=${a.name}>Download ${a.name}</a></p></div>`
        : a.kind === "text" ? html`<div class="doc"><pre style="white-space:pre-wrap;font:12px var(--mono)">${readable(a, text)}</pre></div>`
        : html`<div class="doc" style="height:auto"><h2 style="margin:0 0 10px">${a.name}</h2><a href=${blobUrl(a)} download=${a.name}>Download</a></div>`}
    </div>
    ${list.length ? html`<div class="strip" onMouseDown=${close}>${list.map((r, n) => html`<button class="card ${n === i ? "on" : ""}" key=${r.id || n} onClick=${() => pick(n)}><div class="th">${thumbOf(r)}</div><div class="tl">${title(r)}</div></button>`)}</div>` : null}
  </div>`;
}

function Overlay() {
  const o = S.overlay;
  if (!o) return null;
  if (o.kind === "new") return html`<${NewSession} nest=${o.nest || []} />`;
  if (o.kind === "palette") return NARROW.matches ? html`<${Search} />` : html`<${Palette} />`;
  if (o.kind === "launch") return html`<${LaunchSure} a=${o.a} />`;
  if (o.kind === "help") return html`<${Help} />`;
  if (o.kind === "status") return html`<${StatusPicker} item=${o.item} />`;
  if (o.kind === "look") return html`<${Look} />`;
  if (o.kind === "convos") return html`<${ConvosSheet} />`;
  if (o.kind === "usage") return html`<${UsageSheet} />`;
  if (o.kind === "settings") return html`<${Settings} />`;
  if (o.kind === "group") return html`<${GroupPicker} />`;
  if (o.kind === "phone") return html`<${Phone} />`;
  if (o.kind === "credentials") return html`<${Credentials} />`;
  if (o.kind === "menu") return html`<${Menu} />`;
  return null;
}

// ---------------------------------------------------------------- usage limits (top bar, u)
// how full each of the account's limits is, as Anthropic reports it, split by an estimate between the Claude Code sessions on
// this computer (weighted at API price ratios); what is left of a limit's fill was used elsewhere or by sessions too small to name
// a per-model limit names its model as {model: {id, display_name}, surface}
const scopeName = (x) => typeof x === "string" ? x : x?.model ? x.model.display_name || x.model.id || "" : x?.display_name || x?.name || "";
const limitName = (l) => ({ session: "5h", weekly_all: "Week" })[l.kind] || (l.kind === "weekly_scoped" ? `Week · ${scopeName(l.scope)}` : l.kind.replace(/_/g, " "));
const pct = (n) => `${n < 10 ? n.toFixed(1) : Math.round(n)}%`;
const spender = (x) => { const s = S.sessions.find((s) => s.provider_session === x.session); return { s, name: s ? s.title : `${base(x.cwd) || x.session.slice(0, 8)} · not in orchestrate` }; };
function UsageChip() {
  const u = S.usage;
  if (!S.settings.usage || !u?.limits.length) return null;
  return html`<button class="uchip" title="Usage limits and each session's share (u)" onClick=${() => set({ overlay: { kind: "usage" } })}>${u.limits.map((l, i) => html`<span class="ul ${i ? "wide" : ""}"><b>${limitName(l)}</b><span class="ubar"><span class=${l.percent >= 85 ? "near" : ""} style=${{ width: `${Math.min(100, l.percent)}%` }} /></span>${Math.round(l.percent)}%</span>`)}${K("u")}</button>`;
}
// on a phone the 5-hour limit shows as a small ring instead of the bars
function UsageRing() {
  const l = S.usage?.limits[0];
  if (!l) return null;
  const p = Math.min(100, l.percent);
  return html`<button class="uring ${p >= 85 ? "near" : p >= 60 ? "warm" : ""}" title=${`${limitName(l)} limit ${Math.round(l.percent)}% used`} onClick=${() => set({ overlay: { kind: "usage" } })}><svg viewBox="0 0 28 28"><circle cx="14" cy="14" r="10.5" /><circle class="fill" cx="14" cy="14" r="10.5" stroke-dasharray=${`${p * 0.66} 66`} transform="rotate(-90 14 14)" /><text x="14" y="17.3" text-anchor="middle">${Math.round(l.percent)}</text></svg></button>`;
}
function SessionUsage({ s }) {
  const rows = (S.settings.usage && S.settings.usage_share && S.usage?.limits || []).map((l) => [l, l.sessions.find((x) => x.session === s.provider_session)]).filter(([, x]) => x);
  if (!rows.length) return null;
  return html`<button class="susage" title="Estimated from this session's requests; u shows every session" onClick=${() => set({ overlay: { kind: "usage" } })}>Usage: ${rows.map(([l, x]) => `${limitName(l)} ≈ ${pct(x.points)} of the limit`).join(" · ")}</button>`;
}
function UsageSheet() {
  useKeys((e) => { if (e.key === "Escape" || e.key === "u") { e.preventDefault(); set({ overlay: null }); return true; } return false; });
  const u = S.usage, me = cur()?.provider_session, close = () => set({ overlay: null }), share = S.settings.usage_share;
  const foot = html`<span class="grow">${share ? "Anthropic reports only how full each limit is. The split is an estimate: each session's requests weighted at API price ratios. Use on claude.ai or other computers is in the total but in no session." : "As Anthropic reports it for your account. Settings (,) can add each session's estimated share."}</span>`;
  return html`<${Modal} title="Usage" wide onClose=${close} footer=${foot}><div class="mbody">
    ${!u ? html`<div class="empty">Checking…</div>` : !u.limits.length ? html`<div class="empty">${u.error || "No usage limits reported yet."}</div>` : null}
    ${u?.limits.map((l) => {
      const big = l.sessions.filter((x) => x.share >= 0.03), small = l.sessions.filter((x) => x.share < 0.03), rest = small.reduce((a, x) => a + x.points, 0);
      const seg = (x) => { const { s, name } = spender(x); return html`<span class="seg ${x.session === me ? "me" : s ? "orch" : ""}" style=${{ width: `${x.points}%` }} title=${`${name}: ≈ ${pct(x.points)} of the limit (${Math.round(x.share * 100)}% of this computer's use)`} onClick=${() => s && (close(), go(s.id))} />`; };
      return html`<div class="ulimit">
        <div class="uhead"><b>${limitName(l)}</b><span>${pct(l.percent)} used</span><span class="grow" />${l.resets ? html`<span>resets ${clock(new Date(l.resets))}</span>` : null}</div>
        ${share ? html`<div class="useg">${big.map(seg)}${rest ? html`<span class="seg" style=${{ width: `${rest}%` }} title=${`${small.length} more sessions: ≈ ${pct(rest)}`} />` : null}</div>
        <div class="ulist">${l.sessions.slice(0, 8).map((x) => { const { s, name } = spender(x); return html`<div class="urow ${x.session === me ? "me" : ""} ${s ? "link" : ""}" onClick=${() => s && (close(), go(s.id))}><span class="ell">${name}</span><span class="n">≈ ${pct(x.points)}</span><span class="sh">${Math.round(x.share * 100)}%</span></div>`; })}
          ${l.sessions.length > 8 ? html`<div class="urow more">+ ${l.sessions.length - 8} more sessions</div>` : !l.sessions.length ? html`<div class="urow more">No Claude Code requests on this computer in this window.</div>` : null}</div>` : null}
      </div>`;
    })}
    ${u?.error && u.limits.length ? html`<div class="urow more">Last update failed: ${u.error}</div>` : u?.updated && u.limits.length ? html`<div class="urow more">Updated ${clock(new Date(u.updated * 1000))}</div>` : null}
  </div><//>`;
}

// ---------------------------------------------------------------- groups (m): the open session's group, only for you
function GroupPicker() {
  const s = cur(), now = s ? groupOf(s) : "", list = S.groups.groups, close = () => set({ overlay: null }), input = useRef();
  const pick = (g) => { close(); if (g !== now) moveToGroup(s, g); };
  const create = (e) => { e.preventDefault(); const name = input.current.value.trim().replace(/\s+/g, " "); if (name) { close(); moveToGroup(s, null, name); } };
  useKeys((e) => {
    if (e.key === "Escape") { e.preventDefault(); close(); return true; }
    if (e.target.matches("input")) return false;
    if (/^[0-9]$/.test(e.key) && (e.key === "0" || list[+e.key - 1])) { e.preventDefault(); pick(e.key === "0" ? "" : list[+e.key - 1].id); return true; }
    if (e.key === "n") { e.preventDefault(); input.current?.focus(); return true; }
    if (e.key === "m") { e.preventDefault(); close(); return true; }
    return true;
  });
  useEffect(() => { if (!list.length) input.current?.focus(); }, []);
  if (!s) return null;
  const top = topOf(s), mark = (on) => on ? html`<small>now</small>` : null;
  return html`<${Modal} title=${top.id === s.id ? `Group for “${s.title}”` : `Group for “${top.title}” and its sessions`} onClose=${close} footer=${html`<span class="grow">Groups are only for you: agents never see them, and a group sends nothing between its sessions.</span>`}><div class="mbody groups">
    ${list.map((g, n) => html`<button class="gpick ${g.id === now ? "on" : ""}" key=${g.id} onClick=${() => pick(g.id)}><span class="grow">${g.name}</span>${mark(g.id === now)}${n < 9 ? html`<kbd>${n + 1}</kbd>` : null}</button>`)}
    <button class="gpick ${now ? "" : "on"}" onClick=${() => pick("")}><span class="grow">No group</span>${mark(!now)}<kbd>0</kbd></button>
    <form class="gnew" onSubmit=${create}><input ref=${input} aria-label="New group" placeholder="New group: name it, then ↵" maxLength="60" />${K("n")}</form>
  </div><//>`;
}

// ---------------------------------------------------------------- settings (,): what the board shows, kept on this computer, so every device shows the same
const SETTING_ROWS = [
  ["Context", [
    ["list_context", "Context bar in the session list", "How full each session's context window is, under its name"],
    ["panel_context", "Context bar in the session panel", "Tokens in context and the window's size, with Compact now for Claude Code sessions started here"],
    ["compact_mark", "Auto-compact mark", "A tick where the agent compacts its conversation by itself, and how far away that is"],
    ["idle_mark", "Idle compaction mark", "A dotted tick from where Claude Code compacts a conversation left idle for about an hour"],
  ]],
  ["Usage", [
    ["usage", "Usage limits in the top bar", "How full your 5-hour and weekly limits are: asked of Anthropic once a minute with Claude Code's sign-in on this computer"],
    ["usage_share", "Each session's estimated share", "Splits every limit between this computer's Claude Code sessions by their requests, weighted at API prices"],
  ]],
];
const applies = (k) => k === "usage_share" ? S.settings.usage : /_mark$/.test(k) ? S.settings.list_context || S.settings.panel_context : true;
async function setting(k, v) {
  const was = S.settings;
  set({ settings: { ...was, [k]: v } });
  try { set({ settings: await api.post("/api/settings", { [k]: v }) }); } catch (e) { set({ settings: was }); fail(e); }
}
// ---------------------------------------------------------------- Convos on this computer (bottom right, i)
// is the archive current, is capture running, the relay, the disk: read-only, from /api/convos
const loadConvos = (fresh) => api.get(`/api/convos${fresh ? "?fresh=1" : ""}`).then((c) => set({ convos: c })).catch(() => {});
const when = (sec) => { if (!sec) return "never"; const t = new Date(sec * 1000), today = t.toDateString() === new Date().toDateString(); return today ? t.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : t.toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }); };
const gib = (b) => `${(b / 2 ** 30).toFixed(1)} GiB`;
function convosHealth(c) {
  const behind = c.sources.reduce((n, s) => n + s.after.length + s.never.length, 0), used = 1 - c.disk.free / c.disk.total;
  const bad = c.failed.length || c.hooks.failed || c.relay?.failures || used > 0.97, warn = behind || used > 0.9;
  return { behind, used, level: bad ? "failed" : warn ? "input" : "done" };
}
function ConvosChip() {
  const c = S.convos;
  if (!c) return null;
  const h = convosHealth(c), syncing = c.sync?.running;
  return html`<button class="cchip l-${h.level}" title="Convos on this computer (i)" onClick=${() => set({ overlay: { kind: "convos" } })}>
    <span class="dot" />${syncing ? html`<b>Syncing…</b>` : h.behind ? html`<b>${h.behind} file${h.behind === 1 ? "" : "s"} behind</b>` : html`<b>Archive current</b>`}
    ${c.relay ? html`<span>· relay ${c.relay.failures ? `${c.relay.failures} failures` : when(c.relay.succeeded)}</span>` : null}
    ${h.used > 0.9 ? html`<span>· disk ${Math.round(h.used * 100)}%</span>` : null}${K("i")}</button>`;
}
function FileLines({ files, note }) {
  const shown = files.slice(0, 8);
  return html`${shown.map((f) => html`<div class="cfile" title=${f.path}><time>${when(f.changed)}</time><span class="ell">${f.label}</span><span class="cap">${note(f)}</span></div>`)}
    ${files.length > shown.length ? html`<div class="cfile more">+ ${files.length - shown.length} more</div>` : null}`;
}
function ConvosSheet() {
  const c = S.convos, sync = (local_only) => api.post("/api/convos/sync", { local_only }).then(() => { toast(local_only ? "Syncing local sessions" : "Syncing everything, web too"); loadConvos(true); }).catch(fail);
  useEffect(() => { loadConvos(true); const t = setInterval(() => loadConvos(), 4000); return () => clearInterval(t); }, []);
  useKeys((e) => {
    const run = { Escape: () => set({ overlay: null }), i: () => set({ overlay: null }), r: () => loadConvos(true), s: () => sync(true), S: () => sync(false) }[e.key];
    if (run && !e.metaKey && !e.ctrlKey) { e.preventDefault(); run(); }
    return true;
  });
  if (!c) return html`<${Modal} title="Convos" wide onClose=${() => set({ overlay: null })}><div class="mbody"><div class="empty">Checking…</div></div><//>`;
  const h = convosHealth(c), row = (s, title, sub, extra) => html`<div class="crow"><${SI} s=${s} sm /><div><div class="ct">${title}</div>${sub ? html`<div class="cs">${sub}</div>` : null}${extra || null}</div></div>`;
  const parts = (s) => [s.writing.length && `${s.writing.length} being written now`, s.after.length && `${s.after.length} changed after their last capture`, s.never.length && `${s.never.length} never captured`].filter(Boolean).join(" · ");
  const sub = c.sources.flatMap((s) => s.never).some((f) => f.label.endsWith("subagent"));
  const foot = html`<span class="grow">Read-only: nothing here opens the archive or the network. A sync runs core's own <code>convos sync</code>.</span>`;
  return html`<${Modal} title="Convos on this computer" wide footer=${foot} onClose=${() => set({ overlay: null })}><div class="mbody convos">
    <div class="chead l-${h.level}">${h.behind ? `${h.behind} session file${h.behind === 1 ? " is" : "s are"} newer than the archive` : "The archive has every local session at its latest state"}<span>checked ${new Date(c.at * 1000).toLocaleTimeString()}</span></div>
    <h5>Local sessions</h5>
    ${c.sources.map((s) => row(s.after.length || s.never.length ? "input" : "done", `${s.name}: ${s.current.toLocaleString()} of ${s.total.toLocaleString()} session files current`, parts(s) || "every file matches its last capture",
      s.after.length || s.never.length || s.writing.length ? html`<div class="cfiles"><${FileLines} files=${[...s.after, ...s.never, ...s.writing]} note=${(f) => f.writing ? "being written" : f.captured ? `captured ${when(f.captured)}` : "never captured"} /></div>` : null))}
    ${sub ? html`<div class="cnote">Hooks capture a session's main file when a turn ends; subagent transcripts wait for the next sync.</div>` : null}
    ${c.failed.length ? html`<h5>Fail to import · ${c.failed.length}</h5>${row("failed", `${c.failed.length} session file${c.failed.length === 1 ? "" : "s"} fail to import; every sync retries them`, null, html`<div class="cfiles">${c.failed.map((f) => html`<div class="cfile" title=${f.path}><time>${c.sources.find((s) => s.source === f.source)?.name || f.source}</time><span class="ell">${f.label}</span><span class="cap">retried every sync</span></div>`)}</div>`)}` : null}
    <h5>Sync and capture</h5>
    ${c.sync ? row(c.sync.running ? "working" : "done", c.sync.running ? `Syncing now: ${c.sync.stage}` : `Last sync: ${when(c.sync.started)} to ${when(c.sync.beat)}`, c.sync.running ? `started ${when(c.sync.started)}` : `ended at stage “${c.sync.stage}”`) : row("idle", "No sync has run yet")}
    ${row(c.hooks.failed ? "failed" : c.hooks.pending ? "working" : "done", `Hooks: ${c.hooks.pending} pending · last batch ${when(c.hooks.last)}`, `${c.hooks.processed} captured, ${c.hooks.failed} failed in the last batch${c.hooks.error ? ` · ${c.hooks.error}` : ""}`)}
    ${c.web.map((w) => row("idle", `${w.name}: newest conversation ${w.newest ? when(Date.parse(w.newest) / 1000) : "unknown"}`, `checked only by a full sync, through ${w.browser}`))}
    <div class="cacts"><button class="abtn" onClick=${() => sync(true)} disabled=${c.sync?.running}>${K("s")} Sync local sessions</button><button class="abtn" onClick=${() => sync(false)} disabled=${c.sync?.running}>${K("⇧", "S")} Sync everything (web too)</button><button class="abtn" onClick=${() => loadConvos(true)}>${K("r")} Check again</button></div>
    ${c.relay ? html`<h5>Relay</h5>${row(c.relay.failures ? "failed" : c.relay.pid ? "done" : "blocked", `Last pass ${when(c.relay.succeeded)}${c.relay.failures ? ` · ${c.relay.failures} failures since` : ""}`, c.relay.pid ? `watcher running (pid ${c.relay.pid})` : "watcher not running", c.relay.error ? html`<div class="cs">${c.relay.error}</div>` : null)}` : null}
    <h5>Disk</h5>
    ${row(h.used > 0.9 ? "input" : "done", `${gib(c.disk.free)} free of ${gib(c.disk.total)} (${Math.round(h.used * 100)}% used)`, `archive ${gib(c.disk.archive)} · ${c.disk.backups.length} migration backups ${gib(c.disk.backups.reduce((n, b) => n + b.size, 0))}`,
      c.disk.backups.length ? html`<details class="cback"><summary>Backups</summary>${[...c.disk.backups].reverse().map((b) => html`<div class="cfile"><time>${when(b.at)}</time><span class="ell">${b.name}</span><span class="cap">${gib(b.size)}</span></div>`)}</details>` : null)}
  </div><//>`;
}

// ---------------------------------------------------------------- the home network: this computer only, or also the LAN (a phone)
// the switch sits in the top bar with the address it listens on; turning it on opens the phone link as a QR code. A phone on the LAN
// sees only that it is connected that way: who may reach the server is decided at the computer
const loadNet = () => api.get("/api/network").then((n) => set({ net: n })).catch(() => {});
const DONE = { rotate: "New link: the old QR code no longer pairs. Devices already paired stay connected", all: "Every device disconnected, and the link is new" };
async function setLan(body) {
  try {
    const n = await api.post("/api/network", body);
    set({ net: n, ...(body.lan && n.ip ? { overlay: { kind: "phone" } } : {}) });
    const msg = body.rotate ? DONE.rotate : body.disconnect === "all" ? DONE.all : body.disconnect ? "Disconnected: that device is signed out now" : null;
    if (msg) toast(msg);
    if (n.error) toast(n.error, true);
  } catch (e) { fail(e); }
}
const liveDevices = (n) => (n.devices || []).filter((d) => d.live).length;
function NetSwitch() {
  const n = S.net;
  if (!n) return null;
  if (n.client === "lan") return html`<span class="netchip" title="This device reaches Orchestrate over the home network, encrypted (HTTPS)">${G.lock}<span>LAN</span></span>`;
  const where = n.ip ? `${n.ip}:${n.port}` : n.error ? "no address" : "…", on = liveDevices(n);
  return html`<div class="net ${n.lan ? "on" : ""}" title=${n.error || (n.lan ? "Reachable over HTTPS from devices on your home network that you paired" : "Only this computer can open Orchestrate")}>
    <span class="side0">Localhost</span>
    <button class="switch" role="switch" aria-checked=${n.lan ? "true" : "false"} aria-label="Reachable from the home network" onClick=${() => setLan({ lan: !n.lan })}><span /></button>
    <span class="side1">LAN</span>
    ${n.lan ? html`<button class="ip ${n.error ? "err" : ""}" title="Pair a phone, see and disconnect devices" onClick=${() => set({ overlay: { kind: "phone" } })}>${G.lock}${where}${on ? html`<b>· ${on} ${on === 1 ? "device" : "devices"}</b>` : null}</button>` : null}
  </div>`;
}
// what connects: this computer's tabs, and every paired device with where it was last seen; each can be disconnected, or all
function Devices({ n }) {
  const list = n.devices || [];
  return html`<section class="devices"><h5>Connected devices<span class="grow" />${list.length ? html`<button class="abtn danger" onClick=${() => setLan({ disconnect: "all" })}>Disconnect all</button>` : null}</h5>
    <div class="dev local"><span class="dot ${n.tabs ? "live" : ""}" /><div><b>This computer</b><small>${n.tabs} open ${n.tabs === 1 ? "tab" : "tabs"} · always allowed</small></div></div>
    ${list.map((d) => html`<div class="dev" key=${d.id}><span class="dot ${d.live ? "live" : ""}" title=${d.live ? "Connected now" : "Not connected now"} />
      <div><b>${d.name}</b><small>${d.ip} · ${d.live ? "connected now" : d.seen ? `last seen ${rel(span(n.now - d.seen))}` : "not seen since this server started"} · paired ${rel(ago(d.paired))}</small></div>
      <button class="abtn" title="Signs this device out at once; it can come back only with the current link" onClick=${() => setLan({ disconnect: d.id })}>Disconnect</button></div>`)}
    ${!list.length ? html`<p class="none">No device paired yet.</p>` : null}
  </section>`;
}
// the credentials orchestrate saved in this computer's keychain: names, who set them and when, never a value. Saving a name again replaces it
function Credentials() {
  const [c, setC] = useState(null), form = useRef(), close = () => set({ overlay: null }), load = () => api.get("/api/credentials").then(setC).catch(fail);
  useEffect(() => { load(); }, []);
  useKeys((e) => { if (e.key === "Escape") { e.preventDefault(); close(); return true; } return false; });
  const run = (body, msg) => api.post("/api/credentials", body).then(() => { toast(msg); load(); }, fail);
  const add = (e) => { e.preventDefault(); const f = form.current.elements, name = f.name.value.trim(); run({ set: { [name]: f.value.value } }, `Saved ${name} in the keychain`).then(() => form.current.reset()); };
  return html`<${Modal} title="Credentials and logins" wide onClose=${close} footer=${html`<span class="grow">Values live only in the login keychain. Agents and the board see names; a tool reads a value at the moment of use.</span>`}>
    <div class="mbody">
      <p class="cnote">Tools read each one with <code>security find-generic-password -a ${c?.account || "$USER"} -s NAME -w</code>. Agents ask for missing ones with a credential card.</p>
      <section class="devices"><h5>Saved by orchestrate</h5>
        ${(c?.items || []).map((i) => html`<div class="dev" key=${i.name}><span class="dot ${i.present ? "live" : ""}" title=${i.present ? "In the keychain" : "Missing from the keychain"} />
          <div><b><code>${i.name}</code></b><small>${i.present ? `set ${rel(ago(i.set))} by ${i.by}` : "missing from the keychain"}${i.ask ? ` · ${i.session}:${i.ask}` : ""}</small></div>
          <button class="abtn danger" title="Deletes it from the keychain" onClick=${() => run({ delete: i.name }, `Deleted ${i.name} from the keychain`)}>Delete</button></div>`)}
        ${c && !c.items.length ? html`<p class="none">None yet.</p>` : null}
      </section>
      <form class="secret add" ref=${form} onSubmit=${add}><label><span>Name</span><input name="name" placeholder="letterxpress-api-key" autocapitalize="off" spellcheck="false" /></label><label><span>Value</span><input name="value" type="password" autocomplete="current-password" /></label><button class="abtn primary">Save in keychain</button></form>
      <${Logins} />
    </div>
  <//>`;
}
// logins that need a browser: the CLI runs on the computer and this relays its link and code, so any device can finish one
function Logins() {
  const [l, setL] = useState(null), was = useRef(new Set());
  const load = (status) => api.get(`/api/logins${status ? "?status=1" : ""}`).then((n) => setL((o) => status || !o ? n : { ...n, items: n.items.map((x, k) => ({ ...x, status: o.items[k].status })) })).catch(fail);
  const run = (body) => api.post("/api/logins", body).then(() => load(false), fail);
  useEffect(() => { load(true); }, []);
  const waiting = new Set((l?.items || []).filter((x) => x.flow?.state === "waiting").map((x) => x.id)), key = [...waiting].join();
  useEffect(() => { if (!waiting.size) return; const t = setInterval(() => load(false), 1500); return () => clearInterval(t); }, [key]);
  useEffect(() => {
    const ended = (l?.items || []).filter((x) => was.current.has(x.id) && !waiting.has(x.id));
    ended.forEach((x) => x.flow?.state === "done" ? toast(`${x.name}: logged in`) : x.flow?.state === "failed" ? toast(`${x.name}: the login did not finish`, true) : null);
    if (ended.length) load(true);
    was.current = waiting;
  }, [key]);
  const link = (u) => { const x = new URL(u); return x.host + (x.pathname.length > 22 ? x.pathname.slice(0, 22) + "…" : x.pathname); };
  const paste = (e, id) => { e.preventDefault(); const v = e.currentTarget.elements.code.value.trim(); if (v) run({ code: id, value: v }).then(() => toast("Sent; waiting for the CLI")); };
  return html`<section class="devices logins"><h5>Logins on ${l?.host || "this computer"}</h5>
    ${(l?.items || []).map(({ id, name, status, flow }) => html`<div key=${id}>
      <div class="dev"><span class="dot ${status?.ok ? "live" : ""}" /><div><b>${name}</b><small>${status ? status.text : "Checking…"}</small></div>
        ${flow?.state === "waiting" ? html`<button class="abtn" onClick=${() => run({ cancel: id })}>Cancel</button>` : html`<button class="abtn" onClick=${() => run({ start: id })}>${status?.ok ? "Log in again" : "Log in"}</button>`}</div>
      ${flow?.state === "waiting" ? html`<ol class="flow">
          <li>${flow.url ? html`Open <a href=${flow.url} target="_blank" rel="noopener noreferrer">${link(flow.url)}</a> <button class="abtn" onClick=${() => copyText(flow.url)}>Copy link</button>` : "Starting…"}</li>
          ${flow.code ? html`<li>Enter <code class="otc">${flow.code}</code> <button class="abtn" onClick=${() => copyText(flow.code)}>Copy</button></li>` : null}
          ${flow.paste && flow.url ? html`<li><form class="secret" onSubmit=${(e) => paste(e, id)}><label><span>Sign in, then paste the code the page shows</span><input name="code" autocomplete="off" autocapitalize="off" spellcheck="false" /></label><button class="abtn primary">Send</button></form></li>` : null}
        </ol>`
      : flow?.state === "failed" ? html`<p class="err">${flow.said.join(" ") || "The login ended without finishing."}</p>`
      : flow?.state === "expired" ? html`<p class="none">The code expired after 15 minutes. Log in again for a new one.</p>` : null}
    </div>`)}
  </section>`;
}
function Phone() {
  const n = S.net, [qr, setQr] = useState(null), close = () => set({ overlay: null });
  useEffect(() => { setQr(null); if (n?.url) import("/vendor/qrcode.js").then(({ default: make }) => { const q = make(0, "M"); q.addData(n.url); q.make(); setQr(q); }).catch(fail); }, [n?.url]);
  useEffect(() => { const t = setInterval(loadNet, 3000); return () => clearInterval(t); }, []);
  useKeys((e) => { if (e.key === "Escape") { e.preventDefault(); close(); return true; } return false; });
  const m = qr?.getModuleCount() || 0, dark = qr ? [...Array(m * m).keys()].filter((k) => qr.isDark(Math.floor(k / m), k % m)).map((k) => `M${k % m + 4} ${Math.floor(k / m) + 4}h1v1h-1z`).join("") : "";
  return html`<${Modal} title="Phones and tablets" wide onClose=${close} footer=${html`<span class="grow">HTTPS with a certificate this computer made itself: the connection is encrypted, and the fingerprint proves it is this computer. A link pairs one device, within 15 minutes; then this code changes. Switch back to Localhost when you don't need the LAN.</span>`}>
    <div class="mbody phone">
      <div class="netrow"><${NetSwitch} /></div>
      ${!n?.lan ? html`<p>Switch to <b>LAN</b> to open Orchestrate from a phone or tablet on the same Wi-Fi.</p>`
        : !n.url ? html`<p class="err">${n.error || "Looking for this computer's home-network address…"}</p>`
        : html`<div class="qrwrap">
            <div class="qr">${qr ? html`<svg viewBox=${`0 0 ${m + 8} ${m + 8}`} shape-rendering="crispEdges" role="img" aria-label="QR code with the pairing link"><rect width="100%" height="100%" fill="#fff" /><path d=${dark} fill="#000" /></svg>` : null}</div>
            <ol>
              <li>Connect the phone to the same Wi-Fi as this computer.</li>
              <li>Scan the code with its camera.</li>
              <li>The browser warns that the certificate is not trusted, because this computer made it. Check that its SHA-256 fingerprint starts with <code class="fp">${n.fingerprint?.slice(0, 23)}</code>, then continue (Chrome: <i>Advanced → Proceed</i>; Safari: <i>Show Details → visit this website</i>).</li>
              <li>The phone is now paired and listed below, and the code here changes for the next device. Bookmark the page or add it to the home screen.</li>
            </ol>
          </div>
          <div class="linkrow"><code>${n.url.replace(/t=.*/, "t=…")}</code><button class="abtn" onClick=${() => copyText(n.url)}>Copy link</button><button class="abtn" title="The old QR code no longer pairs a device; devices already paired stay connected" onClick=${() => setLan({ rotate: true })}>New link</button></div>
          <div class="fprow" title="SHA-256 fingerprint of this computer's certificate">Certificate fingerprint <code>${n.fingerprint}</code></div>`}
      ${n ? html`<${Devices} n=${n} />` : null}
    </div>
  <//>`;
}

// phone notifications: this browser subscribes with the server's key, and the server pushes "needs" (encrypted for this browser)
// whenever a new question or request appears; a tap opens what needs you (/#needs). A browser runs the service worker only behind
// a certificate it trusts, so a phone on the LAN first installs this computer's CA, once.
// SW: the service worker runs only behind a trusted certificate, so its registration also tells whether this device trusts it.
// An iPhone has no PushManager in a Safari tab, only in the Home Screen app (iOS 16.4+), which keeps its pairing since iOS 17.2.
const SW = !!navigator.serviceWorker && isSecureContext, PUSH = SW && "PushManager" in window, UA = navigator.userAgent;
const IOS = /iPhone|iPad|iPod/.test(UA) || (/Macintosh/.test(UA) && navigator.maxTouchPoints > 1), ANDROID = /Android/.test(UA);
const IOSV = IOS ? +(((UA.match(/ OS (\d+)_(\d+)/) || UA.match(/Version\/(\d+)\.(\d+)/) || []).slice(1, 3)).join(".") || 0) : 0;
const HOME = matchMedia("(display-mode: standalone)").matches || navigator.standalone === true;
let swReg = null, pushKey = null;
const worker = () => navigator.serviceWorker.register("/sw.js").then(() => navigator.serviceWorker.ready);
// every way to "what needs you" without a question in view: the open question of the session that most recently needed you
const needs = () => { const n = S.sessions.filter((s) => s.status === "input" && !s.closed).sort((a, b) => b.updated.localeCompare(a.updated))[0]; if (n) needYou(n.id); };
// at boot a subscribed browser tells the server again (it forgets a subscription its push service reported gone)
async function pushSync() {
  if (!SW) return;
  try {
    swReg = await worker(); set({ swOk: true });
    if (!PUSH) return;
    pushKey = (await api.get("/api/push")).key;
    const sub = await swReg.pushManager.getSubscription(); set({ push: !!sub, pushErr: null });
    if (sub) await api.post("/api/push", { endpoint: sub.endpoint, keys: sub.toJSON().keys, on: true });
  }
  catch (e) { set({ push: false, pushErr: e.message || String(e), swOk: false }); }
}
// switching on calls subscribe first thing in the tap's handler, with the worker and key fetched beforehand: Safari takes a
// subscription only straight from a user gesture, and subscribe asks for the notification permission itself
async function setPush(on) {
  try {
    if (on) {
      const sub = await (swReg || (swReg = await worker())).pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: pushKey || (pushKey = (await api.get("/api/push")).key) });
      await api.post("/api/push", { endpoint: sub.endpoint, keys: sub.toJSON().keys, on: true });
      return set({ push: true, pushErr: null });
    }
    const old = await (swReg || await worker()).pushManager.getSubscription();
    if (old) { await api.post("/api/push", { endpoint: old.endpoint, on: false }); await old.unsubscribe(); }
    set({ push: false, pushErr: null });
  } catch (e) { set({ pushErr: e.name === "NotAllowedError" ? `Notifications are blocked for Orchestrate: allow them in ${IOS ? "Settings → Notifications → Orchestrate" : "the browser's site settings"}, then try again.` : e.message || String(e) }); }
}
// what is still missing before this device can switch notifications on, as steps for its own system
// installing this computer's CA: required where the browser runs the service worker only behind a trusted certificate (Android,
// Chrome, Firefox), optional on an iPhone, whose Safari also runs it once its warning is accepted; there it only drops that warning
function certSteps() {
  const ca = html`<a href="/ca.crt" download="orchestrate-ca.crt">Download the certificate</a>`;
  return IOS ? [html`In Safari (not the Home Screen app): ${ca} and tap <b>Allow</b>`, html`Settings → <b>Profile Downloaded</b> at the top (or General → VPN & Device Management → <b>Convos Orchestrate local CA</b>) → <b>Install</b>, with your passcode`,
    html`Settings → General → About → <b>Certificate Trust Settings</b> → turn on <b>Convos Orchestrate local CA</b>`, "Open Orchestrate again: Safari no longer warns"]
    : [ca, html`${ANDROID ? "Android" : "This device"}: ${ANDROID ? html`Settings → Security → Encryption & credentials → Install a certificate → <b>CA certificate</b> (search Settings for "CA certificate")` : "add it to the system's trusted certificates"}`, "Close this tab and open Orchestrate again: the browser no longer warns"];
}
function setupSteps() {
  const lan = S.net?.client === "lan", out = [];
  if (IOS && IOSV && IOSV < 16.4) return [html`Notifications need iOS 16.4 or newer; this one runs ${IOSV}. Update in Settings → General → Software Update.`];
  if (lan && S.swOk === false) out.push(...certSteps());
  if (IOS && !HOME) out.push(html`In Safari: Share → <b>Add to Home Screen</b>`, html`Open Orchestrate from its Home Screen icon, then come back to Settings${IOSV && IOSV < 17.2 ? " (before iOS 17.2 the Home Screen app is not signed in: pair it again from the computer's QR code)" : ""}`);
  return out;
}

// one list row: icon, label (with a second line), and whatever sits on the right; a row with run is a button
const Li = ({ icon, label, sub, right, run, cls = "" }) => html`<${run ? "button" : "div"} class="li ${cls}" onClick=${run}>${typeof icon === "string" ? G[icon] : icon}<span class="lt">${label}${sub ? html`<small>${sub}</small>` : null}</span>${right != null ? html`<span class="v">${right}</span>` : null}<//>`;
// Settings: everything about this device in one page (a sheet when opened from the phone's menu): notifications, theme, connection
function Settings() {
  const close = () => set({ overlay: null }), n = S.net, lan = n?.client === "lan", [busy, setBusy] = useState(false), flip = () => { setBusy(true); setPush(!S.push).finally(() => setBusy(false)); };
  const theme = document.documentElement.dataset.theme || "auto", certBad = lan && S.swOk === false, rel = (t) => t ? `${ago(t)} ago` : "", steps = setupSteps();
  const [certOpen, setCertOpen] = useState(false), optional = lan && IOS && S.swOk;  // an iPhone may skip the CA: the row offers it
  useKeys((e) => { if (e.key === "Escape" || e.key === ",") { e.preventDefault(); close(); return true; } return false; });
  return html`<${Modal} title="Settings" onClose=${close}><div class="mbody settings">
    <h5>Notifications</h5>
    <div class="list">${PUSH && !steps.length ? html`
      <${Li} icon="bell" label=${lan ? "On this phone" : "In this browser"} sub="A notification when a question or request needs you" right=${html`<button class="switch" role="switch" disabled=${busy} aria-checked=${S.push ? "true" : "false"} aria-label="Notifications on this device" onClick=${flip}><span /></button>`} />
      ${S.push ? html`<${Li} icon="play" label="Send a test" right="arrives in 6 s" run=${() => api.post("/api/push", { test: true }).then(() => toast("Test notification in 6 s: leave the browser now"), fail)} />` : null}`
      : steps.length ? html`<${Li} icon="bell" label=${lan ? "On this phone" : "In this browser"} sub=${`Not yet: ${steps.length === 1 ? "one step" : `${steps.length} steps`} below`} right=${html`<button class="switch" role="switch" disabled aria-checked="false" aria-label="Notifications on this device"><span /></button>`} />`
      : html`<${Li} icon="bell" label="Not available" sub=${`This browser cannot receive push notifications${isSecureContext ? "" : " on this page"}`} />`}
    </div>
    ${S.pushErr && !certBad ? html`<p class="err">${S.pushErr} <button class="linkbtn" onClick=${() => worker().then((r) => r.showNotification("Orchestrate", { body: "Shown by this device itself, without a push", tag: "local-test" })).then(() => toast("Shown without a push: if you see it, this device can show notifications"), fail)}>Show one without a push</button> to tell whether pushes or notifications fail.</p>` : null}
    ${steps.length ? html`<div class="list setup"><div class="li">${G.cert}<span class="lt">Set up notifications on this ${IOS ? (/iPad/.test(UA) || !/iPhone/.test(UA) ? "iPad" : "iPhone") : ANDROID ? "Android phone" : "device"}
      <ol>${steps.map((x) => html`<li>${x}</li>`)}</ol>
      ${certBad ? html`<small>The certificate can vouch only for home-network addresses, never for a website. Fingerprint: <code class="fp">${n?.ca}</code></small>` : null}</span></div></div>` : null}
    <h5>Appearance</h5>
    <div class="list"><${Li} icon="moon" label="Theme" right=${html`<span class="seg">${["auto", "light", "dark"].map((t) => html`<button class=${theme === t ? "on" : ""} onClick=${() => setTheme(t)}>${t[0].toUpperCase() + t.slice(1)}</button>`)}</span>`} /></div>
    ${SETTING_ROWS.map(([group, rows]) => html`<h5>${group}</h5><div class="list">${rows.map(([k, label, note]) => html`<${Li} key=${k} label=${label} sub=${note} cls=${applies(k) ? "" : "off"}
      right=${html`<button class="switch" role="switch" aria-checked=${S.settings[k] ? "true" : "false"} aria-label=${label} disabled=${!applies(k)} onClick=${() => setting(k, !S.settings[k])}><span /></button>`} />`)}</div>`)}
    <p class="hint">Context and usage settings are kept on this computer, so every device shows the board the same; notifications and theme are each device's own.</p>
    <h5>Connection</h5>
    <div class="list">${lan ? html`
      <${Li} icon="lock" label="Home network · encrypted" sub=${`${n.ip}:${n.port} · ${S.conn ? "live" : "reconnecting…"}`} right=${html`<span class="dot ${S.conn ? "on" : ""}" />`} />
      ${n.device ? html`<${Li} icon="device" label="This device" sub=${`${n.device.name} · paired ${rel(n.device.paired)}`} />` : null}
      <${Li} icon="cert" label="Certificate" sub=${!SW ? "" : optional ? "Accepted in Safari · install it to drop the warning (optional)" : S.swOk ? "Trusted on this device" : certBad ? "Not trusted yet: the browser warns" : "Checking…"}
        right=${optional ? html`<span class=${certOpen ? "open" : ""}>${G.chev}</span>` : S.swOk ? "✓" : null} cls=${certBad ? "warn" : ""} run=${optional ? () => setCertOpen(!certOpen) : null} />`
      : html`<${Li} icon="lock" label="This computer" sub=${n?.lan ? `Also on the home network at ${n.ip}:${n.port}` : "Localhost only"} />
      <${Li} icon="device" label="Phones and tablets" sub="Pair a phone, see and disconnect devices" right=${G.chev} run=${() => set({ overlay: { kind: "phone", from: S.overlay } })} />`}
    </div>
    ${optional && certOpen ? html`<div class="list setup"><div class="li">${G.cert}<span class="lt">Trust this computer's certificate on this iPhone
      <ol>${certSteps().map((x) => html`<li>${x}</li>`)}</ol>
      <small>Optional: notifications and the Home Screen icon work without it. The certificate can vouch only for home-network addresses, never for a website. Fingerprint: <code class="fp">${n?.ca}</code></small></span></div></div>` : null}
  </div><//>`;
}
// the phone's menu, a sheet over the page: the frequent actions as tiles, then this session's actions, then the rest and Settings
const cmd = (label) => commands().find((c) => c.label.startsWith(label) && ![false, null, 0, "", undefined].includes(c.when));
// closing a sheet steps back in history on a phone; whatever its item opens waits until that has landed
const run = (fn) => () => { if (history.state?.ov) addEventListener("popstate", () => setTimeout(fn, 0), { once: true }); else setTimeout(fn, 0); set({ overlay: null }); };
// the open session's actions, as the menu and the phone's search list them
function sessionActions(s) {
  const resume = cmd("Resume session"), stop = cmd("Stop session"), restart = s.agent && cmd("Restart session"), shut = cmd(s.closed ? "Reopen" : "Close session");
  return [{ icon: "chat", label: "Comment on the session", run: run(sessionChat) }, { icon: "archive", label: "Archive finished rows", run: run(() => archive(true)) },
    resume && { icon: "play", label: "Resume", run: run(resume.run) }, stop && { icon: "stop", label: "Stop", run: run(stop.run) },
    restart && { icon: "restart", label: "Restart on its conversation", sub: "Applies an agent update", run: run(restart.run) },
    shut && { icon: "close", label: s.closed ? "Reopen session" : "Close session", right: s.closed ? null : "keeps its board", cls: s.closed ? "" : "danger", run: run(shut.run) }].filter(Boolean);
}
// a phone's search: the menu's rows (sessions with what they are doing, the open session's actions, orchestrate's pages), filtered as you type
const hit = (t, q) => { const k = q ? t.toLowerCase().indexOf(q.toLowerCase()) : -1; return k < 0 ? t : html`${t.slice(0, k)}<mark>${t.slice(k, k + q.length)}</mark>${t.slice(k + q.length)}`; };
const doing = (x) => x.status === "input" ? "needs you" : x.status === "working" && x.activity ? x.activity.text : x.status === "blocked" && x.why ? x.why : `${base(x.cwd)} · ${ago(x.updated)}`;
function Search() {
  const [q, setQ] = useState(""), field = useRef(), s = cur(), board = s && S.pane !== "sessions", deeper = (kind) => () => set({ overlay: { kind, from: S.overlay } });
  useLayoutEffect(() => { if (S.overlay.typing) field.current.focus({ preventScroll: true }); }, []);
  const groups = [["Sessions", ordered().map(({ s: x }) => ({ icon: html`<${SI} s=${x.status} sm />`, label: x.title, sub: doing(x), right: G.chev, run: run(() => go(x.id)) }))],
    [board && html`This session · <b>${s.title}</b>`, board ? sessionActions(s) : []],
    ["Orchestrate", [{ icon: "plus", label: "New session", run: run(newSession) }, { icon: "eye", label: S.closed ? "Hide closed sessions" : "Show closed sessions", run: run(() => set({ closed: !S.closed })) },
      { icon: "db", label: "Convos archive", right: G.chev, run: deeper("convos") }, { icon: "gauge", label: "Usage", sub: "5h and week limits, each session's share", right: G.chev, run: deeper("usage") },
      { icon: "gear", label: "Settings", sub: "Notifications, theme, context bars, usage", right: G.chev, run: deeper("settings") }]]].map(([h, rows]) => [h, rows.filter((x) => !q || x.label.toLowerCase().includes(q.toLowerCase()))]).filter(([, rows]) => rows.length);
  useKeys((e) => { if (e.key === "Escape") { e.preventDefault(); set({ overlay: null }); return true; } if (e.key === "Enter" && groups.length) { e.preventDefault(); groups[0][1][0].run(); return true; } return false; });
  return html`<${Modal} title="Search" onClose=${() => set({ overlay: null })}>
    <label class="msearch on">${G.search}<input ref=${field} type="search" enterkeyhint="go" placeholder="Sessions and actions" value=${q} onInput=${(e) => setQ(e.target.value)} />${q ? html`<button class="clr" aria-label="Clear" onClick=${(e) => { e.preventDefault(); setQ(""); field.current.focus(); }}>×</button>` : null}</label>
    <div class="mbody settings">${groups.map(([h, rows]) => html`<h5>${h}</h5><div class="list">${rows.map((x) => html`<${Li} ...${x} label=${hit(x.label, q)} />`)}</div>`)}${!groups.length ? html`<div class="empty">Nothing matches "${q}".</div>` : null}</div>
  <//>`;
}
function Menu() {
  const s = cur(), d = det(), board = s && S.pane !== "sessions", needing = S.sessions.filter((x) => x.status === "input" && !x.closed).length, asks = d ? openAsks(d).length : 0;
  const swap = (kind) => () => set({ overlay: { kind, from: { kind: "menu" } } }), sheet = useRef(), pull = useRef(null);
  // the handle means it: pulled down from its top, the sheet follows the finger and closes past 80 px, or springs back
  const touch = { onTouchStart: (e) => { pull.current = sheet.current.scrollTop <= 0 ? { y: e.touches[0].clientY, dy: 0 } : null; sheet.current.style.transition = "none"; },
    // a pull owns the gesture: the page behind neither scrolls along nor refreshes
    onTouchMove: (e) => { const g = pull.current; if (g) sheet.current.style.transform = `translateY(${g.dy = Math.max(0, e.touches[0].clientY - g.y)}px)`; if (g?.dy > 0 && e.cancelable) e.preventDefault(); },
    onTouchEnd: () => { const g = pull.current; pull.current = null; if (g?.dy > 80) return set({ overlay: null }); Object.assign(sheet.current.style, { transition: "transform .2s ease", transform: "" }); } };
  const tile = (icon, label, fn, badge = 0) => html`<button class="tile" disabled=${!fn} onClick=${fn && run(fn)}>${badge ? html`<span class="badge">${badge}</span>` : null}${G[icon]}<span>${label}</span></button>`;
  useKeys((e) => { if (e.key === "Escape") { e.preventDefault(); set({ overlay: null }); return true; } return false; });
  return html`<div class="scrim" onMouseDown=${(e) => e.target === e.currentTarget && set({ overlay: null })} onTouchMove=${(e) => e.target === e.currentTarget && e.cancelable && e.preventDefault()}><div class="modal msheet" ref=${sheet} ...${touch}>
    <div class="grab" />
    <button class="msearch" onClick=${() => { typeAway(); set({ overlay: { kind: "palette", from: { kind: "menu" }, typing: true } }); }}>${G.search}Search actions and sessions</button>
    <div class="tiles">${tile("plus", "New session", newSession)}${tile("answer", "Answer", asks ? () => focusAsk() : needing ? needs : null, asks || needing)}${tile("chat", "Comment", s ? sessionChat : null)}${tile("gauge", "Usage", swap("usage"))}</div>
    ${board ? html`<h5>This session · <b>${s.title}</b></h5><div class="list">${sessionActions(s).slice(1).map((x) => html`<${Li} ...${x} />`)}</div>` : null}
    <div class="list">
      <${Li} icon="db" label="Convos archive" right=${G.chev} run=${swap("convos")} />
      <${Li} icon="eye" label=${S.closed ? "Hide closed sessions" : "Show closed sessions"} run=${run(() => set({ closed: !S.closed }))} />
      <${Li} icon="gear" label="Settings" right=${G.chev} run=${swap("settings")} />
    </div>
  </div></div>`;
}

function Footer() {
  const it = selected(), d = det();
  return html`<footer class="foot">
    <${Hot} k=${["1", "…", "9"]}>sessions<//><${Hot} k=${["j", "k"]}>items<//><${Hot} k="c">${it ? `comment ${it.id}` : "comment session"}<//><${Hot} k=${["⇧", "C"]}>session chat<//>${it ? html`<${Hot} k="Esc">session<//>` : null}<${Hot} k="Space">preview<//>
    ${d && openAsks(d).length ? html`<${Hot} k="a">answer<//>` : null}<${Hot} k="n">new<//><${Hot} k=${["⌘", "K"]}>commands<//><${Hot} k="?">all keys<//>
    <span class="fright"><${ConvosChip} /><span class="conn"><span class="dot ${S.conn ? "on" : ""}" />${S.conn ? "live" : "reconnecting…"}</span></span>
  </footer>`;
}

function App() {
  const [, force] = useState(0);
  paint = () => force((x) => x + 1);
  const needing = S.sessions.filter((s) => s.status === "input" && !s.closed);
  useEffect(() => { document.title = needing.length ? `(${needing.length}) Orchestrate` : "Orchestrate"; });
  // on a phone the top bar leads back out of the pane: from a row or the session chat to the board, from the board to the sessions
  const deep = NARROW.matches && S.pane !== "sessions", s = cur();
  return html`<div class="shell">
    <div class="top ${deep ? "deep" : ""}">
      ${deep ? html`<button class="mback" onClick=${up}>${G.back}<span>${S.pane === "detail" && s ? s.title : "Sessions"}</span></button>` : html`<div class="brand">${G.logo}<span>Orchestrate</span></div>`}
      ${needing.length ? html`<button class="attention" title="Go to what needs you" onClick=${() => needYou(needing.find((s) => s.id === S.cur)?.id || needing[0].id)}><${SI} s="input" sm /><span class="n">${needing.length}</span><span class="mlabel">needs you</span><span class="long">${needing.length === 1 ? "session needs" : "sessions need"} you</span></button>` : null}
      <span class="spacer" />
      ${S.conn ? null : html`<span class="mconn">${G.wifi}Reconnecting</span>`}
      <${UsageChip} /><${UsageRing} />
      <${NetSwitch} />
      <button class="btn wide" onClick=${() => set({ overlay: { kind: "palette" } })}>Commands ${K("⌘", "K")}</button>
      <button class="btn mmore" title="Menu" aria-label="Menu" onClick=${() => set({ overlay: { kind: "menu" } })}>${G.menu}</button>
      <button class="btn mnew" title="New session (n)" onClick=${() => set({ overlay: { kind: "new" } })}><span class="mbtn">${G.plus}</span><span class="wide">New session ${K("n")}</span></button>
      <button class="btn wide" onClick=${() => set({ overlay: { kind: "help" } })}>${K("?")}</button>
    </div>
    <div class="main pane-${S.pane}"><${Sidebar} />${(() => { const s = cur(), d = det(); return html`<${Center} />${s && d ? html`<${Detail} s=${s} d=${d} />` : html`<aside class="detail" />`}`; })()}</div>
    <${Footer} />
    <${Overlay} />
    ${S.toast ? html`<div class="toast ${S.toast.err ? "err" : ""}" key=${S.toast.n}>${S.toast.err ? html`<${SI} s="failed" sm />` : html`<${SI} s="done" sm />`}${S.toast.text}</div>` : null}
  </div>`;
}

// ---------------------------------------------------------------- boot
(async function boot() {
  const theme = store("theme"); if (theme) document.documentElement.dataset.theme = theme;
  history.replaceState({ pane: S.pane, d: history.state?.d || 0 }, "", location.hash);
  render(html`<${App} />`, document.getElementById("app"));
  loadNet();
  addEventListener("keydown", onKey);
  try {
    [S.meta] = await Promise.all([api.get("/api/meta"), loadSessions()]);
    S.order = S.meta.order || [];
    S.settings = S.meta.settings;
    S.groups = S.meta.groups;
    S.sessions.forEach((s) => { S.prev[s.id] = s.status; });
    const r = restored();
    if (r) Object.assign(S, { sel: r.sel || {}, res: r.res || {}, closed: r.closed, drafts: r.drafts || {}, shown: r.shown || {}, restore: r });
    const want = r?.cur || location.hash.slice(1), o = ordered(), tapped = location.hash === "#needs";
    go(S.sessions.find((s) => s.id === want)?.id || S.sessions.find((s) => s.status === "input" && !s.closed)?.id || [...o].sort((a, b) => b.s.updated.localeCompare(a.s.updated))[0]?.s.id, false);
    // a tapped notification: an open tab gets a message from the service worker, a new one starts at /#needs
    if (tapped) needs();
    navigator.serviceWorker?.addEventListener("message", (e) => e.data === "needs" && needs());
    pushSync();
    connect();
    const rooms = () => api.get("/api/collab").then((c) => set({ collab: c })).catch(() => {});
    rooms();
    setInterval(rooms, 20000);
    if (r?.composer) setTimeout(focusComposer, 300);
    if (r) setTimeout(() => toast("Orchestrate updated"), 400);
  } catch (e) { fail(e); }
  loadConvos();
  if (S.settings.usage) api.get("/api/usage").then((u) => set({ usage: u })).catch(() => {});
  setInterval(() => { paint(); loadConvos(); loadNet(); }, 30000);
})();
