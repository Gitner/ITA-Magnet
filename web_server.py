"""
web_server.py — server HTTP per l'interfaccia web del crawler.

Espone:
  - / → HTML embedded con tab di ricerca + 6 tab di debug (about:debug)
  - /api/search → ricerca testuale sui magnet salvati
  - /api/live → counters aggregati
  - /api/funnel → 9 stage di conversione
  - /api/buckets → distribuzione Q-score frontier + reward stats
  - /api/q-top → top entità di ciascuna popolazione
  - /api/export → snapshot completo in JSON
"""

import glob
import json
import os
import time
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs


INDEX_HTML = r"""<!doctype html>
<html lang="it">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ITA Magnets</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@300;400;500;700&display=swap" rel="stylesheet">
<style>
  :root {
    --bg:#1a0e02; --bg-deep:#0d0700; --bg-soft:#20140a;
    --amber:#ffb000; --amber-dim:#cc8800; --amber-low:#5c3d00;
    --text:#e8c882; --muted:#8a7045; --line:#3a2810;
    --green:#88dd55; --red:#ee6644;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    background: var(--bg-deep); color: var(--text);
    font-family: "JetBrains Mono", ui-monospace, monospace;
    font-size: 13px; line-height: 1.5; min-height: 100vh;
  }
  body::before {
    content: ""; position: fixed; inset: 0; pointer-events: none; z-index: 1;
    background: repeating-linear-gradient(0deg,
      rgba(255,176,0,0.025) 0px, rgba(255,176,0,0.025) 1px,
      transparent 1px, transparent 3px);
  }
  body::after {
    content: ""; position: fixed; inset: 0; pointer-events: none; z-index: 2;
    background: radial-gradient(ellipse at center, transparent 50%, rgba(0,0,0,0.4) 100%);
  }
  .wrap { max-width: 1200px; margin: 0 auto; padding: 32px 20px 60px;
          position: relative; z-index: 3; }
  header {
    border-bottom: 1px solid var(--line); padding-bottom: 18px; margin-bottom: 24px;
    display: flex; align-items: baseline; justify-content: space-between;
    flex-wrap: wrap; gap: 12px;
  }
  .logo { color: var(--amber); font-weight: 700; font-size: 18px;
          letter-spacing: 0.06em; text-shadow: 0 0 8px rgba(255,176,0,0.5); }
  .logo .blink { animation: blink 1s step-end infinite; margin-left: 4px; }
  @keyframes blink { 50% { opacity: 0; } }
  .badge {
    background: var(--red); color: #fff; padding: 1px 8px; font-size: 10px;
    letter-spacing: 0.1em; margin-left: 8px; cursor: pointer; text-shadow: none;
  }
  .badge:hover { background: var(--amber); color: var(--bg-deep); }
  #stats { color: var(--muted); font-size: 12px; letter-spacing: 0.05em; }
  #stats b { color: var(--amber); font-weight: 500; }
  .search { position: relative; margin-bottom: 16px; }
  .search::before {
    content: "▶"; position: absolute; left: 14px; top: 50%;
    transform: translateY(-50%); color: var(--amber); font-size: 12px;
  }
  #q {
    width: 100%; background: var(--bg); border: 1px solid var(--line);
    color: var(--text); padding: 14px 14px 14px 38px;
    font-family: inherit; font-size: 15px; outline: none;
  }
  #q:focus { border-color: var(--amber);
             box-shadow: 0 0 0 1px var(--amber), 0 0 12px rgba(255,176,0,0.15); }
  .hint {
    display: flex; justify-content: space-between; margin-top: 8px;
    margin-bottom: 20px; color: var(--muted); font-size: 11px;
  }
  .tabs {
    display: flex; gap: 1px; background: var(--line); border: 1px solid var(--line);
    margin-bottom: 20px; overflow-x: auto;
  }
  .tab {
    background: var(--bg); border: none; color: var(--muted); padding: 10px 16px;
    font-family: inherit; font-size: 12px; letter-spacing: 0.05em;
    cursor: pointer; white-space: nowrap; transition: all 100ms; flex-shrink: 0;
  }
  .tab:hover { color: var(--text); background: var(--bg-soft); }
  .tab.active { background: var(--bg-soft); color: var(--amber);
                box-shadow: inset 0 -2px 0 var(--amber); }
  section.dbg { display: none; }
  section.dbg.active { display: block; }
  .rows { display: flex; flex-direction: column; gap: 1px;
          background: var(--line); border: 1px solid var(--line); }
  .row { background: var(--bg); padding: 10px 14px; }
  .row:hover { background: var(--bg-soft); }
  .row.flex { display: grid; grid-template-columns: 1fr auto; gap: 12px;
              align-items: center; }
  .name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-size: 13px; }
  .name mark { background: var(--amber-low); color: var(--amber); padding: 0 2px; }
  .actions { display: flex; gap: 6px; flex-shrink: 0; }
  .btn {
    background: transparent; border: 1px solid var(--line); color: var(--muted);
    font-family: inherit; font-size: 11px; padding: 4px 10px; cursor: pointer;
    text-decoration: none; letter-spacing: 0.05em; transition: all 100ms;
  }
  .btn:hover { border-color: var(--amber); color: var(--amber);
               background: rgba(255,176,0,0.05); }
  .msg { padding: 30px; text-align: center; color: var(--muted);
         background: var(--bg); border: 1px solid var(--line); }
  .msg::before { content: "// "; color: var(--amber-dim); }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
          gap: 12px; margin-bottom: 16px; }
  .card { background: var(--bg); border: 1px solid var(--line); padding: 14px 16px; }
  .card .label { color: var(--muted); font-size: 10px; letter-spacing: 0.1em;
                 text-transform: uppercase; margin-bottom: 6px; }
  .card .val { color: var(--amber); font-size: 22px; font-weight: 500; }
  .card .val.green { color: var(--green); }
  .card .val.red { color: var(--red); }
  .card .val.amber { color: var(--amber); }
  .funnel-step {
    background: var(--bg); border: 1px solid var(--line); padding: 12px 16px;
    margin-bottom: 8px; display: grid; grid-template-columns: 200px 1fr 100px;
    gap: 12px; align-items: center;
  }
  .funnel-step .stage { color: var(--muted); font-size: 11px; letter-spacing: 0.1em; }
  .funnel-step .bar-wrap { background: var(--bg-deep); height: 18px;
                           border: 1px solid var(--line); overflow: hidden; }
  .funnel-step .bar {
    background: linear-gradient(90deg, var(--amber-dim), var(--amber));
    height: 100%; transition: width 400ms;
  }
  .funnel-step .num { color: var(--amber); text-align: right;
                      font-variant-numeric: tabular-nums; }
  table { width: 100%; border-collapse: collapse; background: var(--bg);
          border: 1px solid var(--line); margin-bottom: 12px; }
  th, td { padding: 10px 14px; text-align: left;
           border-bottom: 1px solid var(--line); font-size: 12px; }
  th { color: var(--muted); font-weight: 500; font-size: 10px;
       letter-spacing: 0.1em; text-transform: uppercase; background: var(--bg-soft); }
  td.num { font-variant-numeric: tabular-nums; text-align: right; }
  td.pct { color: var(--amber); font-weight: 500; }
  td.pct.high { color: var(--green); }
  td.pct.low { color: var(--red); }
  .bucket-bar {
    display: grid; grid-template-columns: 120px 1fr 80px;
    gap: 12px; align-items: center; margin-bottom: 6px;
    background: var(--bg); border: 1px solid var(--line); padding: 8px 14px;
  }
  .bucket-bar .label { color: var(--muted); font-size: 11px; letter-spacing: 0.05em; }
  .bucket-bar .wrap { background: var(--bg-deep); height: 16px;
                      border: 1px solid var(--line); overflow: hidden; }
  .bucket-bar .fill { height: 100%; transition: width 400ms; }
  .bucket-bar .fill.top { background: var(--green); }
  .bucket-bar .fill.good { background: var(--amber); }
  .bucket-bar .fill.ok { background: var(--amber-dim); }
  .bucket-bar .fill.unk { background: var(--muted); }
  .bucket-bar .fill.bad { background: var(--red); }
  .bucket-bar .count { color: var(--amber); text-align: right;
                       font-variant-numeric: tabular-nums; }
  footer { margin-top: 32px; padding-top: 18px; border-top: 1px solid var(--line);
           color: var(--muted); font-size: 11px; text-align: center; letter-spacing: 0.06em; }
  @media (max-width: 700px) {
    .funnel-step { grid-template-columns: 1fr; gap: 4px; }
    .funnel-step .num { text-align: left; }
    .row.flex { grid-template-columns: 1fr; }
    .name { white-space: normal; word-break: break-all; }
    .grid { grid-template-columns: repeat(2, 1fr); }
    .bucket-bar { grid-template-columns: 1fr; }
  }
</style>
</head>
<body>
<div class="wrap">

  <header>
    <div>
      <span class="logo">ITA::MAGNETS<span class="blink">_</span></span>
      <span id="dbg-badge" class="badge" style="display:none">DEBUG · ✕</span>
    </div>
    <div id="stats">caricamento…</div>
  </header>

  <div class="search">
    <input id="q" type="text" autocomplete="off" autocapitalize="off"
           autocorrect="off" spellcheck="false"
           placeholder="cerca per titolo… (es: matrix, breaking bad, dune 2)">
  </div>
  <div class="hint">
    <span>più termini = AND logico</span>
    <span><kbd style="border:1px solid var(--line);padding:1px 5px;font-size:10px">esc</kbd> pulisci</span>
  </div>

  <div id="results"></div>

  <div id="debug-area" style="display:none">
    <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:0;flex-wrap:wrap">
      <nav class="tabs" style="margin-bottom:0;flex:1;min-width:280px">
        <button class="tab active" data-tab="live">📡 Live</button>
        <button class="tab" data-tab="funnel">🪣 Funnel</button>
        <button class="tab" data-tab="buckets">📊 Buckets</button>
        <button class="tab" data-tab="qtop">🧠 Q-Top</button>
        <button class="tab" data-tab="producers">🏆 Producers</button>
        <button class="tab" data-tab="runtime">⚙️ Runtime</button>
      </nav>
      <a href="/api/export" download class="btn" style="white-space:nowrap;margin-bottom:20px">📥 Export JSON</a>
    </div>

    <section class="dbg active" id="tab-live">
      <div class="grid" id="live-cards"></div>
      <div id="live-rates" class="card"></div>
      <div id="live-sensors" class="card" style="margin-top:8px"></div>
    </section>

    <section class="dbg" id="tab-funnel">
      <p style="color:var(--muted);margin-bottom:16px;font-size:11px">
        Funnel di conversione di questa sessione: cosa entra, cosa sopravvive.
      </p>
      <div id="funnel-content"></div>
    </section>

    <section class="dbg" id="tab-buckets">
      <p style="color:var(--muted);margin-bottom:16px;font-size:11px">
        Distribuzione dei nodi DHT della frontiera per fascia di Q-score.
      </p>
      <div id="buckets-content"></div>
      <div style="margin-top:24px"><h3 style="color:var(--muted);font-size:11px;letter-spacing:0.1em;text-transform:uppercase;margin-bottom:8px">Reward system stats</h3></div>
      <div class="grid" id="rs-cards"></div>
    </section>

    <section class="dbg" id="tab-qtop">
      <p style="color:var(--muted);margin-bottom:16px;font-size:11px">
        Due popolazioni: <b>DHT nodes</b> (indicatori, rispondenti BEP51/get_peers) e
        <b>seed peers</b> (portatori reali dei torrent, rispondenti BEP9).
      </p>
      <h3 style="color:var(--muted);font-size:11px;letter-spacing:0.1em;text-transform:uppercase;margin-bottom:8px">🌱 Top 20 SEED peers</h3>
      <table id="qtop-seeds"><thead><tr><th>Seed peer</th><th class="num">Q</th></tr></thead><tbody></tbody></table>
      <h3 style="color:var(--muted);font-size:11px;letter-spacing:0.1em;text-transform:uppercase;margin:16px 0 8px">🌐 Top 10 subnet /24 (seed)</h3>
      <table id="qtop-subnets"><thead><tr><th>Subnet</th><th class="num">Q</th></tr></thead><tbody></tbody></table>
      <h3 style="color:var(--muted);font-size:11px;letter-spacing:0.1em;text-transform:uppercase;margin:16px 0 8px">📡 Top 20 DHT nodes</h3>
      <table id="qtop-dht"><thead><tr><th>DHT node</th><th class="num">Q</th></tr></thead><tbody></tbody></table>
      <h3 style="color:var(--muted);font-size:11px;letter-spacing:0.1em;text-transform:uppercase;margin:16px 0 8px">📡 Top 10 subnet /24 (DHT)</h3>
      <table id="qtop-dht-subnets"><thead><tr><th>Subnet DHT</th><th class="num">Q</th></tr></thead><tbody></tbody></table>
    </section>

    <section class="dbg" id="tab-producers">
      <p style="color:var(--muted);margin-bottom:16px;font-size:11px">
        Entità che hanno PROVATAMENTE portato a torrent ITA confermati.
        Questi sono "ori puri" — ricevono priorità assoluta nelle decisioni.
      </p>
      <div class="grid" id="producer-cards"></div>
    </section>

    <section class="dbg" id="tab-runtime">
      <p style="color:var(--muted);margin-bottom:16px;font-size:11px">
        Salute del processo: memoria, sampler, performance.
      </p>
      <div class="grid" id="runtime-cards"></div>
    </section>
  </div>

  <footer>dht crawler ita · digita <code>about:debug</code> per analisi</footer>

</div>

<script>
"use strict";

const q = document.getElementById("q");
const results = document.getElementById("results");
const stats = document.getElementById("stats");
const dbgArea = document.getElementById("debug-area");
const dbgBadge = document.getElementById("dbg-badge");
const DBG_KEY = "dht-debug-mode";

let dT = null, inflight = null, currentTab = "live";

function setDebug(on) {
  if (on) {
    dbgArea.style.display = "block";
    dbgBadge.style.display = "inline-block";
    localStorage.setItem(DBG_KEY, "1");
    refreshCurrentTab();
  } else {
    dbgArea.style.display = "none";
    dbgBadge.style.display = "none";
    localStorage.removeItem(DBG_KEY);
  }
  q.value = ""; search("");
}
if (localStorage.getItem(DBG_KEY) === "1") setDebug(true);
dbgBadge.addEventListener("click", () => setDebug(false));

document.querySelectorAll(".tab").forEach(t => {
  t.addEventListener("click", () => {
    document.querySelectorAll(".tab").forEach(x => x.classList.remove("active"));
    document.querySelectorAll("section.dbg").forEach(x => x.classList.remove("active"));
    t.classList.add("active");
    document.getElementById("tab-" + t.dataset.tab).classList.add("active");
    currentTab = t.dataset.tab;
    refreshCurrentTab();
  });
});

function escapeHtml(s) {
  return s.replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"}[c]));
}
function escapeRegex(s) { return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"); }
function fmtN(n) {
  if (n >= 1e6) return (n/1e6).toFixed(1) + "M";
  if (n >= 1e3) return (n/1e3).toFixed(1) + "k";
  return String(n);
}
function fmtAge(s) {
  if (s < 60) return s + "s";
  if (s < 3600) return Math.floor(s/60) + "m";
  if (s < 86400) return Math.floor(s/3600) + "h";
  return Math.floor(s/86400) + "d";
}

function highlight(name, query) {
  if (!query) return escapeHtml(name);
  let html = escapeHtml(name);
  for (const t of query.trim().split(/\s+/)) {
    if (!t) continue;
    html = html.replace(new RegExp("(" + escapeRegex(t) + ")", "gi"), "<mark>$1</mark>");
  }
  return html;
}

async function search(query) {
  if (inflight) inflight.abort();
  const ctrl = new AbortController();
  inflight = ctrl;
  results.innerHTML = '<div class="rows"></div>';
  const rowsEl = results.querySelector(".rows");
  rowsEl.innerHTML = '<div class="msg">cerco…</div>';
  try {
    const r = await fetch("/api/search?q=" + encodeURIComponent(query), { signal: ctrl.signal });
    const items = await r.json();
    if (ctrl !== inflight) return;
    inflight = null;
    if (!items.length) {
      rowsEl.innerHTML = '<div class="msg">' +
        (query ? 'nessun risultato per "' + escapeHtml(query) + '"' : 'database vuoto') + '</div>';
      return;
    }
    let html = "";
    for (const r of items) {
      const magnet = "magnet:?xt=urn:btih:" + r.hash + "&dn=" + encodeURIComponent(r.name);
      html += '<div class="row flex">' +
        '<div class="name" title="' + escapeHtml(r.name) + '">' + highlight(r.name, query) + '</div>' +
        '<div class="actions">' +
          '<a class="btn" href="' + magnet + '">apri</a>' +
          '<button class="btn copy" data-magnet="' + magnet + '">copia</button>' +
        '</div></div>';
    }
    rowsEl.innerHTML = html;
    rowsEl.querySelectorAll(".copy").forEach(b => {
      b.addEventListener("click", () => {
        const text = b.dataset.magnet;
        const flash = (msg, color) => {
          const o = b.textContent;
          b.textContent = msg; b.style.color = color;
          setTimeout(() => { b.textContent = o; b.style.color = ""; }, 1200);
        };
        const fallback = () => {
          const ta = document.createElement("textarea");
          ta.value = text; ta.style.position = "fixed"; ta.style.opacity = "0";
          document.body.appendChild(ta); ta.select();
          let ok = false;
          try { ok = document.execCommand("copy"); } catch {}
          document.body.removeChild(ta);
          flash(ok ? "✓ ok" : "✗ err", "var(--amber)");
        };
        if (navigator.clipboard && window.isSecureContext) {
          navigator.clipboard.writeText(text).then(() => flash("✓ ok", "var(--amber)"), fallback);
        } else { fallback(); }
      });
    });
  } catch (e) {
    if (e.name !== "AbortError") {
      rowsEl.innerHTML = '<div class="msg">errore: ' + escapeHtml(e.message) + '</div>';
    }
  }
}

q.addEventListener("input", () => {
  clearTimeout(dT);
  const v = q.value.trim();
  if (v === "about:debug") { setDebug(true); return; }
  dT = setTimeout(() => search(v), 200);
});
q.addEventListener("keydown", e => { if (e.key === "Escape") { q.value = ""; search(""); } });

async function loadHeader() {
  try {
    const d = await fetch("/api/live").then(r => r.json());
    const itaH = d.uptime_sec > 0 ? (d.ita_saved / (d.uptime_sec/3600)).toFixed(1) : "0";
    stats.innerHTML = "magnet: <b>" + d.total_magnets.toLocaleString("it-IT") +
      "</b> · sessione: <b>" + d.ita_saved + "</b> · <b>" + itaH + " ITA/h</b>";
  } catch {}
}
loadHeader();
setInterval(loadHeader, 5000);

async function loadLive() {
  const d = await fetch("/api/live").then(r => r.json());

  // RATE/SEC è MEDIO (tot/uptime_sec), non istantaneo (oscillerebbe troppo)
  const uptimeSec = Math.max(1, d.uptime_sec);
  const discRate = d.discovered / uptimeSec;
  const resRate  = d.fast_ok / uptimeSec;
  const itaRate  = d.ita_saved / uptimeSec;

  const rates =
    '<div style="color:var(--muted);font-size:11px;margin-bottom:6px">RATE/SEC (medio su uptime)</div>' +
    '<div style="display:flex;gap:24px;flex-wrap:wrap">' +
      '<span>🛰 discovered <b style="color:var(--amber)">' + discRate.toFixed(2) + '</b>/s</span>' +
      '<span>✅ resolved <b style="color:var(--amber)">' + resRate.toFixed(3) + '</b>/s</span>' +
      '<span>🇮🇹 ita <b style="color:var(--green)">' + itaRate.toFixed(4) + '</b>/s</span>' +
    '</div>';
  document.getElementById("live-rates").innerHTML = rates;

  // SENSORI: efficienze e trend (cosa il meta-supervisor "sente")
  const cr = d.meta_current_rates || {};
  const br = d.meta_best_rates || {};
  const tr = d.meta_trends || {};
  function pct(v) { return ((v||0)*100).toFixed(1) + '%'; }
  function arrow(v) {
    if (v == null || v === 0) return '·';
    if (v > 0.05) return '↑';
    if (v < -0.05) return '↓';
    return '→';
  }
  function ratioColor(cur, best) {
    if (!best || best === 0) return 'var(--muted)';
    const r = cur / best;
    if (r >= 0.95) return 'var(--green)';
    if (r >= 0.70) return 'var(--amber)';
    return 'var(--red)';
  }
  const sensors =
    '<div style="color:var(--muted);font-size:11px;margin-bottom:6px">SENSORI (finestra 60s, baseline = 75° percentile)</div>' +
    '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:6px 16px;font-size:11px">' +
      '<span>🛰 disc/s: <b style="color:' + ratioColor(cr.discovered_per_sec, br.discovered_per_sec) + '">' + (cr.discovered_per_sec||0).toFixed(2) + '</b> / ' + (br.discovered_per_sec||0).toFixed(2) + ' ' + arrow(tr.discovered) + '</span>' +
      '<span>✅ resolved/s: <b style="color:' + ratioColor(cr.fast_ok_per_sec, br.fast_ok_per_sec) + '">' + (cr.fast_ok_per_sec||0).toFixed(3) + '</b> / ' + (br.fast_ok_per_sec||0).toFixed(3) + ' ' + arrow(tr.fast_ok) + '</span>' +
      '<span>🇮🇹 ITA/h: <b style="color:' + ratioColor(cr.ita_per_hour, br.ita_per_hour) + '">' + (cr.ita_per_hour||0).toFixed(1) + '</b> / ' + (br.ita_per_hour||0).toFixed(1) + ' ' + arrow(tr.ita) + '</span>' +
      '<span>📡 values eff: <b style="color:var(--amber)">' + pct(cr.values_efficiency) + '</b> (best ' + pct(br.values_efficiency) + ')</span>' +
      '<span>🔌 BEP9 eff: <b style="color:var(--amber)">' + pct(cr.resolve_efficiency) + '</b> (best ' + pct(br.resolve_efficiency) + ')</span>' +
      '<span>🆕 novelty: <b style="color:var(--amber)">' + pct(cr.novelty_ratio) + '</b> (best ' + pct(br.novelty_ratio) + ')</span>' +
      '<span>💰 ITA/Mq: <b style="color:var(--amber)">' + (cr.ita_per_mquery||0).toFixed(2) + '</b></span>' +
    '</div>';
  document.getElementById("live-sensors").innerHTML = sensors;

  const itaPct = d.fast_ok > 0 ? (d.ita_saved/d.fast_ok*100).toFixed(2) : "0";
  const itaH = d.uptime_sec > 0 ? (d.ita_saved/(d.uptime_sec/3600)).toFixed(1) : "0";
  const valuesRate = d.get_peers_sent > 0 ? (d.values_received/d.get_peers_sent*100).toFixed(1) : "0";

  const cards = [
    ['Uptime', fmtAge(d.uptime_sec)],
    ['Discovered', fmtN(d.discovered)],
    ['Resolved OK', fmtN(d.fast_ok) + ' / ' + fmtN(d.fast_tried)],
    ['Resolve rate', (d.fast_tried > 0 ? (d.fast_ok/d.fast_tried*100).toFixed(2) : "0") + '%'],
    ['BEP51 received', fmtN(d.samples_received)],
    ['Get_peers/values', fmtN(d.get_peers_sent) + ' → ' + valuesRate + '%'],
    ['Q-rejected', fmtN(d.rejected_q_negative || 0), 'red'],
    ['Queue full', fmtN(d.queue_full || 0), d.queue_full > 0 ? 'red' : ''],
    ['🎯 Seed follow runs', d.seed_follow_runs || 0],
    ['🧭 Meta state',
        (d.meta_state || 'normal').toUpperCase(),
        d.meta_state === 'panic' ? 'red' :
        (d.meta_state === 'probing' ? 'amber' :
        (d.meta_state === 'plateau' ? 'amber' : 'green'))],
    ['🧭 Panic / Probe / Recover',
        (d.meta_panic_triggers || 0) + ' / ' +
        (d.meta_probing_triggers || 0) + ' / ' +
        (d.meta_recoveries || 0)],
    ['🧭 Plateau · Purges',
        (d.meta_plateau_accepted || 0) + ' · ' + (d.meta_purge_forced || 0)],
    ['🧭 Eps · tick',
        (d.frontier_epsilon != null ? d.frontier_epsilon.toFixed(2) : '0.15') +
        ' · ×' +
        (d.frontier_tick_mult != null ? d.frontier_tick_mult.toFixed(1) : '1.0')],
    ['⚙️ Workers',
        d.current_workers || 300,
        (d.sensors && d.sensors.has_headroom) ? 'green' :
        (d.sensors && d.sensors.saturated) ? 'red' : 'amber'],
    ['⚙️ BEP9 t/o · batch',
        (d.current_bep9_timeout != null ? d.current_bep9_timeout.toFixed(1) : '4.0') + 's · ' +
        (d.sampling_batch || 30)],
    ['📊 RAM · Queue',
        (d.sensors ? (d.sensors.ram_used_pct*100).toFixed(0) : '0') + '% · ' +
        (d.sensors ? (d.sensors.queue_pct*100).toFixed(0) : '0') + '%',
        (d.sensors && d.sensors.saturated) ? 'red' :
        (d.sensors && d.sensors.has_headroom) ? 'green' : 'amber'],
    ['🇮🇹 ITA salvati', d.ita_saved, 'green'],
    ['🇮🇹 ITA/h', itaH, 'green'],
    ['🇮🇹 ITA su IT IP', (d.italian_seed_ita || 0) + ' / ' + (d.italian_seed_attempts || 0)],
    ['ITA producers', (d.ita_producers_seed || 0) + ' seed · ' + (d.ita_producers_dht || 0) + ' DHT'],
    ['Frontiera DHT', d.frontier_total + ' / ' + d.frontier_max],
    ['Nodi top 🏆', (d.frontier_top || 0) + ' · ' + (d.frontier_good || 0) + ' good'],
  ];
  document.getElementById("live-cards").innerHTML = cards.map(([l,v,cls]) =>
    '<div class="card"><div class="label">' + l + '</div>' +
    '<div class="val ' + (cls||'') + '">' + v + '</div></div>'
  ).join("");
}

async function loadFunnel() {
  const f = await fetch("/api/funnel").then(r => r.json());
  const stages = [
    ['Discovered', f.discovered],
    ['BEP51 samples', f.samples_received],
    ['Get_peers sent', f.get_peers_sent],
    ['Values received', f.values_received],
    ['Resolve attempted', f.resolve_attempted],
    ['Q-rejected', f.q_rejected],
    ['Resolved OK', f.resolved],
    ['Timeouts', f.timeouts],
    ['🇮🇹 ITA salvati', f.ita_saved],
  ];
  const max = Math.max(...stages.map(s => s[1])) || 1;
  document.getElementById("funnel-content").innerHTML = stages.map(([n,v]) =>
    '<div class="funnel-step">' +
      '<div class="stage">' + n + '</div>' +
      '<div class="bar-wrap"><div class="bar" style="width:' + (v/max*100) + '%"></div></div>' +
      '<div class="num">' + Number(v).toLocaleString("it-IT") + '</div>' +
    '</div>'
  ).join("");
}

async function loadBuckets() {
  const d = await fetch("/api/buckets").then(r => r.json());
  const buckets = [
    ['Top (Q≥100)', d.frontier_top, 'top'],
    ['Good (Q≥20)', d.frontier_good, 'good'],
    ['OK (Q>0)',    d.frontier_ok, 'ok'],
    ['Unknown',     d.frontier_unknown, 'unk'],
    ['Bad (Q<0)',   d.frontier_bad, 'bad'],
  ];
  const max = Math.max(...buckets.map(b => b[1])) || 1;
  document.getElementById("buckets-content").innerHTML = buckets.map(([l,v,cls]) =>
    '<div class="bucket-bar">' +
      '<div class="label">' + l + '</div>' +
      '<div class="wrap"><div class="fill ' + cls + '" style="width:' + (v/max*100) + '%"></div></div>' +
      '<div class="count">' + v + '</div>' +
    '</div>'
  ).join("");

  const rsd = d.rs_dht_nodes || {};
  const rsp = d.rs_seed_peers || {};
  const rsh = d.rs_hashes || {};
  const rss = d.rs_subnets || {};
  const rsds = d.rs_dht_subnets || {};
  const cards = [
    ['📡 DHT nodes', rsd.size || 0],
    ['📡 DHT Q>0', rsd.positive || 0],
    ['📡 Q max DHT', (rsd.max || 0).toFixed(1)],
    ['🌱 Seed peers', rsp.size || 0],
    ['🌱 Seed Q>0', rsp.positive || 0],
    ['🌱 Q max seed', (rsp.max || 0).toFixed(1)],
    ['Hash tracciati', fmtN(rsh.size || 0)],
    ['Subnet seed', rss.size || 0],
    ['Subnet DHT', rsds.size || 0],
    ['Total rewards', fmtN((rsd.rewards||0)+(rsp.rewards||0)+(rsh.rewards||0)+(rss.rewards||0)+(rsds.rewards||0))],
    ['Total punish', fmtN((rsd.punishments||0)+(rsp.punishments||0)+(rsh.punishments||0)+(rss.punishments||0))],
  ];
  document.getElementById("rs-cards").innerHTML = cards.map(([l,v]) =>
    '<div class="card"><div class="label">' + l + '</div><div class="val">' + v + '</div></div>'
  ).join("");
}

async function loadQTop() {
  const d = await fetch("/api/q-top").then(r => r.json());
  function renderTable(selector, rows, threshold) {
    const tbody = document.querySelector(selector);
    if (!rows || !rows.length) {
      tbody.innerHTML = '<tr><td colspan="2" style="text-align:center;padding:20px;color:var(--muted)">nessuna entry</td></tr>';
      return;
    }
    tbody.innerHTML = rows.map(([k, q]) => {
      const cls = q >= threshold ? 'high' : (q < 0 ? 'low' : '');
      return '<tr>' +
        '<td><code style="color:var(--amber)">' + escapeHtml(k) + '</code></td>' +
        '<td class="num pct ' + cls + '">' + q.toFixed(1) + '</td>' +
      '</tr>';
    }).join("");
  }
  renderTable("#qtop-seeds tbody", d.seed_peers, 100);
  renderTable("#qtop-subnets tbody", d.subnets, 30);
  renderTable("#qtop-dht tbody", d.dht_nodes, 60);
  renderTable("#qtop-dht-subnets tbody", d.dht_subnets, 15);
}

async function loadProducers() {
  const d = await fetch("/api/live").then(r => r.json());
  const cards = [
    ['🌱 Seed peers ITA confermati', d.ita_producers_seed || 0],
    ['🌐 Subnet con ITA', d.ita_producers_subnet || 0],
    ['📡 DHT nodes che hanno indicato ITA', d.ita_producers_dht || 0],
    ['🇮🇹 ITA totali', d.ita_saved, 'green'],
    ['🇮🇹 ITA su IP italiani', (d.italian_seed_ita || 0)],
    ['🇮🇹 Tentativi su IP italiani', (d.italian_seed_attempts || 0)],
    ['IT-static range', d.geoip_size || 0],
    ['Cov. IPv4', (d.geoip_coverage_pct || 0).toFixed(3) + '%'],
  ];
  document.getElementById("producer-cards").innerHTML = cards.map(([l,v,cls]) =>
    '<div class="card"><div class="label">' + l + '</div>' +
    '<div class="val ' + (cls||'') + '">' + v + '</div></div>'
  ).join("");
}

async function loadRuntime() {
  const d = await fetch("/api/live").then(r => r.json());
  let tempStr = "n/d", tempColor = "";
  if (d.cpu_temp_c && d.cpu_temp_c > 0) {
    tempStr = d.cpu_temp_c.toFixed(1) + " °C";
    if (d.cpu_temp_c >= 75) tempColor = "color:var(--red)";
    else if (d.cpu_temp_c >= 60) tempColor = "color:var(--amber)";
    else tempColor = "color:var(--green)";
  }
  const cards = [
    ['🌡 Temp CPU', tempStr, tempColor],
    ['💾 RSS', d.rss_mb ? d.rss_mb.toFixed(0) + ' MB' : '—'],
    ['🧵 Tasks', d.tasks || '—'],
    ['🌐 Frontiera', d.frontier_total + ' / ' + d.frontier_max],
    ['📡 Sample TX', d.samples_sent],
    ['🎯 Sample RX', d.samples_received],
    ['🧹 Purged total', d.purged_total],
  ];
  document.getElementById("runtime-cards").innerHTML = cards.map(([l,v,style]) =>
    '<div class="card"><div class="label">' + l + '</div>' +
    '<div class="val" style="' + (style||'') + '">' + v + '</div></div>'
  ).join("");
}

function refreshCurrentTab() {
  if (dbgArea.style.display === "none") return;
  switch (currentTab) {
    case "live":      loadLive(); break;
    case "funnel":    loadFunnel(); break;
    case "buckets":   loadBuckets(); break;
    case "qtop":      loadQTop(); break;
    case "producers": loadProducers(); break;
    case "runtime":   loadRuntime(); break;
  }
}
setInterval(refreshCurrentTab, 3000);
search("");
q.focus();
</script>
</body>
</html>
"""


def read_cpu_temp() -> float:
    # Path fissi comuni (ARM thermal_zone + hwmon generici)
    candidates = [
        "/sys/class/thermal/thermal_zone0/temp",
        "/sys/class/hwmon/hwmon0/temp1_input",
        "/sys/class/hwmon/hwmon1/temp1_input",
    ]
    for path in candidates:
        try:
            with open(path) as f:
                v = int(f.read().strip()) / 1000
                if 0 < v < 150:
                    return v
        except (FileNotFoundError, ValueError, PermissionError):
            continue
    # Scansione hwmon generica: cerca coretemp/k10temp (x86 Intel/AMD)
    for base in sorted(glob.glob("/sys/class/hwmon/hwmon*")):
        try:
            with open(os.path.join(base, "name")) as f:
                name = f.read().strip()
        except OSError:
            name = ""
        if name in ("coretemp", "k10temp", "zenpower", "acpitz"):
            # Preferisci "Package id 0" (di solito temp1 su coretemp),
            # altrimenti il primo tempN_input leggibile
            temps = sorted(glob.glob(os.path.join(base, "temp*_input")))
            for tpath in temps:
                try:
                    with open(tpath) as f:
                        v = int(f.read().strip()) / 1000
                        if 0 < v < 150:
                            return v
                except (OSError, ValueError):
                    continue
    return -1


def read_rss_mb() -> float:
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except Exception:
        pass
    return 0


class WebServer:
    def __init__(self, db_path, geoip_obj, rewards_system, frontier,
                 counters, start_time, crawler=None):
        self.db_path = db_path
        self.geoip = geoip_obj
        self.rewards = rewards_system
        self.frontier = frontier
        self.counters = counters
        self.start_time = start_time
        self.crawler = crawler   # accesso a meta_state, meta_best_rates
        self._httpd = None

    def make_handler(server_self):

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args, **kwargs):
                pass

            def do_GET(self):
                parsed = urlparse(self.path)
                path = parsed.path
                qs = parse_qs(parsed.query)
                try:
                    if path == "/":
                        self._send_html(INDEX_HTML)
                    elif path == "/api/search":
                        self._handle_search(qs)
                    elif path == "/api/live":
                        self._handle_live()
                    elif path == "/api/funnel":
                        self._handle_funnel()
                    elif path == "/api/buckets":
                        self._handle_buckets()
                    elif path == "/api/q-top":
                        self._handle_qtop()
                    elif path == "/api/export":
                        self._handle_export()
                    else:
                        self.send_error(404)
                except BrokenPipeError:
                    pass
                except Exception as e:
                    try:
                        self.send_error(500, str(e))
                    except Exception:
                        pass

            def _send_html(self, html):
                data = html.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _send_json(self, obj, headers=None):
                data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                if headers:
                    for k, v in headers.items():
                        self.send_header(k, v)
                self.end_headers()
                self.wfile.write(data)

            def _query_db(self, sql, args=()):
                import sqlite3
                con = sqlite3.connect(
                    f"file:{server_self.db_path}?mode=ro", uri=True, timeout=5
                )
                try:
                    return con.execute(sql, args).fetchall()
                finally:
                    con.close()

            def _handle_search(self, qs):
                q = (qs.get("q", [""])[0] or "").strip()
                if not q:
                    rows = self._query_db(
                        "SELECT name, hash FROM magnets ORDER BY id DESC LIMIT 100"
                    )
                else:
                    terms = q.split()
                    where = " AND ".join(["LOWER(name) LIKE ?"] * len(terms))
                    args = tuple("%" + t.lower() + "%" for t in terms)
                    rows = self._query_db(
                        f"SELECT name, hash FROM magnets WHERE {where} ORDER BY id DESC LIMIT 100",
                        args,
                    )
                self._send_json([{"name": n, "hash": h} for n, h in rows])

            def _build_live_payload(self):
                total_magnets = 0
                try:
                    rows = self._query_db("SELECT COUNT(*) FROM magnets")
                    if rows:
                        total_magnets = rows[0][0]
                except Exception:
                    pass

                payload = dict(server_self.counters)
                payload.update(server_self.geoip.stats())
                payload.update(server_self.frontier.stats())
                payload.update(server_self.rewards.stats())
                payload["uptime_sec"] = int(time.time() - server_self.start_time)
                payload["total_magnets"] = total_magnets
                payload["cpu_temp_c"] = read_cpu_temp()
                payload["rss_mb"] = read_rss_mb()

                # Meta-supervisor visibility
                if server_self.crawler is not None:
                    cr = server_self.crawler
                    payload["meta_state"] = cr.meta_state
                    payload["meta_best_rates"] = cr.meta_best_rates
                    payload["frontier_epsilon"] = server_self.frontier.epsilon_explore
                    payload["frontier_tick_mult"] = server_self.frontier.tick_multiplier
                    # Hard params dinamici (visualizzati come "manopole")
                    payload["current_workers"] = cr.current_workers
                    payload["current_bep9_timeout"] = cr.current_bep9_timeout
                    payload["sampling_batch"] = server_self.frontier.sampling_batch
                    # Sensori risorse (cosa il sistema vede)
                    payload["sensors"] = cr.sensors
                    # Espone l'ultima finestra calcolata di rate + efficienze
                    if cr.meta_history:
                        last = cr.meta_history[-1]
                        payload["meta_current_rates"] = last
                    else:
                        payload["meta_current_rates"] = {}
                    # Trend recenti per la UI
                    if hasattr(cr, "_trend") and len(cr.meta_history) >= 5:
                        payload["meta_trends"] = {
                            "discovered": cr._trend("discovered_per_sec"),
                            "fast_ok":    cr._trend("fast_ok_per_sec"),
                            "ita":        cr._trend("ita_per_hour"),
                        }
                    else:
                        payload["meta_trends"] = {}
                return payload

            def _handle_live(self):
                self._send_json(self._build_live_payload())

            def _handle_funnel(self):
                c = server_self.counters
                fr = server_self.frontier.stats()
                self._send_json({
                    "discovered": c.get("discovered", 0),
                    "samples_received": fr.get("samples_received", 0),
                    "get_peers_sent": c.get("get_peers_sent", 0),
                    "values_received": c.get("values_received", 0),
                    "resolve_attempted": c.get("fast_tried", 0),
                    "q_rejected": c.get("rejected_q_negative", 0),
                    "resolved": c.get("fast_ok", 0),
                    "timeouts": c.get("timeouts", 0),
                    "ita_saved": c.get("ita_saved", 0),
                })

            def _handle_buckets(self):
                fr = server_self.frontier.stats()
                rs = server_self.rewards.stats()
                payload = {
                    "frontier_top": fr.get("frontier_top", 0),
                    "frontier_good": fr.get("frontier_good", 0),
                    "frontier_ok": fr.get("frontier_ok", 0),
                    "frontier_unknown": fr.get("frontier_unknown", 0),
                    "frontier_bad": fr.get("frontier_bad", 0),
                }
                payload.update(rs)
                self._send_json(payload)

            def _handle_qtop(self):
                top_dht = server_self.rewards.top_dht_nodes(20)
                top_seeds = server_self.rewards.top_seed_peers(20)
                top_subnets = server_self.rewards.top_subnets(10)
                top_dht_subnets = server_self.rewards.top_dht_subnets(10)
                self._send_json({
                    "dht_nodes": [(k, round(v, 1)) for k, v in top_dht if v > 0],
                    "seed_peers": [(k, round(v, 1)) for k, v in top_seeds if v > 0],
                    "subnets": [(k, round(v, 1)) for k, v in top_subnets if v > 0],
                    "dht_subnets": [(k, round(v, 1)) for k, v in top_dht_subnets if v > 0],
                })

            def _handle_export(self):
                payload = self._build_live_payload()

                top_dht = server_self.rewards.top_dht_nodes(50)
                top_seeds = server_self.rewards.top_seed_peers(50)
                top_subnets = server_self.rewards.top_subnets(20)
                top_dht_subnets = server_self.rewards.top_dht_subnets(20)

                full = {
                    "exported_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                    "counters": payload,
                    "top_dht_nodes": [{"key": k, "q": round(v, 1)} for k, v in top_dht if v > 0],
                    "top_seed_peers": [{"key": k, "q": round(v, 1)} for k, v in top_seeds if v > 0],
                    "top_subnets": [{"key": k, "q": round(v, 1)} for k, v in top_subnets if v > 0],
                    "top_dht_subnets": [{"key": k, "q": round(v, 1)} for k, v in top_dht_subnets if v > 0],
                }
                filename = f"crawler-export-{time.strftime('%Y%m%d-%H%M')}.json"
                self._send_json(full, headers={
                    "Content-Disposition": f'attachment; filename="{filename}"'
                })

        return Handler

    def start(self, port: int):
        handler = self.make_handler()
        self._httpd = ThreadingHTTPServer(("0.0.0.0", port), handler)
        threading.Thread(target=self._httpd.serve_forever, daemon=True).start()
        print(f"🌐 Web server: http://0.0.0.0:{port}")

    def stop(self):
        if self._httpd:
            self._httpd.shutdown()
