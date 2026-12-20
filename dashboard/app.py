"""FraudStream dashboard backed by either injected test records or Cassandra."""
import os
from flask import Flask, jsonify, render_template_string, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

T = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>FraudStream — Risk Operations</title>
  <style>
    :root {
      --bg: #f1f5f9;
      --surface: #ffffff;
      --surface-muted: #f8fafc;
      --border: #e2e8f0;
      --text: #0f172a;
      --text-muted: #64748b;
      --primary: #2563eb;
      --allow: #16a34a;
      --allow-bg: #dcfce7;
      --review: #d97706;
      --review-bg: #fef3c7;
      --block: #dc2626;
      --block-bg: #fee2e2;
      --shadow: 0 1px 3px rgba(15, 23, 42, 0.06), 0 1px 2px rgba(15, 23, 42, 0.04);
      --radius: 12px;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }
    .topbar {
      background: #0f172a;
      color: #f8fafc;
      padding: 1rem 2rem;
      border-bottom: 1px solid #1e293b;
    }
    .topbar-inner {
      max-width: 1200px;
      margin: 0 auto;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 1rem;
      flex-wrap: wrap;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 0.75rem;
    }
    .brand-icon {
      width: 38px;
      height: 38px;
      border-radius: 10px;
      background: linear-gradient(135deg, #3b82f6, #1d4ed8);
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
    }
    .brand h1 {
      margin: 0;
      font-size: 1.15rem;
      font-weight: 700;
      letter-spacing: -0.01em;
    }
    .brand p {
      margin: 0;
      font-size: 0.8rem;
      color: #94a3b8;
    }
    .controls {
      display: flex;
      align-items: center;
      gap: 0.75rem;
      flex-wrap: wrap;
    }
    .live-pill {
      display: inline-flex;
      align-items: center;
      gap: 0.45rem;
      background: rgba(22, 163, 74, 0.16);
      color: #4ade80;
      border: 1px solid rgba(74, 222, 128, 0.3);
      padding: 0.3rem 0.7rem;
      border-radius: 999px;
      font-size: 0.75rem;
      font-weight: 600;
    }
    .live-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: #4ade80;
      animation: pulse 1.8s infinite;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; transform: scale(1); }
      50% { opacity: 0.45; transform: scale(0.85); }
    }
    .btn {
      background: #1e293b;
      color: #e2e8f0;
      border: 1px solid #334155;
      border-radius: 8px;
      padding: 0.4rem 0.8rem;
      font-size: 0.8rem;
      font-weight: 500;
      cursor: pointer;
      transition: background 0.15s;
    }
    .btn:hover { background: #334155; }
    .btn.active {
      background: var(--primary);
      border-color: var(--primary);
      color: #fff;
    }
    .container {
      max-width: 1200px;
      margin: 1.5rem auto 3rem;
      padding: 0 1.5rem;
    }
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 1rem;
      margin-bottom: 1.25rem;
    }
    .kpi-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 1.15rem 1.25rem;
      box-shadow: var(--shadow);
      border-top: 3px solid var(--border);
      transition: transform 0.15s ease;
    }
    .kpi-card:hover { transform: translateY(-2px); }
    .kpi-card.total { border-top-color: var(--primary); }
    .kpi-card.allow { border-top-color: var(--allow); }
    .kpi-card.alerts { border-top-color: var(--review); }
    .kpi-card.blocked { border-top-color: var(--block); }
    .kpi-label {
      font-size: 0.78rem;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--text-muted);
    }
    .kpi-value {
      font-size: 1.9rem;
      font-weight: 700;
      margin: 0.25rem 0 0.15rem;
      font-variant-numeric: tabular-nums;
    }
    .kpi-sub {
      font-size: 0.8rem;
      color: var(--text-muted);
    }
    .panel {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      box-shadow: var(--shadow);
      overflow: hidden;
      margin-bottom: 1.25rem;
    }
    .dist-wrap {
      padding: 1rem 1.25rem;
    }
    .dist-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 0.6rem;
      font-size: 0.85rem;
      font-weight: 600;
    }
    .dist-legend {
      display: flex;
      gap: 1rem;
      font-size: 0.78rem;
      font-weight: 500;
      color: var(--text-muted);
    }
    .legend-dot {
      display: inline-block;
      width: 9px;
      height: 9px;
      border-radius: 50%;
      margin-right: 4px;
    }
    .dist-bar {
      height: 10px;
      background: var(--surface-muted);
      border-radius: 999px;
      overflow: hidden;
      display: flex;
    }
    .dist-seg { height: 100%; transition: width 0.3s ease; }
    .toolbar {
      padding: 1rem 1.25rem;
      border-bottom: 1px solid var(--border);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 1rem;
      flex-wrap: wrap;
      background: var(--surface-muted);
    }
    .filter-group {
      display: flex;
      gap: 0.4rem;
      flex-wrap: wrap;
    }
    .filter-btn {
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--text-muted);
      border-radius: 8px;
      padding: 0.38rem 0.75rem;
      font-size: 0.82rem;
      font-weight: 600;
      cursor: pointer;
    }
    .filter-btn.active {
      background: #0f172a;
      color: #fff;
      border-color: #0f172a;
    }
    .search-input {
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 0.42rem 0.75rem;
      font-size: 0.85rem;
      min-width: 240px;
      outline: none;
    }
    .search-input:focus { border-color: var(--primary); }
    .table-wrap { overflow-x: auto; }
    table {
      width: 100%;
      border-collapse: collapse;
      text-align: left;
    }
    th {
      padding: 0.75rem 1.25rem;
      font-size: 0.75rem;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--text-muted);
      border-bottom: 1px solid var(--border);
      background: var(--surface);
    }
    td {
      padding: 0.85rem 1.25rem;
      border-bottom: 1px solid var(--border);
      font-size: 0.9rem;
      vertical-align: middle;
    }
    tbody tr:hover { background: var(--surface-muted); }
    tbody tr:last-child td { border-bottom: none; }
    .mono {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      font-size: 0.85rem;
      font-weight: 500;
    }
    .badge {
      display: inline-flex;
      align-items: center;
      gap: 0.35rem;
      padding: 0.22rem 0.65rem;
      border-radius: 999px;
      font-size: 0.76rem;
      font-weight: 700;
      letter-spacing: 0.02em;
    }
    .badge-APPROVE, .badge-ALLOW { background: var(--allow-bg); color: var(--allow); }
    .badge-REVIEW { background: var(--review-bg); color: var(--review); }
    .badge-BLOCK { background: var(--block-bg); color: var(--block); }
    .risk-cell {
      display: flex;
      align-items: center;
      gap: 0.6rem;
      min-width: 140px;
    }
    .risk-num {
      font-variant-numeric: tabular-nums;
      font-weight: 600;
      width: 38px;
    }
    .risk-track {
      flex: 1;
      height: 7px;
      background: #e2e8f0;
      border-radius: 999px;
      overflow: hidden;
    }
    .risk-fill { height: 100%; border-radius: 999px; }
    .reason-tag {
      display: inline-block;
      background: #f1f5f9;
      border: 1px solid #cbd5e1;
      color: #334155;
      border-radius: 6px;
      padding: 0.15rem 0.5rem;
      font-size: 0.78rem;
      margin: 0.1rem 0.2rem 0.1rem 0;
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    }
    .muted { color: var(--text-muted); font-size: 0.85rem; }
    .empty-state {
      text-align: center;
      padding: 3rem 1.5rem;
      color: var(--text-muted);
    }
    .footer-note {
      font-size: 0.78rem;
      color: var(--text-muted);
      text-align: right;
    }
  </style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand">
        <div class="brand-icon" aria-hidden="true">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"/>
            <path d="M9 12l2 2 4-4"/>
          </svg>
        </div>
        <div>
          <h1>FraudStream — Risk Operations</h1>
          <p>Real-Time Payment Fraud Detection &amp; Decision Feed</p>
        </div>
      </div>
      <div class="controls">
        <span class="live-pill"><span class="live-dot"></span>LIVE FEED</span>
        <button id="autoBtn" class="btn active" type="button" onclick="toggleAuto()">Auto-refresh: ON</button>
        <button class="btn" type="button" onclick="refreshData()">Refresh</button>
      </div>
    </div>
  </header>

  <main class="container">
    <section class="kpi-grid">
      <div class="kpi-card total">
        <div class="kpi-label">Total Events</div>
        <div class="kpi-value" id="kpiTotal">{{ s.total }}</div>
        <div class="kpi-sub">Recent decisions window (max 50)</div>
      </div>
      <div class="kpi-card allow">
        <div class="kpi-label">Allowed</div>
        <div class="kpi-value" id="kpiAllow">{{ s.total - s.alerts }}</div>
        <div class="kpi-sub" id="kpiAllowSub">Safe transactions</div>
      </div>
      <div class="kpi-card alerts">
        <div class="kpi-label">Alerts (Review + Block)</div>
        <div class="kpi-value" id="kpiAlerts">{{ s.alerts }}</div>
        <div class="kpi-sub" id="kpiAlertSub">Flagged for risk</div>
      </div>
      <div class="kpi-card blocked">
        <div class="kpi-label">Blocked</div>
        <div class="kpi-value" id="kpiBlocked">{{ s.blocked }}</div>
        <div class="kpi-sub" id="kpiBlockSub">High-confidence fraud</div>
      </div>
    </section>

    <section class="panel dist-wrap">
      <div class="dist-header">
        <span>Decision Distribution</span>
        <div class="dist-legend">
          <span><span class="legend-dot" style="background:var(--allow)"></span>APPROVE</span>
          <span><span class="legend-dot" style="background:var(--review)"></span>REVIEW</span>
          <span><span class="legend-dot" style="background:var(--block)"></span>BLOCK</span>
        </div>
      </div>
      <div class="dist-bar" id="distBar"></div>
    </section>

    <section class="panel">
      <div class="toolbar">
        <div class="filter-group" id="filterGroup">
          <button class="filter-btn active" data-filter="ALL" onclick="setFilter('ALL')">All</button>
          <button class="filter-btn" data-filter="BLOCK" onclick="setFilter('BLOCK')">Block</button>
          <button class="filter-btn" data-filter="REVIEW" onclick="setFilter('REVIEW')">Review</button>
          <button class="filter-btn" data-filter="APPROVE" onclick="setFilter('APPROVE')">Approve</button>
        </div>
        <input id="searchInput" class="search-input" type="search" placeholder="Filter by transaction ID or reason..." oninput="renderTable()">
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Transaction ID</th>
              <th>Decision</th>
              <th>Risk Score</th>
              <th>Trigger Reasons</th>
            </tr>
          </thead>
          <tbody id="rowsBody"></tbody>
        </table>
      </div>
    </section>

    <div class="footer-note" id="lastUpdated">Synced at page load</div>
  </main>

  <script>
    let allRows = {{ rows | tojson }};
    let activeFilter = "ALL";
    let autoRefresh = true;
    let timerId = null;

    function esc(text) {
      const d = document.createElement("div");
      d.textContent = text == null ? "" : String(text);
      return d.innerHTML;
    }

    function riskColor(score) {
      if (score >= 0.75) return "var(--block)";
      if (score >= 0.40) return "var(--review)";
      return "var(--allow)";
    }

    function canonicalDecision(row) {
      return row.decision === "ALLOW" ? "APPROVE" : row.decision;
    }

    function updateSummaryAndDist() {
      const total = allRows.length;
      const blocked = allRows.filter(r => r.decision === "BLOCK").length;
      const review = allRows.filter(r => r.decision === "REVIEW").length;
      const allow = allRows.filter(r => canonicalDecision(r) === "APPROVE").length;
      const alerts = allRows.filter(r => r.alert || r.decision === "BLOCK" || r.decision === "REVIEW").length;

      document.getElementById("kpiTotal").textContent = total;
      document.getElementById("kpiAllow").textContent = allow;
      document.getElementById("kpiAlerts").textContent = alerts;
      document.getElementById("kpiBlocked").textContent = blocked;

      const pct = n => total ? ((n / total) * 100).toFixed(1) + "%" : "0.0%";
      document.getElementById("kpiAllowSub").textContent = pct(allow) + " of recent traffic";
      document.getElementById("kpiAlertSub").textContent = pct(alerts) + " alert rate";
      document.getElementById("kpiBlockSub").textContent = pct(blocked) + " block rate";

      const bar = document.getElementById("distBar");
      if (!total) {
        bar.innerHTML = "";
      } else {
        bar.innerHTML =
          `<div class="dist-seg" style="width:${(allow/total)*100}%;background:var(--allow)"></div>` +
          `<div class="dist-seg" style="width:${(review/total)*100}%;background:var(--review)"></div>` +
          `<div class="dist-seg" style="width:${(blocked/total)*100}%;background:var(--block)"></div>`;
      }
    }

    function renderTable() {
      const q = document.getElementById("searchInput").value.trim().toLowerCase();
      const filtered = allRows.filter(r => {
        if (activeFilter !== "ALL" && canonicalDecision(r) !== activeFilter) return false;
        if (!q) return true;
        const tx = ((r.event && r.event.transaction_id) || "").toLowerCase();
        const reasons = (r.trigger_reasons || []).join(" ").toLowerCase();
        return tx.includes(q) || reasons.includes(q);
      });

      const tbody = document.getElementById("rowsBody");
      if (!filtered.length) {
        tbody.innerHTML = `<tr><td colspan="4"><div class="empty-state">No matching fraud decisions found.</div></td></tr>`;
        return;
      }

      tbody.innerHTML = filtered.map(r => {
        const txId = esc((r.event && r.event.transaction_id) || "unknown");
        const decision = esc(canonicalDecision(r) || "UNKNOWN");
        const score = Number(r.risk_score || 0);
        const pct = Math.max(0, Math.min(100, score * 100));
        const reasons = (r.trigger_reasons || []).length
          ? r.trigger_reasons.map(rs => `<span class="reason-tag">${esc(rs)}</span>`).join("")
          : `<span class="muted">—</span>`;
        return `<tr>
          <td class="mono">${txId}</td>
          <td><span class="badge badge-${decision}">${decision}</span></td>
          <td>
            <div class="risk-cell">
              <span class="risk-num">${score.toFixed(2)}</span>
              <div class="risk-track"><div class="risk-fill" style="width:${pct}%;background:${riskColor(score)}"></div></div>
            </div>
          </td>
          <td>${reasons}</td>
        </tr>`;
      }).join("");
    }

    function setFilter(f) {
      activeFilter = f;
      document.querySelectorAll(".filter-btn").forEach(b => {
        b.classList.toggle("active", b.dataset.filter === f);
      });
      renderTable();
    }

    async function refreshData() {
      try {
        const res = await fetch("/api/decisions");
        if (!res.ok) return;
        allRows = await res.json();
        updateSummaryAndDist();
        renderTable();
        document.getElementById("lastUpdated").textContent = "Last updated: " + new Date().toLocaleTimeString();
      } catch (_) {}
    }

    function toggleAuto() {
      autoRefresh = !autoRefresh;
      const btn = document.getElementById("autoBtn");
      btn.textContent = "Auto-refresh: " + (autoRefresh ? "ON" : "OFF");
      btn.classList.toggle("active", autoRefresh);
      if (autoRefresh) startTimer();
      else if (timerId) { clearInterval(timerId); timerId = null; }
    }

    function startTimer() {
      if (timerId) clearInterval(timerId);
      timerId = setInterval(refreshData, 5000);
    }

    updateSummaryAndDist();
    renderTable();
    startTimer();
  </script>
</body>
</html>"""


def _cassandra_records():
    host = os.getenv("CASSANDRA_HOST")
    if not host:
        return []
    try:
        from cassandra.cluster import Cluster

        session = Cluster([host], connect_timeout=2).connect("fraudstream")
        rows = session.execute(
            "SELECT event_time,transaction_id,decision,risk_score,trigger_reasons,card_id_hash "
            "FROM dashboard_recent_decision WHERE feed='recent' LIMIT 50"
        )
        return [
            {
                "event": {"transaction_id": r.transaction_id, "card_id_hash": r.card_id_hash},
                "decision": r.decision,
                "risk_score": r.risk_score,
                "trigger_reasons": list(r.trigger_reasons or []),
                "alert": r.decision in ("REVIEW", "BLOCK"),
            }
            for r in rows
        ]
    except Exception:
        # A read-only UI must remain available while a local Cassandra pod is
        # restarting; the health/readiness endpoint still exposes an empty view.
        return []


def create_app(records=None):
    app = Flask(__name__)

    def current():
        return list(records) if records is not None else _cassandra_records()

    def s(rows):
        return {
            "total": len(rows),
            "alerts": sum(x.get("alert", False) for x in rows),
            "blocked": sum(x.get("decision") == "BLOCK" for x in rows),
        }

    @app.get("/")
    def index():
        rows = current()
        return render_template_string(T, s=s(rows), rows=rows)

    @app.get("/api/summary")
    def summary():
        rows = current()
        return jsonify(s(rows))

    @app.get("/api/decisions")
    def decisions():
        return jsonify(current())

    @app.get("/healthz")
    def healthz():
        """Liveness/readiness probe deliberately independent of Cassandra reads."""
        return jsonify({"status": "ok"})

    @app.get("/metrics")
    def metrics():
        return Response(generate_latest(), mimetype=CONTENT_TYPE_LATEST)

    return app
