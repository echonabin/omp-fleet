"""Live swarm dashboard for omp-fleet.

Serves a small, dependency-free HTTP dashboard on localhost so an operator
can watch host load and session history while the MCP server runs. The page
polls ``/api/status`` every few seconds; the same JSON is handy for scripting.

Only the standard library is used: a ``ThreadingHTTPServer`` runs in a
background thread and is driven from the async ``start``/``stop`` methods.
"""

from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .empire_brain import EmpireBrain

logger = logging.getLogger(__name__)

# A host that has not been seen for longer than this is flagged in the UI.
STALE_AFTER_SECONDS = 300.0

_DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>omp-fleet swarm dashboard</title>
<style>
  :root {
    --bg: #0f1117;
    --panel: #171a23;
    --panel-2: #1f2330;
    --border: #2a2f3d;
    --text: #e6e8ee;
    --muted: #8b93a7;
    --accent: #6ea8fe;
    --ok: #4ade80;
    --warn: #fbbf24;
    --err: #f87171;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font: 14px/1.5 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  }
  header {
    display: flex; align-items: baseline; gap: 16px;
    padding: 16px 24px; border-bottom: 1px solid var(--border);
    background: var(--panel); position: sticky; top: 0; z-index: 2;
  }
  header h1 { font-size: 16px; margin: 0; letter-spacing: 0.5px; }
  header .meta { color: var(--muted); font-size: 12px; }
  main { padding: 24px; max-width: 1200px; margin: 0 auto; }
  h2 {
    font-size: 13px; text-transform: uppercase; letter-spacing: 1px;
    color: var(--muted); margin: 28px 0 12px;
  }
  h2:first-child { margin-top: 0; }
  .hosts, .devices { display: grid; grid-template-columns: repeat(auto-fill, minmax(300px, 1fr)); gap: 14px; }
  .card {
    background: var(--panel); border: 1px solid var(--border);
    border-radius: 10px; padding: 14px 16px;
  }
  .card .row { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
  .card .name { font-weight: 600; }
  .card .sub { color: var(--muted); font-size: 12px; margin-top: 2px; }
  .bar { height: 8px; border-radius: 4px; background: var(--panel-2); margin-top: 12px; overflow: hidden; }
  .bar > span { display: block; height: 100%; background: var(--accent); transition: width .3s ease; }
  .bar.high > span { background: var(--warn); }
  .bar.full > span { background: var(--err); }
  .badge {
    font-size: 11px; padding: 2px 8px; border-radius: 999px;
    border: 1px solid var(--border); color: var(--muted);
  }
  .badge.ok { color: var(--ok); border-color: #2c4a37; }
  .badge.warn { color: var(--warn); border-color: #4a3d1f; }
  .badge.err { color: var(--err); border-color: #4a2626; }
  .badge.pending { color: var(--accent); border-color: #1f3a5f; }
  .alert { color: var(--warn); font-size: 12px; margin-top: 8px; }
  .btn {
    display: inline-block; padding: 4px 10px; border-radius: 6px;
    border: 1px solid var(--border); background: var(--panel-2);
    color: var(--text); font-size: 11px; cursor: pointer;
    text-decoration: none; transition: background .15s;
  }
  .btn:hover { background: var(--border); }
  .btn.accent { border-color: var(--accent); color: var(--accent); }
  .btn.accent:hover { background: #1f3a5f; }
  .btn.ok { border-color: var(--ok); color: var(--ok); }
  .btn.ok:hover { background: #2c4a37; }
  .btn.warn { border-color: var(--warn); color: var(--warn); }
  .btn.warn:hover { background: #4a3d1f; }
  .app-list { font-size: 11px; color: var(--muted); margin-top: 8px; }
  .app-list span { color: var(--text); }
  .add-form { display: none; margin-top: 12px; padding: 12px; background: var(--panel-2); border-radius: 8px; }
  .add-form input, .add-form select {
    width: 100%; padding: 6px 8px; margin-bottom: 6px;
    background: var(--panel); border: 1px solid var(--border);
    border-radius: 6px; color: var(--text); font: inherit;
  }
  .add-form ::placeholder { color: var(--muted); }
  .add-form .btn { margin-top: 6px; }
  table { width: 100%; border-collapse: collapse; background: var(--panel); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; }
  th, td { text-align: left; padding: 9px 12px; border-bottom: 1px solid var(--border); font-size: 13px; white-space: nowrap; }
  th { color: var(--muted); font-weight: 500; background: var(--panel-2); }
  tr:last-child td { border-bottom: none; }
  td .status { font-weight: 600; }
  td .status.running, td .status.idle { color: var(--ok); }
  td .status.error, td .status.failed { color: var(--err); }
  td .status.done { color: var(--accent); }
  .empty { color: var(--muted); padding: 16px; }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; background: var(--ok); }
  .dot.stale { background: var(--warn); }
  .step-bar {
    height: 4px; border-radius: 2px; background: var(--panel-2);
    margin-top: 8px; overflow: hidden;
  }
  .step-bar > span { display: block; height: 100%; background: var(--accent); transition: width .3s ease; }
</style>
</head>
<body>
<header>
  <h1>omm-fleet swarm</h1>
  <span class="meta" id="meta">connecting\u2026</span>
</header>
<main>
  <h2>Devices</h2>
  <div style="margin-bottom:12px">
    <button class="btn accent" onclick="toggleAddForm()">+ Add Device</button>
  </div>
  <div class="add-form" id="addForm">
    <input type="text" id="devName" placeholder="Device name (e.g. raspberry-pi)">
    <input type="text" id="devSSH" placeholder="SSH destination (e.g. user@192.168.1.100)">
    <div style="display:flex;gap:8px">
      <input type="number" id="devPort" placeholder="SSH port" value="22" style="flex:1">
      <input type="number" id="devMax" placeholder="Max sessions" value="3" style="flex:1">
    </div>
    <input type="text" id="devOmp" placeholder="omp binary path (empty = auto-detect)">
    <button class="btn ok" onclick="addDevice()">Add &amp; Discover</button>
    <button class="btn" onclick="toggleAddForm()">Cancel</button>
  </div>
  <div class="devices" id="devices"><div class="empty">Loading\u2026</div></div>

  <h2>Hosts</h2>
  <div class="hosts" id="hosts"><div class="empty">Loading\u2026</div></div>

  <h2>Active sessions</h2>
  <div id="active"></div>

  <h2>Recent sessions</h2>
  <div id="history"></div>
</main>
<script>
const REFRESH_MS = 5000;

function esc(v) {
  return String(v == null ? "" : v).replace(/[&<>"']/g, c => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  }[c]));
}

function statusClass(s) {
  s = String(s || "").toLowerCase();
  if (s === "running" || s === "idle" || s === "done" || s === "error" || s === "failed") return s;
  return "";
}

function toggleAddForm() {
  var f = document.getElementById("addForm");
  f.style.display = f.style.display === "block" ? "none" : "block";
}

async function addDevice() {
  var name = document.getElementById("devName").value.trim();
  var ssh = document.getElementById("devSSH").value.trim();
  if (!name || !ssh) { alert("Device name and SSH destination are required."); return; }
  var port = parseInt(document.getElementById("devPort").value) || 22;
  var max = parseInt(document.getElementById("devMax").value) || 3;
  var omp = document.getElementById("devOmp").value.trim();

  try {
    var r = await fetch("/api/devices/add", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({
        name: name, ssh_host: ssh, ssh_port: port,
        max_sessions: max, omp_binary: omp || undefined,
        labels: {}
      })
    });
    var data = await r.json();
    if (r.ok) {
      toggleAddForm();
      // Clear form
      document.getElementById("devName").value = "";
      document.getElementById("devSSH").value = "";
      refresh(); // immediate refresh
      // Auto-trigger sync
      syncDevice(name);
    } else {
      alert("Error: " + (data.error || "unknown"));
    }
  } catch(e) { alert("Network error: " + e.message); }
}

async function syncDevice(name) {
  try {
    var r = await fetch("/api/devices/" + encodeURIComponent(name) + "/sync", { method: "POST" });
    var data = await r.json();
    console.log("Sync started:", data.message);
    refresh();
  } catch(e) { console.error("Sync error:", e); }
}

function provisionBadge(d) {
  switch(d.status) {
    case "ready": return '<span class="badge ok">ready</span>';
    case "provisioning": return '<span class="badge pending">' + esc(d.step || "provisioning") + '</span>';
    case "error": return '<span class="badge err">error</span>';
    default: return '<span class="badge warn">new</span>';
  }
}

function renderDevices(devices) {
  var el = document.getElementById("devices");
  if (!devices || !devices.length) { 
    el.innerHTML = '<div class="empty">No devices configured. Click &quot;+ Add Device&quot; to add one.</div>'; 
    return; 
  }
  el.innerHTML = devices.map(function(d) {
    var pct = d.total_steps ? Math.round(d.step_index / d.total_steps * 100) : 0;
    var stepBar = d.status === "ready" ? "" :
      '<div class="step-bar"><span style="width:' + pct + '%"></span></div>';
    var apps = Object.entries(d.installed_apps || {}).map(function(e) {
      return '<span>' + esc(e[0]) + ':' + esc(e[1].substring(0,24)) + '</span>';
    }).join(" ");
    var auth = d.ssh_key_auth ? '<span style="color:var(--ok)">\u2713 ssh key</span>' : '<span style="color:var(--err)">\u2717 ssh key</span>';
    var omp_cfg = d.omp_config_synced ? '<span style="color:var(--ok)">\u2713 cfg</span>' : '<span style="color:var(--err)">\u2717 cfg</span>';
    var btns = d.status === "ready"
      ? '<button class="btn ok" onclick="syncDevice(\'' + esc(d.name) + '\')">Resync</button>'
      : '<button class="btn accent" onclick="syncDevice(\'' + esc(d.name) + '\')">Provision</button>';
    var errors = (d.errors && d.errors.length) ? 
      '<div class="alert">' + d.errors.map(function(e) { return esc(typeof e === "string" ? e : e.message || "").substring(0,80); }).join("<br>") + '</div>' : '';
    return '<div class="card">'
      + '<div class="row"><span class="name">' + esc(d.name) + '</span>' + provisionBadge(d) + '</div>'
      + '<div class="sub">' + esc(d.transport) + ' \u00b7 ' + esc(d.ssh_host) + '</div>'
      + stepBar
      + '<div class="app-list">' + auth + ' ' + omp_cfg + '</div>'
      + '<div class="app-list">Apps: ' + (apps || '<span style="color:var(--muted)">unknown</span>') + '</div>'
      + errors
      + '<div style="margin-top:8px">' + btns + '</div>'
      + '</div>';
  }).join("");
}

function renderHosts(hosts) {
  var el = document.getElementById("hosts");
  if (!hosts.length) { el.innerHTML = '<div class="empty">No hosts configured.</div>'; return; }
  el.innerHTML = hosts.map(function(h) {
    var pct = Math.max(0, Math.min(100, Number(h.load_pct) || 0));
    var cls = pct >= 100 ? "full" : pct >= 75 ? "high" : "";
    var stale = h.alert ? '<span class="badge warn">stale</span>'
                          : '<span class="badge ok">online</span>';
    var alertHtml = h.alert ? '<div class="alert">\u26a0 last seen ' + esc(h.last_seen_human || "unknown") + '</div>' : '';
    return '<div class="card">'
      + '<div class="row"><span class="name">' + esc(h.name) + '</span>' + stale + '</div>'
      + '<div class="sub">' + esc(h.transport) + ' \u00b7 ' + (h.sessions || 0) + '/' + (h.max_sessions || 0) + ' sessions</div>'
      + '<div class="bar ' + cls + '"><span style="width:' + pct + '%"></span></div>'
      + alertHtml
      + '</div>';
  }).join("");
}

function renderSessions(targetId, sessions, emptyText) {
  var el = document.getElementById(targetId);
  if (!sessions.length) { el.innerHTML = '<div class="empty">' + esc(emptyText) + '</div>'; return; }
  var rows = sessions.map(function(s) { return '<tr>'
    + '<td>' + esc(s.name || s.id) + '</td>'
    + '<td>' + esc(s.host_name) + '</td>'
    + '<td>' + esc(s.role) + '</td>'
    + '<td><span class="status ' + statusClass(s.status) + '">' + esc(s.status) + '</span></td>'
    + '<td>' + esc(s.started_at || "") + '</td>'
    + '<td>' + esc(s.ended_at || "") + '</td>'
    + '</tr>'; }).join("");
  el.innerHTML = '<table><thead><tr>'
    + '<th>Name</th><th>Host</th><th>Role</th><th>Status</th><th>Started</th><th>Ended</th>'
    + '</tr></thead><tbody>' + rows + '</tbody></table>';
}

async function refresh() {
  try {
    var [statusRes, devRes] = await Promise.all([
      fetch("/api/status", { cache: "no-store" }),
      fetch("/api/devices", { cache: "no-store" }).catch(function() { return null; })
    ]);
    var data = await statusRes.json();
    renderHosts(data.hosts || []);
    renderSessions("active", data.active_sessions || [], "No active sessions.");
    renderSessions("history", data.sessions || [], "No session history.");
    document.getElementById("meta").textContent =
      "updated " + new Date(data.timestamp).toLocaleTimeString();

    if (devRes && devRes.ok) {
      var devData = await devRes.json();
      renderDevices(devData.devices || []);
    }
  } catch (err) {
    document.getElementById("meta").textContent = "disconnected \u2014 retrying\u2026";
  }
}

refresh();
setInterval(refresh, REFRESH_MS);
</script>
</body>
</html>
"""


def _parse_ts(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        text = str(value).replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _human_age(dt: datetime | None) -> str:
    if dt is None:
        return "never"
    seconds = max(0.0, (datetime.now(timezone.utc) - dt).total_seconds())
    if seconds < 60:
        return f"{int(seconds)}s ago"
    if seconds < 3600:
        return f"{int(seconds // 60)}m ago"
    if seconds < 86400:
        return f"{int(seconds // 3600)}h ago"
    return f"{int(seconds // 86400)}d ago"


class DashboardServer:
    """Localhost HTTP dashboard for a running :class:`FleetManager`."""

    def __init__(self, fleet_manager: Any):
        self.fleet = fleet_manager
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._port: int | None = None
        self.brain: EmpireBrain | None = None
        brain_path = getattr(getattr(fleet_manager, "config", None), "swarm_db_path", None)
        if brain_path:
            try:
                self.brain = EmpireBrain(brain_path)
            except Exception:  # noqa: BLE001 — dashboard must never crash the server
                logger.warning(
                    "Dashboard could not initialise empire brain at %s",
                    brain_path,
                    exc_info=True,
                )

    # ── lifecycle ──────────────────────────────────────────

    async def start(self, port: int = 9876) -> None:
        """Start serving the dashboard on ``127.0.0.1:port``."""
        if self._httpd is not None:
            return
        dashboard = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 (stdlib naming)
                dashboard._handle_get(self)

            def do_POST(self) -> None:  # noqa: N802 (stdlib naming)
                dashboard._handle_post(self)

            def do_PUT(self) -> None:  # noqa: N802 (stdlib naming)
                dashboard._handle_put(self)

            def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
                logger.debug("dashboard %s - %s", self.address_string(), fmt % args)

        try:
            self._httpd = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        except OSError as exc:
            logger.warning("Dashboard could not bind port %s: %s", port, exc)
            self._httpd = None
            return
        self._port = port
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="omp-fleet-dashboard",
            daemon=True,
        )
        self._thread.start()
        logger.info("Dashboard listening on http://127.0.0.1:%s", port)

    async def stop(self) -> None:
        """Stop the HTTP server and join its thread."""
        httpd, thread = self._httpd, self._thread
        self._httpd = None
        self._thread = None
        self._port = None
        if httpd is not None:
            httpd.shutdown()
            httpd.server_close()
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)

    @property
    def port(self) -> int | None:
        return self._port

    # ── HTTP routing ───────────────────────────────────────

    def _handle_get(self, handler: BaseHTTPRequestHandler) -> None:
        parsed = urlparse(handler.path)
        path = parsed.path
        if path in ("/", "/index.html"):
            self._send(handler, 200, "text/html; charset=utf-8", _DASHBOARD_HTML.encode("utf-8"))
        elif path == "/api/status":
            query = parse_qs(parsed.query)
            limit = _int_arg(query, "limit", 50)
            body = json.dumps(self.status(limit=limit), default=str).encode("utf-8")
            self._send(handler, 200, "application/json", body)
        elif path == "/api/devices":
            self._handle_get_devices(handler)
        elif path.startswith("/api/devices/"):
            name_rest = unquote(path[len("/api/devices/"):])
            if "/" in name_rest:
                self._send(handler, 404, "text/plain; charset=utf-8", b"not found")
                return
            self._handle_get_device(handler, name_rest)
        elif path.startswith("/brain/context/"):
            self._handle_get_context(handler, unquote(path[len("/brain/context/"):]))
        elif path == "/brain/goal":
            brain = self._brain_or_error(handler)
            if brain is not None:
                self._send_json(handler, 200, brain.get_active_goals())
        elif path == "/brain/summary":
            brain = self._brain_or_error(handler)
            if brain is not None:
                self._send_json(handler, 200, brain.get_empire_summary())
        elif path == "/brain/search":
            self._handle_brain_search(handler, parse_qs(parsed.query))
        elif path == "/healthz":
            self._send(handler, 200, "text/plain; charset=utf-8", b"ok")
        else:
            self._send(handler, 404, "text/plain; charset=utf-8", b"not found")

    def _handle_get_context(self, handler: BaseHTTPRequestHandler, agent_name: str) -> None:
        if not agent_name:
            self._send_json(handler, 400, {"error": "agent_name required"})
            return
        brain = self._brain_or_error(handler)
        if brain is None:
            return
        try:
            context = brain.get_context(agent_name)
        except Exception:  # noqa: BLE001
            logger.debug("Brain get_context failed for %s", agent_name, exc_info=True)
            self._send_json(handler, 500, {"error": "context lookup failed"})
            return
        if not context:
            self._send_json(handler, 404, {"error": f"unknown agent: {agent_name}"})
            return
        self._send_json(handler, 200, context)

    def _handle_brain_search(
        self,
        handler: BaseHTTPRequestHandler,
        query: dict[str, list[str]],
    ) -> None:
        agent_name = (query.get("agent") or [""])[0]
        text = (query.get("query") or [""])[0]
        if not agent_name or not text:
            self._send_json(handler, 400, {"error": "agent and query are required"})
            return
        brain = self._brain_or_error(handler)
        if brain is None:
            return
        limit = _int_arg(query, "limit", 10)
        try:
            memories = brain.recall(agent_name, text, limit=limit)
        except Exception:  # noqa: BLE001
            logger.debug("Brain recall failed for %s", agent_name, exc_info=True)
            self._send_json(handler, 500, {"error": "search failed"})
            return
        self._send_json(handler, 200, {"memories": memories, "count": len(memories)})

    def _handle_post(self, handler: BaseHTTPRequestHandler) -> None:
        parsed = urlparse(handler.path)
        path = parsed.path
        if path == "/brain/register":
            self._handle_brain_register(handler)
        elif path == "/brain/report":
            self._handle_brain_report(handler)
        elif path == "/api/devices/add":
            self._handle_device_add(handler)
        elif path.startswith("/api/devices/") and path.endswith("/sync"):
            name = unquote(path[len("/api/devices/"):-len("/sync")])
            self._handle_device_sync(handler, name)
        else:
            self._send(handler, 404, "text/plain; charset=utf-8", b"not found")

    def _handle_put(self, handler: BaseHTTPRequestHandler) -> None:
        parsed = urlparse(handler.path)
        path = parsed.path
        if path.startswith("/brain/context/"):
            agent_name = unquote(path[len("/brain/context/"):])
            if not agent_name:
                self._send_json(handler, 400, {"error": "agent_name required"})
                return
            payload = self._read_json(handler)
            if payload is None:
                self._send_json(handler, 400, {"error": "invalid JSON body"})
                return
            key = payload.get("key")
            if not isinstance(key, str) or not key:
                self._send_json(handler, 400, {"error": "key required"})
                return
            brain = self._brain_or_error(handler)
            if brain is None:
                return
            try:
                brain.set_context(agent_name, key, payload.get("value"))
            except Exception:  # noqa: BLE001
                logger.debug("Brain set_context failed for %s", agent_name, exc_info=True)
                self._send_json(handler, 500, {"error": "context write failed"})
                return
            self._send_json(handler, 200, {"status": "ok"})
        else:
            self._send(handler, 404, "text/plain; charset=utf-8", b"not found")

    def _handle_brain_register(self, handler: BaseHTTPRequestHandler) -> None:
        payload = self._read_json(handler)
        if payload is None:
            self._send_json(handler, 400, {"error": "invalid JSON body"})
            return
        agent_name = payload.get("agent_name")
        if not isinstance(agent_name, str) or not agent_name:
            self._send_json(handler, 400, {"error": "agent_name required"})
            return
        colony = payload.get("colony") or ""
        brain = self._brain_or_error(handler)
        if brain is None:
            return
        try:
            brain.log_activity(agent_name, colony, "registered", "")
        except Exception:  # noqa: BLE001
            logger.debug("Brain register failed for %s", agent_name, exc_info=True)
            self._send_json(handler, 500, {"error": "registration failed"})
            return
        self._send_json(handler, 200, {"status": "ok"})

    def _handle_brain_report(self, handler: BaseHTTPRequestHandler) -> None:
        payload = self._read_json(handler)
        if payload is None:
            self._send_json(handler, 400, {"error": "invalid JSON body"})
            return
        agent_name = payload.get("agent_name")
        if not isinstance(agent_name, str) or not agent_name:
            self._send_json(handler, 400, {"error": "agent_name required"})
            return
        artifact_type = payload.get("type")
        artifact_path = payload.get("path")
        if not isinstance(artifact_type, str) or not artifact_type:
            self._send_json(handler, 400, {"error": "type required"})
            return
        if not isinstance(artifact_path, str) or not artifact_path:
            self._send_json(handler, 400, {"error": "path required"})
            return
        goal_id = payload.get("goal_id")
        if goal_id is not None and not isinstance(goal_id, str):
            self._send_json(handler, 400, {"error": "goal_id must be a string"})
            return
        summary = payload.get("summary") or ""
        brain = self._brain_or_error(handler)
        if brain is None:
            return
        try:
            artifact_id = brain.register_artifact(
                goal_id, agent_name, artifact_type, artifact_path, summary
            )
            brain.log_activity(agent_name, "", "reported", summary or artifact_path)
        except Exception:  # noqa: BLE001
            logger.debug("Brain report failed for %s", agent_name, exc_info=True)
            self._send_json(handler, 500, {"error": "report failed"})
            return
        self._send_json(handler, 200, {"status": "ok", "artifact_id": artifact_id})

    # ── Device management handlers ─────────────────────────

    def _handle_get_devices(self, handler: BaseHTTPRequestHandler) -> None:
        """List all devices with provisioning state."""
        db = self._db()
        if db is None:
            self._send_json(handler, 500, {"error": "database unavailable"})
            return
        try:
            devices = db.list_provisions()
            # Merge with host info
            hosts = {h["name"]: h for h in db.get_hosts()}
            result = []
            for d in devices:
                h = hosts.get(d["host_name"], {})
                result.append({
                    "name": d["host_name"],
                    "status": d["status"],
                    "step": d["step"],
                    "step_index": d["step_index"],
                    "total_steps": d["total_steps"],
                    "installed_apps": d["installed_apps"],
                    "ssh_key_auth": d["ssh_key_auth"] == 1,
                    "omp_config_synced": d["omp_config_synced"],
                    "errors": d["provision_errors"],
                    "first_seen_at": d["first_seen_at"],
                    "created_at": d["created_at"],
                    "transport": h.get("transport", "unknown"),
                    "ssh_host": h.get("ssh_host", ""),
                    "max_sessions": h.get("max_sessions", 0),
                })
            self._send_json(handler, 200, {"devices": result})
        finally:
            db.close()

    def _handle_get_device(self, handler: BaseHTTPRequestHandler, name: str) -> None:
        """Get single device provisioning state."""
        db = self._db()
        if db is None:
            self._send_json(handler, 500, {"error": "database unavailable"})
            return
        try:
            d = db.get_provision(name)
            if d is None:
                self._send_json(handler, 404, {"error": f"device not found: {name}"})
                return
            host = db.get_host(name) or {}
            self._send_json(handler, 200, {
                "name": d["host_name"],
                "status": d["status"],
                "step": d["step"],
                "step_index": d["step_index"],
                "total_steps": d["total_steps"],
                "installed_apps": d["installed_apps"],
                "ssh_key_auth": d["ssh_key_auth"] == 1,
                "omp_config_synced": d["omp_config_synced"],
                "errors": d["provision_errors"],
                "first_seen_at": d["first_seen_at"],
                "created_at": d["created_at"],
                "transport": host.get("transport", "unknown"),
                "ssh_host": host.get("ssh_host", ""),
                "max_sessions": host.get("max_sessions", 0),
            })
        finally:
            db.close()

    def _handle_device_add(self, handler: BaseHTTPRequestHandler) -> None:
        """Add a new device to the fleet."""
        payload = self._read_json(handler)
        if payload is None:
            self._send_json(handler, 400, {"error": "invalid JSON body"})
            return

        name = payload.get("name", "").strip()
        if not name:
            self._send_json(handler, 400, {"error": "name required"})
            return

        ssh_host = payload.get("ssh_host", payload.get("ssh", "")).strip()
        if not ssh_host:
            self._send_json(handler, 400, {"error": "ssh_host or ssh required"})
            return

        ssh_port = int(payload.get("ssh_port", 22))
        max_sessions = int(payload.get("max_sessions", 3))
        labels = payload.get("labels", {})
        omp_binary = payload.get("omp_binary", "omp")
        sessions_dir = payload.get("sessions_dir", "/tmp/omp-fleet-sessions")

        db = self._db()
        if db is None:
            self._send_json(handler, 500, {"error": "database unavailable"})
            return
        try:
            db.add_host(
                name=name,
                transport="ssh",
                ssh_host=ssh_host,
                ssh_port=ssh_port,
                max_sessions=max_sessions,
                labels=labels,
                omp_binary=omp_binary,
                sessions_dir=sessions_dir,
            )
            db.init_provision(name)
            # Also update in-memory fleet config
            self.fleet.config.hosts[name] = type(list(self.fleet.config.hosts.values())[0])(
                name=name,
                transport="ssh",
                ssh_host=ssh_host,
                ssh_port=ssh_port,
                max_sessions=max_sessions,
                labels=labels,
                omp_binary=omp_binary,
                sessions_dir=sessions_dir,
            ) if self.fleet.config.hosts else None

            self._send_json(handler, 201, {
                "status": "added",
                "name": name,
                "message": f"Device '{name}' added. Run sync to provision.",
            })
        finally:
            db.close()

    def _handle_device_sync(self, handler: BaseHTTPRequestHandler, name: str) -> None:
        """Trigger provisioning/sync for a device."""
        # Check host exists
        host = self.fleet.config.hosts.get(name)
        if host is None:
            self._send_json(handler, 404, {"error": f"host not found: {name}"})
            return

        self._send_json(handler, 202, {
            "status": "provisioning",
            "name": name,
            "message": f"Provisioning started for '{name}'. Monitor /api/devices/{name} for progress.",
        })

        # Fire-and-forget: run provisioning in background
        import asyncio
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()

        async def _do_provision():
            from .provisioner import provision_host
            from .swarm_db import SwarmDB

            db_path = getattr(self.fleet.config, "swarm_db_path", None)
            if db_path:
                db = SwarmDB(db_path)
                db.init()
                try:
                    result = await provision_host(
                        host, db,
                        on_step=lambda key, st, detail: logger.info(
                            "provision %s: %s → %s (%s)", name, key, st, detail
                        ),
                    )
                    logger.info("Provision result for %s: %s", name, result.status)
                finally:
                    db.close()

        # Launch in a background thread since dashboard runs sync
        import threading
        threading.Thread(
            target=lambda: asyncio.run(_do_provision()),
            name=f"provision-{name}",
            daemon=True,
        ).start()

    def _brain_or_error(self, handler: BaseHTTPRequestHandler) -> EmpireBrain | None:
        if self.brain is None:
            self._send_json(handler, 503, {"error": "empire brain unavailable"})
            return None
        return self.brain

    def _read_json(self, handler: BaseHTTPRequestHandler) -> dict[str, Any] | None:
        """Parse the request body as a JSON object, or ``None`` when invalid."""
        try:
            length = int(handler.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            return None
        if length <= 0:
            return {}
        try:
            data = json.loads(handler.rfile.read(length).decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None
        return data if isinstance(data, dict) else None

    def _send_json(self, handler: BaseHTTPRequestHandler, code: int, payload: Any) -> None:
        body = json.dumps(payload, default=str).encode("utf-8")
        self._send(handler, code, "application/json", body)

    @staticmethod
    def _send(handler: BaseHTTPRequestHandler, code: int, content_type: str, body: bytes) -> None:
        handler.send_response(code)
        handler.send_header("Content-Type", content_type)
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("Cache-Control", "no-store")
        handler.end_headers()
        handler.wfile.write(body)

    # ── data ───────────────────────────────────────────────

    def _db(self) -> Any | None:
        """Open the swarm registry, if one is configured and reachable."""
        path = getattr(getattr(self.fleet, "config", None), "swarm_db_path", None)
        if not path:
            return None
        try:
            from .swarm_db import SwarmDB

            db = SwarmDB(path)
            db.init()
            return db
        except Exception:  # noqa: BLE001 — dashboard must never crash the server
            logger.debug("Dashboard could not open swarm DB %s", path, exc_info=True)
            return None

    def status(self, limit: int = 50) -> dict[str, Any]:
        """Build the JSON payload served at ``/api/status``."""
        hosts = self._hosts_payload()
        sessions: list[dict[str, Any]] = []
        active: list[dict[str, Any]] = []

        db = self._db()
        if db is not None:
            try:
                sessions = db.get_sessions()
            except Exception:  # noqa: BLE001
                logger.debug("Dashboard session query failed", exc_info=True)
            finally:
                db.close()

        active = [s for s in sessions if s.get("status") in ("running", "idle")]
        recent = sessions[: max(0, limit)]

        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "hosts": hosts,
            "sessions": recent,
            "active_sessions": active,
            "alerts": [h for h in hosts if h.get("alert")],
        }

    def _hosts_payload(self) -> list[dict[str, Any]]:
        try:
            hosts = list(self.fleet.get_host_status())
        except Exception:  # noqa: BLE001
            logger.debug("Dashboard host status failed", exc_info=True)
            hosts = []

        seen: dict[str, datetime | None] = {}
        db = self._db()
        if db is not None:
            try:
                for row in db.get_hosts():
                    seen[row["name"]] = _parse_ts(row.get("last_seen"))
            except Exception:  # noqa: BLE001
                logger.debug("Dashboard host query failed", exc_info=True)
            finally:
                db.close()

        now = datetime.now(timezone.utc)
        for host in hosts:
            last_seen = seen.get(host["name"])
            age = (now - last_seen).total_seconds() if last_seen else None
            # Only remote/ssh hosts can go missing; the local queen is always up.
            remote = host.get("transport") not in (None, "local")
            host["last_seen"] = last_seen.isoformat() if last_seen else None
            host["last_seen_human"] = _human_age(last_seen)
            host["alert"] = bool(
                remote
                and (last_seen is None or (age is not None and age > STALE_AFTER_SECONDS))
            )
        return hosts


def _int_arg(query: dict[str, list[str]], key: str, default: int) -> int:
    try:
        return int(query[key][0])
    except (KeyError, IndexError, ValueError):
        return default
