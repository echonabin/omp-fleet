# omp-fleet — Vision & Roadmap

> A universal AI swarm orchestration layer for [omp](https://github.com/oh-my-pi/omp).
> One queen, many colonies. Solo when you're alone, swarm when you're connected.

---

## Table of Contents

1. [Core Philosophy](#core-philosophy)
2. [Architecture Vision](#architecture-vision)
3. [Roadmap](#roadmap)
4. [v1.0 — Distribution-Ready Foundation](#v10--distribution-ready-foundation)
5. [v1.5 — Universal Worker Config](#v15--universal-worker-config)
6. [v2.0 — React Dashboard](#v20--react-dashboard)
7. [v2.5 — Intelligent Model Routing](#v25--intelligent-model-routing)
8. [v3.0 — Swarm Mesh & Peer-to-Peer](#v30--swarm-mesh--peer-to-peer)
9. [Design Principles](#design-principles)
10. [Distribution & Packaging](#distribution--packaging)

---

## Core Philosophy

```
Solo by default, swarm on demand.
```

- **Zero-config solo mode.** When no remote workers exist, `omp-fleet` is invisible —
  every `fleet_spawn` becomes a local omp subagent. No overhead, no dashboard
  required, no ports opened. You use omp normally; the fleet layer adds swarm
  capability when you connect devices.

- **The queen is a worker too.** Load balancing treats the queen as a regular
  compute node. When solo, the queen handles 100% of tasks. When workers join,
  the queen scales back to 25%, favoring remote devices for power efficiency
  and parallelism. The queen never idles while workers are overloaded — it
  absorbs overflow.

- **Progressive enhancement.** Every feature degrades gracefully when absent.
  No remote workers? Solo mode. No dashboard running? MCP tools still work.
  No vector DB? Brute-force fallback. The system never refuses to work because
  an optional component is missing.

---

## Architecture Vision

```
┌─────────────────────────────────────────────────────────────────┐
│                      REACT DASHBOARD (:9876)                      │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────────────┐   │
│  │ Devices  │ │ Sessions │ │  Brain   │ │  Model Router    │   │
│  │ +provis. │ │ live log │ │ memory   │ │  auto-select     │   │
│  └──────────┘ └──────────┘ └──────────┘ └──────────────────┘   │
├─────────────────────────────────────────────────────────────────┤
│                       QUEEN (orchestrator omp instance)          │
│  ┌─────────────┐  ┌─────────────┐  ┌────────────────────────┐   │
│  │ Config Hub  │  │ Model        │  │ Task Router            │   │
│  │ golden omp  │  │ Discovery    │  │ weighted load-balance  │   │
│  │ config tree │  │ per-device   │  │ role→model mapping     │   │
│  └─────────────┘  └─────────────┘  └────────────────────────┘   │
├─────────────────────────────────────────────────────────────────┤
│                    SWARM TRANSPORT LAYER                          │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────┐    │
│  │ SSH RPC  │  │ Docker    │  │ Tailscale │  │ Local        │    │
│  │ (current)│  │ Transport │  │ Mesh (v3) │  │ (solo mode)  │    │
│  └──────────┘  └──────────┘  └──────────┘  └──────────────┘    │
├─────────────────────────────────────────────────────────────────┤
│                         COLONIES                                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────┐    │
│  │ echo-c1  │  │ llm-studio│ │ rasp-pi  │  │ cloud-vm     │    │
│  │ Linux/x86│  │ macOS/M4 │  │ ARM      │  │ GPU instance │    │
│  │ omp+gh   │  │ omp only │  │ omp only │  │ omp+cuda     │    │
│  └──────────┘  └──────────┘  └──────────┘  └──────────────┘    │
└─────────────────────────────────────────────────────────────────┘
```

Every colony runs its own `omp --mode rpc` process. The queen discovers
colonies via the host registry, provisions them on first contact, syncs
the golden omp config, and routes tasks based on each colony's available
models, hardware, and current load.

---

## Roadmap

| Version | Theme | Key Deliverables |
|---|---|---|
| **v1.0** | Distribution-ready | PyPI package, pip install, XDG paths, plugin system |
| **v1.5** | Universal worker config | Golden config tree, model discovery, auto-sync |
| **v2.0** | React dashboard | SPA, WebSocket live updates, dark/light themes |
| **v2.5** | Intelligent model routing | Per-device model registry, cost-aware routing |
| **v3.0** | Swarm mesh | Peer-to-peer colonies, self-healing, Tailscale |

---

## v1.0 — Distribution-Ready Foundation

**Goal: Anyone can `pip install omp-fleet` and have a working swarm in 5 minutes.**

### 1.1 PyPI Package

```
pip install omp-fleet
omp-fleet init          # creates ~/.config/omp-fleet/fleet.yaml with defaults
omp-fleet serve         # starts MCP server + dashboard
omp-fleet device add pi@10.0.0.5
omp-fleet device provision pi
```

- Single `pyproject.toml` with entry points (`omp-fleet` CLI command)
- Versioned releases on PyPI with `twine`
- `pip install omp-fleet[vector]` for sqlite-vec acceleration
- `pip install omp-fleet[all]` for everything

### 1.2 XDG Compliance

| Path | Purpose |
|---|---|
| `~/.config/omp-fleet/fleet.yaml` | User configuration |
| `~/.local/share/omp-fleet/swarm.db` | Host registry + session history |
| `~/.local/share/omp-fleet/brain.db` | Empire brain (goals, memory, artifacts) |
| `~/.cache/omp-fleet/sessions/` | Local omp session directories |
| `~/.ssh/omp-fleet/swarm_key` | Swarm SSH identity |

No hardcoded home directories. No `/home/echonabin/` paths. Everything
derives from `$XDG_CONFIG_HOME`, `$XDG_DATA_HOME`, `$XDG_CACHE_HOME` with
sensible POSIX fallbacks (`~/.config`, `~/.local/share`, `~/.cache`).

### 1.3 Plugin System

```yaml
# fleet.yaml
plugins:
  - omp_fleet_transport_docker   # Docker container transport
  - omp_fleet_transport_tailscale # Tailscale mesh transport (v3)
  - omp_fleet_auth_oauth         # OAuth2-based colony auth
```

- Transport plugins: register new `RpcClient` subclasses
- Auth plugins: custom colony authentication (beyond SSH keys)
- Dashboard plugins: inject React components into dashboard panels
- Brain plugins: custom memory backends (LanceDB, ChromaDB, pgvector)

### 1.4 Configuration Schema

A fully documented JSON Schema for `fleet.yaml` with:

- All keys, types, defaults, and descriptions
- Validation at startup with clear error messages
- Environment variable overrides for every setting (`OMP_FLEET_*`)
- `fleet.yaml` includes from other files (`!include devices/production.yaml`)

### 1.5 Testing & CI

- Unit tests: every module ≥90% coverage
- Integration tests: local multi-session orchestration
- E2E tests: Docker-based swarm with 1 queen + 2 workers
- GitHub Actions: test on push, publish to PyPI on tag
- Pre-commit hooks: ruff, mypy, black

---

## v1.5 — Universal Worker Config

**Goal: Add a device; it inherits everything. No manual setup beyond SSH.**

### 2.1 Golden Config Tree

The queen maintains a canonical omp configuration tree at
`~/.config/omp-fleet/golden-config/`. This is the "source of truth"
for all worker devices:

```
golden-config/
├── omp/
│   ├── config.json          # omp settings (editor, shell, theme, …)
│   ├── mcp.json             # MCP server registrations (shared tools)
│   ├── models.json          # Model presets (architect, coder, reviewer, …)
│   ├── keys.json            # API keys (openrouter, anthropic, openai, …)
│   └── agents/              # Agent definitions (roles, system prompts)
│       ├── architect.md
│       ├── backend-dev.md
│       └── reviewer.md
├── gh/
│   └── hosts.yml            # GitHub CLI config (optional, device-specific)
└── shell/
    └── swarm-aliases.sh     # Common aliases for swarm workers
```

When a device is provisioned:

1. **omp config** is rsynced to `~/.config/omp/` on the remote
2. **API keys** propagate automatically (worker inherits queen's keys)
3. **MCP servers** registered in the golden config become available to all workers
4. **Agent definitions** are shared — every device has the same roles

### 2.2 Model Discovery

Workers report which models they can run:

```json
// GET /api/devices/echo-c1/models
{
  "available": [
    {"id": "deepseek/deepseek-v4-pro",    "context": 1048576, "cost": 2.50},
    {"id": "deepseek/deepseek-v4-flash",  "context": 1048576, "cost": 0.40},
    {"id": "anthropic/claude-sonnet-4",   "context":  200000, "cost": 3.00}
  ],
  "unavailable": ["openai/gpt-5"],  // key missing or quota exhausted
  "local": []                        // ollama/llama.cpp models (v3.0)
}
```

The queen aggregates this into a **fleet-wide model registry**:

- `fleet_spawn(model="auto")` picks the best available model across the fleet
- `fleet_spawn(model="cheapest")` picks the lowest-cost model with enough context
- `fleet_spawn(model="fastest")` picks the lowest-latency model

### 2.3 Role → Model Mapping

```yaml
# fleet.yaml — role routing table
roles:
  architect:
    min_context: 200000
    preferred: [deepseek-v4-pro, claude-sonnet-4]
    fallback: deepseek-v4-flash

  coder:
    min_context: 64000
    preferred: [deepseek-v4-flash, gpt-5-mini]
    fallback: deepseek-chat

  reviewer:
    min_context: 32000
    preferred: [deepseek-v4-flash]  # reviewer = fast + cheap
    fallback: any
```

When spawning, the queen:
1. Checks which preferred models are available on the target device
2. Falls back to less-preferred models if needed
3. Falls back to a different device if no suitable model exists
4. Reports the chosen model back to the user

### 2.4 Config Drift Detection

Workers periodically report their config hash. If a worker's omp config
diverges from the golden config (manual edits, different version), the
dashboard shows a "drift" warning with a one-click "Resync" button.

```
echo-c1: ✓ config in sync (hash: a3f2c1)
llm-studio: ⚠ config drift detected (last sync: 3 days ago) [Resync]
```

---

## v2.0 — React Dashboard

**Goal: A polished, real-time web UI for swarm operations.**

### 3.1 Technology Stack

| Layer | Choice | Rationale |
|---|---|---|
| Framework | React 19 + TypeScript | Industry standard, large ecosystem |
| Bundler | Vite | Fast dev server, tree-shaking, ES modules |
| Styling | Tailwind CSS v4 | Utility-first, dark mode built-in |
| State | Zustand | Lightweight, no boilerplate |
| Real-time | WebSocket (native) | Zero-dependency bidirectional push |
| Charts | Recharts | Declarative, composable, React-native |
| Build output | Single `dashboard.html` | Served by the Python HTTP server inline |

The React dashboard compiles to a single HTML file (inlined JS + CSS) so
it can be embedded in the Python package exactly like the current vanilla
HTML — no separate frontend server, no npm at runtime.

### 3.2 Dashboard Panels

```
┌─────────────────────────────────────────────────────────────────┐
│  🐝 omp-fleet                     12 devices · 3 active · 23% load  │
├────────────┬────────────┬────────────┬────────────┬──────────────┤
│  DEVICES   │  SESSIONS  │   BRAIN    │  MODELS    │   SETTINGS   │
├────────────┴────────────┴────────────┴────────────┴──────────────┤
│                                                                    │
│  ┌─ echo-c1 ──────────────────────────────────────────────────┐   │
│  │  🟢 ready   Linux/x86_64   2/3 sessions   45% load         │   │
│  │  ████████████░░░░░░░░░░░░░░  2 active sessions             │   │
│  │  Models: deepseek-v4-flash, deepseek-chat                  │   │
│  │  Apps: omp 19.4.5 · gh 2.46 · python 3.14                  │   │
│  │  [Provision] [Restart omp] [View Logs]                     │   │
│  └────────────────────────────────────────────────────────────┘   │
│                                                                    │
│  ┌─ Sessions ─────────────────────────────────────────────────┐   │
│  │  worker-5   echo-c1   backend-dev   🟢 running   0:03:45   │   │
│  │  worker-6   echo-c1   reviewer      🟡 idle      0:01:12   │   │
│  │  worker-7   local     architect     ⚪ done      0:12:30   │   │
│  └────────────────────────────────────────────────────────────┘   │
│                                                                    │
│  ┌─ Brain Activity ────────────────────────────────────────────┐   │
│  │  12:45  worker-5 reported artifact: api.py                  │   │
│  │  12:44  worker-6 requested context: database schema         │   │
│  │  12:40  GOAL CREATED: Build REST API for user service       │   │
│  └────────────────────────────────────────────────────────────┘   │
│                                                                    │
└────────────────────────────────────────────────────────────────────┘
```

### 3.3 Real-Time Updates (WebSocket)

Replace the current 5-second polling with WebSocket push:

```
Client connects to ws://localhost:9876/ws
  ← {"type":"device_update","name":"echo-c1","load_pct":45}
  ← {"type":"session_update","id":"worker-5","status":"idle"}
  ← {"type":"brain_activity","agent":"worker-6","action":"requested_context"}
  ← {"type":"alert","level":"warn","message":"llm-studio offline (3m ago)"}
```

The WebSocket server runs on the same port as the HTTP dashboard using
`asyncio` protocol upgrade. No new dependencies — Python's stdlib handles
WebSocket handshakes.

### 3.4 Theming

- **Dark mode** (default): the current color scheme
- **Light mode**: auto-generated from the same CSS variables
- **System preference**: follows `prefers-color-scheme`
- **Custom themes**: `fleet.yaml` → `dashboard.theme` with a JSON palette

### 3.5 Responsive Design

- Desktop (≥1024px): multi-column grid, all panels visible
- Tablet (768-1023px): 2-column, stacked panels
- Mobile (<768px): single column, collapsible sections, touch-friendly buttons
- The dashboard works on a phone for quick status checks

---

## v2.5 — Intelligent Model Routing

**Goal: The swarm picks the right model for every task automatically.**

### 4.1 Task Analysis

Before routing, the queen analyzes the task:

```
Task: "Design a database schema for a multi-tenant SaaS platform"
  → complexity: high
  → domain: backend, architecture
  → context_needed: 200K tokens (schema examples, existing code)
  → cost_sensitivity: low (architecture decisions = worth spending)

Route to: llm-studio (has claude-sonnet-4, enough context)
  → preferred model matched, routing complete
```

```
Task: "Review this 50-line function for bugs"
  → complexity: low
  → domain: general
  → context_needed: 8K tokens
  → cost_sensitivity: high (review = frequent, keep cheap)

Route to: echo-c1 (has deepseek-v4-flash, cheapest available)
  → cost-optimized routing: $0.001 estimated
```

### 4.2 Cost Tracking

Every session reports its cost back to the queen:

```json
{
  "session": "worker-5",
  "model": "deepseek/deepseek-v4-pro",
  "tokens": {"input": 45000, "output": 3200, "cache_read": 120000},
  "cost_usd": 0.34,
  "duration_seconds": 45.2
}
```

Dashboard shows:
- **Per-session cost**: $0.34
- **Per-device total**: echo-c1: $2.15 today
- **Fleet total**: $4.82 today, $28.40 this week, $112.00 this month
- **Cost alerts**: "echo-c1 spent $5.00 today — review active sessions"

### 4.3 Latency-Aware Routing

Workers report average response times per model:

```
echo-c1:    deepseek-v4-flash → 1.8s avg, 3.2s p95
llm-studio: deepseek-v4-flash → 0.9s avg, 1.5s p95  (closer to OpenRouter edge)
local:      deepseek-v4-flash → 1.1s avg, 2.1s p95
```

The router prefers lower-latency hosts for the same model. If latency
exceeds a threshold (network congestion, remote overload), it fails over
to a different host.

---

## v3.0 — Swarm Mesh & Peer-to-Peer

**Goal: Colonies communicate directly. No single point of failure.**

### 5.1 Mesh Topology

```
         ┌─────────┐
         │  QUEEN  │
         └────┬────┘
     ┌────────┼────────┐
     │        │        │
  ┌──┴──┐  ┌──┴──┐  ┌──┴──┐
  │  C1 │──│  C2 │──│  C3 │    ← colonies talk directly
  └──┬──┘  └──┬──┘  └──┬──┘
     │        │        │
     └────────┼────────┘
         ┌────┴────┐
         │  QUEEN  │         ← queen can fail, mesh survives
         └─────────┘
```

- Colonies discover each other via the queen, then establish direct SSH tunnels
- File sync happens peer-to-peer (rsync between colonies, not always via queen)
- If the queen goes down, colonies continue running existing sessions
- Queen reconnection: colonies buffer results and report when queen returns

### 5.2 Tailscale Transport

```yaml
hosts:
  cloud-gpu:
    transport: tailscale     # uses Tailscale MagicDNS + WireGuard
    tailscale_host: cloud-gpu
    # No SSH config needed — Tailscale handles auth + encryption
```

- Zero-config NAT traversal (no port forwarding, no static IPs)
- Automatic WireGuard encryption
- Works across: home LAN, coffee shop WiFi, cloud VPC, mobile hotspot
- Tailscale ACLs provide fine-grained access control

### 5.3 Self-Healing

- Health checks every 30s (configurable)
- Worker goes offline → queen redistributes queued tasks
- Worker comes back → re-syncs config, reports completed work, rejoins pool
- Queen failure → colonies detect via heartbeat timeout → pause new task acceptance → buffer results → reconnect when queen returns

### 5.4 Local Models (ollama / llama.cpp)

Devices with local GPUs run models without API calls:

```yaml
hosts:
  gpu-rig:
    transport: ssh
    ssh: gpu-rig@10.0.0.50
    local_models:
      - codellama:34b        # ollama model name
      - mixtral:8x7b
    max_sessions: 1          # local models use GPU memory — limit concurrency
```

- `fleet_spawn(model="local:codellama:34b")` routes to a device running it
- Local models have zero API cost — tracked as `$0.00` in the dashboard
- Fallback: if local model is overloaded, fail over to a cloud model

---

## Design Principles

### 1. Stdlib First, Then Minimal

Python stdlib covers 90% of fleet's needs. Dependencies are justified:
- `pyyaml` — config parsing (no stdlib YAML)
- `sqlite-vec` — fast vector search (optional, graceful fallback)

No: requests (use urllib), aiohttp (use asyncio), fastapi (use http.server),
websockets (use stdlib), rich (use logging).

### 2. Solo Mode Is Not an Afterthought

Every code path has a solo branch:

```python
if not self.hosts:           # no remote workers
    return self._spawn_local(...)  # instant local subagent

if not self.dashboard:       # dashboard disabled
    logger.info("Dashboard off — use MCP tools for status")

if not self.brain:           # brain DB missing
    logger.debug("Brain unavailable — shared memory disabled")
```

### 3. Progressive Complexity

- **1 device**: works out of the box, zero config
- **2-3 devices**: add to `fleet.yaml` or `.env`, provision via dashboard
- **5+ devices**: model routing, cost tracking, config drift detection matter
- **10+ devices**: mesh topology, self-healing, local models matter

The system scales its behavior to the fleet size. You don't read about
mesh routing when you have 2 devices. You don't configure Tailscale ACLs
when you're running solo.

### 4. Configuration Over Code

Every behavioral difference between deployments is in `fleet.yaml`:

```yaml
# My home lab (casual, cost-sensitive)
swarm:
  queen_weight: 0.25
  cost_budget_daily: 5.00
  default_model: cheapest

# Production CI (reliable, latency-sensitive)
swarm:
  queen_weight: 0.0          # queen only orchestrates, never computes
  cost_budget_daily: 100.00
  default_model: fastest
  health_check_interval: 10  # aggressive health checks
```

### 5. Observable by Default

- Every session logged to SQLite
- Every error has a traceable cause in the dashboard
- Every cost tracked per model, per device, per session
- MCP tools expose everything the dashboard shows
- `fleet_audit` gives a CLI summary of fleet health

---

## Distribution & Packaging

### Target Audiences

| User | Setup Time | Typical Fleet Size |
|---|---|---|
| Solo developer | 2 minutes | 1-2 devices |
| Small team | 10 minutes | 3-5 devices |
| Homelab enthusiast | 15 minutes | 5-10 devices |
| CI/CD pipeline | 30 minutes | 10-50 ephemeral workers |

### Installation Methods

| Method | Command | Best For |
|---|---|---|
| PyPI | `pip install omp-fleet` | Developers, CI |
| Docker | `docker pull ghcr.io/echonabin/omp-fleet` | Servers, isolation |
| AUR | `yay -S omp-fleet` | Arch Linux users |
| Homebrew | `brew install omp-fleet` | macOS users |
| Nix | `nix-shell -p omp-fleet` | Reproducible environments |

### Configuration Examples (Distribution-Ready)

```yaml
# Minimal — solo developer, just getting started
omp_binary: omp
```

```yaml
# Standard — home lab with 2 remote workers
sessions_dir: ~/.cache/omp-fleet/sessions
models:
  worker: { provider: openrouter, model: deepseek/deepseek-v4-flash, thinking: medium }
hosts:
  pi:   { transport: ssh, ssh: pi@10.0.0.5,  max_sessions: 1 }
  nuc:  { transport: ssh, ssh: nuc@10.0.0.6, max_sessions: 3 }
```

```yaml
# Production — CI fleet with Docker workers
swarm:
  queen_weight: 0.0
  cost_budget_daily: 500.00
  health_check_interval: 10
hosts:
  worker-{1..20}:         # templated hosts (v3.0)
    transport: docker
    image: ghcr.io/echonabin/omp-fleet-worker:latest
    max_sessions: 5
```

### Community

- GitHub Discussions for Q&A and feature requests
- Discord for real-time swarm operator chat
- Plugin registry at `omp-fleet.dev/plugins` for community transports, auth methods, and dashboard widgets
- Example fleet configs in `examples/` — homelab, CI, cloud GPU, solo developer

---

## Summary

```
┌──────────────────────────────────────────────────────────────┐
│                       THE VISION                              │
│                                                               │
│  1. pip install omp-fleet                                     │
│  2. omp-fleet device add pi@10.0.0.5                         │
│  3. Open dashboard → click Provision → device is ready        │
│  4. In omp: "Build me a REST API"                             │
│  5. Queen spawns architect on fastest model                   │
│  6. Architect's plan auto-routes to backend + frontend devs   │
│  7. Reviewer checks the code on a third device                │
│  8. Results stream to dashboard in real time                  │
│  9. Cost: $0.87 across 4 agents on 3 devices                  │
│                                                               │
│  All from a single prompt. Zero manual coordination.          │
│                                                               │
└──────────────────────────────────────────────────────────────┘
```

---

*This document is a living roadmap. Priorities shift based on real-world usage.
File issues and feature requests at [github.com/echonabin/omp-fleet](https://github.com/echonabin/omp-fleet).*