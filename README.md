# 🐝 omp-fleet — AI Swarm Orchestration

[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/)
[![Tests](https://img.shields.io/badge/tests-20%2F20-brightgreen.svg)]()
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

Multi-device AI agent swarm for [omp](https://github.com/oh-my-pi/omp).  
One queen bee orchestrates colonies of AI agents across multiple machines — each with its own model, role, and workspace.

## Architecture

```
Queen (this machine, :9876)
├── Empire Brain (SQLite)
│   ├── Goals, Contexts, Artifacts, Activity log
│   └── Shared memory across all agents
├── Dashboard + Brain REST API
└── 17 MCP tools (spawn, pipeline, review, brain, intercom)

Colony: echo-c1 (Linux)       Colony: llm-studio (Mac)
├── omp --mode rpc            ├── omp --mode rpc
├── auto-registers with brain ├── auto-registers with brain
└── reports artifacts to queen└── reports artifacts to queen
```

## Quick Start

### 1. Install

```bash
git clone https://github.com/YOU/omp-fleet.git
cd omp-fleet
pip install pyyaml
```

### 2. Configure

Edit `fleet.yaml` — set your OpenRouter models and remote hosts:

```yaml
models:
  architect:
    provider: openrouter
    model: deepseek/deepseek-v4-pro
    thinking: high

hosts:
  my-worker:
    transport: ssh
    ssh: user@192.168.1.100
    max_sessions: 3
```

### 3. Register in omp

```bash
# From within omp:
/mcp add omp-fleet -- python3 -m omp_fleet --config /path/to/fleet.yaml
```

Or add to `~/.omp/agent/mcp.json`:

```json
{"mcpServers": {"omp-fleet": {"command": "python3", "args": ["-m", "omp_fleet", "--config", "/path/to/fleet.yaml"], "cwd": "/path/to/omp-fleet/src"}}}
```

### 4. Use

From your orchestrator omp session:

```
"Spawn a backend and frontend developer in parallel. Use fleet_spawn_parallel."
```

The orchestrator discovers 17 `mcp__fleet_*` tools and uses them.

## Docker

```bash
# Queen only
docker-compose up queen

# Full swarm (queen + local worker)
docker-compose --profile worker up

# Dashboard at http://localhost:9876
```

## Tools (17)

| Category | Tools |
|---|---|
| **Session** | `fleet_spawn`, `fleet_spawn_parallel`, `fleet_status`, `fleet_result`, `fleet_steer`, `fleet_kill`, `fleet_list` |
| **Pipeline** | `fleet_pipeline`, `fleet_review` |
| **Swarm** | `fleet_hosts`, `fleet_audit` |
| **Brain** | `fleet_brain_goal`, `fleet_brain_context`, `fleet_brain_summary` |
| **Comm** | `fleet_message` |
| **Sync** | `fleet_sync_push`, `fleet_sync_pull` |

## Queen/Worker Load Policy

| Workers available | Queen load | Worker load |
|---|---|---|
| ≥1 online | 25% of tasks | 75% of tasks |
| None online | 100% (solo mode) | — |
| All full | Takes overflow | At capacity |

## Brain API

Colonies query the queen's brain for context and report results:

```bash
# Get agent context
curl http://localhost:9876/brain/context/worker-1

# Report artifact
curl -X POST http://localhost:9876/brain/report \
  -d '{"agent_name":"worker-1","goal_id":"...","type":"code","path":"/tmp/api.py"}'

# Empire summary
curl http://localhost:9876/brain/summary
```

## Multi-Device Setup

1. Install omp on each worker device
2. Add host to `fleet.yaml` or `.env`:
   ```bash
   OMP_FLEET_HOST_WORKER1_SSH=user@192.168.1.100
   OMP_FLEET_HOST_WORKER1_MAX_SESSIONS=3
   ```
3. SSH key configured in `~/.ssh/config`
4. Queen auto-routes tasks via `SshRpcClient`

## Device Provisioning

New devices are automatically detected and provisioned. The queen runs a 7-step
checklist on first contact:

| Step | Description | Interactive |
|---|---|---|
| `ssh_connectivity` | Verify SSH connection | No |
| `ssh_key_auth` | Set up passwordless key-based auth | **Yes** (password once) |
| `install_omp` | Ensure omp binary is installed | No |
| `sync_omp_config` | Copy omp config to remote device | No |
| `install_gh` | Install GitHub CLI | No |
| `install_basics` | Install python3, rsync, git | No |
| `verify_all` | Health check — collect all versions | No |

### Dashboard device management

Open `http://localhost:9876` → **Devices** panel:

- **+ Add Device**: enter name, SSH host, port, max sessions
- **Provision**: runs the full 7-step checklist on a new device
- **Resync**: re-runs provisioning on an already-configured device
- Each device card shows status (`new` / `provisioning` / `ready` / `error`),
  installed app versions, SSH key auth status, and omp config sync status

### Passwordless cross-device SSH

The swarm generates an Ed25519 key at `~/.ssh/omp-fleet/swarm_key` and copies
it to each remote device via `ssh-copy-id`. The user enters the remote password
once — after that, all communication is key-based. This enables workers to
communicate directly without the queen if needed.

### Adding a device programmatically

```bash
# Register a new device
curl -X POST http://localhost:9876/api/devices/add \
  -H 'Content-Type: application/json' \
  -d '{"name":"raspberry-pi","ssh_host":"pi@192.168.1.200","max_sessions":2}'

# Trigger provisioning
curl -X POST http://localhost:9876/api/devices/raspberry-pi/sync

# Check status
curl http://localhost:9876/api/devices/raspberry-pi
```

## Development

```bash
# Run tests
python3 tests/test_integration.py
python3 tests/test_edge_cases.py

# Run MCP server manually
python3 -m omp_fleet --config fleet.yaml --debug

# Dashboard
open http://localhost:9876
```

## License

MIT