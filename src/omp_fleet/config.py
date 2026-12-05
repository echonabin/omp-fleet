"""Configuration loading for omp-fleet."""

from __future__ import annotations

import json
import os
import re
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass
class ModelConfig:
    provider: str
    model: str
    thinking: str = "medium"


@dataclass
class RoleConfig:
    model: str  # references a key in models dict
    description: str = ""
    system_prompt: str = ""


@dataclass
class IntercomConfig:
    enabled: bool = True
    max_message_length: int = 4096


@dataclass
class SessionDefaults:
    auto_compaction: bool = True
    subagent_subscription: str = "progress"


@dataclass
class HostConfig:
    """Remote host definition for swarm mode."""
    name: str = ""
    transport: str = "ssh"  # ssh | docker | local
    ssh_host: str = ""       # SSH hostname from ~/.ssh/config
    ssh_port: int = 22
    omp_binary: str = "omp"
    sessions_dir: str = "/tmp/omp-fleet-sessions"
    docker_image: str = ""   # for docker transport
    max_sessions: int = 3    # concurrent session limit
    labels: dict[str, str] = field(default_factory=dict)  # for routing
    brain_url: str = ""      # colony brain override; falls back to swarm brain_url


@dataclass
class SwarmConfig:
    """Queen/worker load balancing settings."""
    queen_weight: float = 0.25       # 25% of tasks go to queen when workers exist
    health_check_interval: int = 30  # seconds between health checks
    brain_url: str = "http://localhost:9876"  # colony brain (queen) HTTP API


@dataclass
class FleetConfig:
    omp_binary: str = "omp"
    sessions_dir: Path = field(default_factory=lambda: Path("/tmp/omp-fleet-sessions"))
    default_model: ModelConfig = field(default_factory=lambda: ModelConfig(provider="openrouter", model="deepseek/deepseek-v4-pro"))
    models: dict[str, ModelConfig] = field(default_factory=dict)
    roles: dict[str, RoleConfig] = field(default_factory=dict)
    session_defaults: SessionDefaults = field(default_factory=SessionDefaults)
    intercom: IntercomConfig = field(default_factory=IntercomConfig)
    hosts: dict[str, HostConfig] = field(default_factory=dict)
    swarm_db_path: Path = field(
        default_factory=lambda: Path(
            os.environ.get("OMP_FLEET_DB_PATH", "/tmp/omp-fleet/swarm.db")
        )
    )
    swarm: SwarmConfig = field(default_factory=SwarmConfig)

    @classmethod
    def load(cls, path: str | Path | None = None) -> FleetConfig:
        """Load configuration from a YAML file, with sensible defaults."""
        # Pull secrets / overrides (SSH creds, DB path, hosts) from .env first.
        _load_dotenv()

        if path is None:
            # Search paths
            candidates = [
                Path("fleet.yaml"),
                Path("omp-fleet.yaml"),
                Path.home() / ".config" / "omp-fleet" / "fleet.yaml",
            ]
            for p in candidates:
                if p.exists():
                    path = p
                    break
            else:
                path = candidates[0]  # will use defaults

        config = cls()

        if isinstance(path, Path) and path.exists():
            with open(path) as f:
                raw = yaml.safe_load(f) or {}
        elif isinstance(path, str) and Path(path).exists():
            with open(path) as f:
                raw = yaml.safe_load(f) or {}
        else:
            raw = {}

        # omp binary
        if "omp_binary" in raw:
            config.omp_binary = raw["omp_binary"]
        else:
            # Auto-detect
            found = shutil.which("omp")
            if found:
                config.omp_binary = found

        # Sessions dir
        if "sessions_dir" in raw:
            config.sessions_dir = Path(raw["sessions_dir"])

        # Default model
        if "default_model" in raw:
            config.default_model = _parse_model(raw["default_model"])

        # Models
        if "models" in raw:
            for name, m in raw["models"].items():
                config.models[name] = _parse_model(m)

        # Roles
        if "roles" in raw:
            for name, r in raw["roles"].items():
                config.roles[name] = RoleConfig(
                    model=r.get("model", "worker"),
                    description=r.get("description", ""),
                    system_prompt=r.get("system_prompt", ""),
                )

        # Session defaults
        if "session_defaults" in raw:
            sd = raw["session_defaults"]
            config.session_defaults = SessionDefaults(
                auto_compaction=sd.get("auto_compaction", True),
                subagent_subscription=sd.get("subagent_subscription", "progress"),
            )

        # Intercom
        if "intercom" in raw:
            ic = raw["intercom"]
            config.intercom = IntercomConfig(
                enabled=ic.get("enabled", True),
                max_message_length=ic.get("max_message_length", 4096),
            )

        # Swarm / load balancing
        if "swarm" in raw:
            sw = raw["swarm"] or {}
            config.swarm = SwarmConfig(
                queen_weight=sw.get("queen_weight", 0.25),
                health_check_interval=sw.get("health_check_interval", 30),
                brain_url=sw.get("brain_url", "http://localhost:9876"),
            )

        # Hosts (swarm mode)
        if "hosts" in raw:
            for name, h in raw["hosts"].items():
                config.hosts[name] = HostConfig(
                    name=name,
                    transport=h.get("transport", "ssh"),
                    ssh_host=h.get("ssh", h.get("ssh_host", name)),
                    ssh_port=h.get("ssh_port", 22),
                    omp_binary=h.get("omp_binary", config.omp_binary),
                    sessions_dir=h.get("sessions_dir", str(config.sessions_dir)),
                    docker_image=h.get("docker_image", ""),
                    max_sessions=h.get("max_sessions", 3),
                    labels=h.get("labels", {}),
                    brain_url=h.get("brain_url", ""),
                )

        # Host overrides from the environment / .env (OMP_FLEET_HOST_*)
        config.hosts.update(cls.load_env_hosts())

        return config

    def get_model(self, name: str) -> ModelConfig:
        """Resolve a model by name, falling back to default."""
        return self.models.get(name, self.default_model)

    def get_role(self, name: str) -> RoleConfig | None:
        """Get a role definition by name."""
        return self.roles.get(name)

    # ── Swarm host sources ─────────────────────────────────

    @staticmethod
    def load_env_hosts() -> dict[str, HostConfig]:
        """Build host definitions from ``OMP_FLEET_HOST_*`` env vars.

        Recognised per host (``<NAME>`` is lower-cased)::

            OMP_FLEET_HOST_<NAME>_SSH            # ssh host alias / address
            OMP_FLEET_HOST_<NAME>_PORT           # ssh port
            OMP_FLEET_HOST_<NAME>_TRANSPORT      # ssh | docker | local
            OMP_FLEET_HOST_<NAME>_OMP_BINARY     # remote omp binary
            OMP_FLEET_HOST_<NAME>_SESSIONS_DIR   # remote sessions dir
            OMP_FLEET_HOST_<NAME>_MAX_SESSIONS   # concurrency limit
            OMP_FLEET_HOST_<NAME>_LABELS         # "k=v,k2=v2" or JSON
            OMP_FLEET_HOST_<NAME>_BRAIN_URL      # colony brain HTTP API override

        Later fields (and later env vars) win. Missing fields keep the
        :class:`HostConfig` defaults.
        """
        hosts: dict[str, HostConfig] = {}
        for key, value in os.environ.items():
            match = _ENV_HOST_RE.match(key)
            if match is None:
                continue
            name = match.group("name").lower()
            field = match.group("field")
            host = hosts.setdefault(name, HostConfig(name=name))
            if field == "SSH":
                host.ssh_host = value
            elif field == "PORT":
                try:
                    host.ssh_port = int(value)
                except ValueError:
                    pass
            elif field == "TRANSPORT":
                host.transport = value
            elif field == "OMP_BINARY":
                host.omp_binary = value
            elif field == "SESSIONS_DIR":
                host.sessions_dir = value
            elif field == "MAX_SESSIONS":
                try:
                    host.max_sessions = int(value)
                except ValueError:
                    pass
            elif field == "LABELS":
                labels = _parse_labels(value)
                if labels:
                    host.labels.update(labels)
            elif field == "BRAIN_URL":
                host.brain_url = value
        return hosts

    def load_from_db(self, db: Any) -> None:
        """Merge hosts from a ``SwarmDB`` into ``self.hosts``.

        Database entries override file/env hosts with the same name.
        """
        for row in db.get_hosts():
            name = row["name"]
            self.hosts[name] = HostConfig(
                name=name,
                transport=row.get("transport", "ssh"),
                ssh_host=row.get("ssh_host", "") or name,
                ssh_port=row.get("ssh_port", 22),
                omp_binary=row.get("omp_binary", self.omp_binary),
                sessions_dir=row.get("sessions_dir", str(self.sessions_dir)),
                max_sessions=row.get("max_sessions", 3),
                labels=dict(row.get("labels") or {}),
                brain_url=row.get("brain_url", ""),
            )


_ENV_HOST_RE = re.compile(
    r"^OMP_FLEET_HOST_(?P<name>.+?)_"
    r"(?P<field>SSH_PORT|OMP_BINARY|SESSIONS_DIR|MAX_SESSIONS|TRANSPORT|LABELS|BRAIN_URL|SSH|PORT)$"
)


def _parse_labels(value: str) -> dict[str, str]:
    """Parse a labels value as JSON or ``k=v,k2=v2``."""
    value = value.strip()
    if not value:
        return {}
    if value.startswith("{"):
        try:
            data = json.loads(value)
        except (ValueError, TypeError):
            data = None
        if isinstance(data, dict):
            return {str(k): str(v) for k, v in data.items()}
    labels: dict[str, str] = {}
    for pair in value.split(","):
        if "=" in pair:
            k, _, v = pair.partition("=")
            labels[k.strip()] = v.strip()
    return labels


def _load_dotenv(path: str | Path = ".env") -> None:
    """Load ``KEY=VALUE`` pairs from a .env file into ``os.environ``.

    Existing environment variables are never overwritten. Lines that are
    blank or start with ``#`` are ignored; an optional ``export`` prefix and
    surrounding quotes are stripped.
    """
    dotenv = Path(path)
    if not dotenv.exists():
        return
    try:
        lines = dotenv.read_text().splitlines()
    except OSError:
        return
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):]
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        if key and key not in os.environ:
            os.environ[key] = value


def _parse_model(data: dict[str, Any]) -> ModelConfig:
    return ModelConfig(
        provider=data.get("provider", "openrouter"),
        model=data.get("model", ""),
        thinking=data.get("thinking", "medium"),
    )