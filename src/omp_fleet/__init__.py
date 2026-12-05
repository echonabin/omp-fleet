"""omp-fleet — Multi-session agent orchestration for omp.

Spawns and manages a pool of omp sessions, each with different roles,
orchestrating them toward a single goal. Exposes fleet tools via MCP
so an orchestrator omp session can control the fleet.
"""

from .config import FleetConfig
from .fleet_manager import FleetManager
from .intercom import Intercom
from .mcp_server import McpServer, ToolDef
from .session import ManagedSession, SessionInfo

__version__ = "0.1.0"
__all__ = [
    "FleetConfig",
    "FleetManager",
    "Intercom",
    "McpServer",
    "ToolDef",
    "ManagedSession",
    "SessionInfo",
]