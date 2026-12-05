"""omp-fleet entry point — MCP server for multi-session agent orchestration.

Usage:
    python -m omp_fleet [--config fleet.yaml]

The server reads JSON-RPC from stdin and writes to stdout, following the
MCP 2026-07-28 protocol. Configure as an MCP server in omp to use fleet tools.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from pathlib import Path

from .config import FleetConfig
from .dashboard import DashboardServer
from .fleet_manager import FleetManager
from .mcp_server import McpServer
from .tools import register_all_tools


def main() -> None:
    parser = argparse.ArgumentParser(description="omp-fleet MCP server")
    parser.add_argument("--config", "-c", help="Path to fleet.yaml")
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")
    args = parser.parse_args()

    # Logging
    level = logging.DEBUG if args.debug else logging.WARNING
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
        stream=sys.stderr,
    )

    # Load config
    config_path = args.config
    config = FleetConfig.load(config_path)

    logging.info("omp-fleet v0.1.0 starting")
    logging.info("  omp binary: %s", config.omp_binary)
    logging.info("  sessions dir: %s", config.sessions_dir)
    logging.info("  roles: %s", list(config.roles.keys()))
    logging.info("  models: %s", list(config.models.keys()))

    # Create fleet manager
    fleet = FleetManager(config)

    # Create MCP server
    server = McpServer(name="omp-fleet", version="0.1.0")

    # Register all 12 tools
    register_all_tools(server, fleet)

    # Optional live dashboard (set OMP_FLEET_DASHBOARD_PORT=0 to disable).
    dashboard_port = int(os.environ.get("OMP_FLEET_DASHBOARD_PORT", "9876"))
    dashboard = DashboardServer(fleet) if dashboard_port > 0 else None

    # Run MCP server
    async def run_server():
        fleet.start_health_monitor()
        if dashboard is not None:
            await dashboard.start(dashboard_port)

        # Detect whether stdin is a pipe (MCP stdio mode from omp)
        # or not (standalone dashboard with /dev/null or tty).
        try:
            import stat
            stdin_mode = os.fstat(sys.stdin.fileno()).st_mode
            is_pipe = stat.S_ISFIFO(stdin_mode)
        except (OSError, AttributeError):
            is_pipe = False

        if is_pipe:
            logging.info("stdin is a pipe — running MCP server")
            try:
                await server.run()
            except Exception:
                logging.exception("MCP server crashed")
        else:
            logging.info("stdin is not a pipe — dashboard-only mode")

        # Dashboard-only fallback: keep event loop alive for HTTP + health checks.
        # When running as MCP under omp, server.run() blocks forever.
        logging.info("Serving dashboard on port %d", dashboard_port)
        try:
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass
        finally:
            logging.info("Shutting down fleet...")
            if dashboard is not None:
                await dashboard.stop()
            await fleet.shutdown()

    try:
        asyncio.run(run_server())
    except KeyboardInterrupt:
        logging.info("Shutting down fleet...")
        asyncio.run(fleet.shutdown())


if __name__ == "__main__":
    main()
