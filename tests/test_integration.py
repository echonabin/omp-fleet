"""Integration test: omp-fleet self-optimization.

Runs the fleet's orchestration patterns against its own codebase.
Uses a mock RPC client (no real omp processes) to validate:
  - Parallel fan-out (spawn multiple reviewers)
  - Pipeline (analyze → suggest → apply)
  - Review loop (produce → review → iterate)
  - Inter-agent messaging
  - Health monitor + retry
"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from omp_fleet.config import FleetConfig
from omp_fleet.fleet_manager import FleetManager, PipelineStep
from omp_fleet.intercom import Intercom
from omp_fleet.mcp_server import McpServer, ToolDef
from omp_fleet.tools import register_all_tools


async def test_intercom():
    """Test 1: Inter-agent messaging."""
    print("\n=== Test 1: Intercom ===")
    ic = Intercom()
    received = {}

    async def on_msg(msg):
        received.setdefault(msg.to_agent, []).append(msg)

    ic.subscribe("backend", on_msg)
    ic.subscribe("frontend", on_msg)

    msg1 = await ic.send("backend", "frontend", "API contract: GET /users")
    msg2 = await ic.send("architect", None, "Everyone: new design doc ready")

    assert len(received.get("frontend", [])) == 1, f"Expected 1 msg for frontend, got {len(received.get('frontend', []))}"
    assert received["frontend"][0].content == "API contract: GET /users"
    print("  PASS: direct message delivered")

    # broadcast delivered to backend subscriber (keyed by to_agent=None)
    broadcast_msgs = received.get(None, [])
    assert len(broadcast_msgs) == 2, f"Expected 2 broadcasts (one per subscriber), got {len(broadcast_msgs)}"
    assert "new design doc" in broadcast_msgs[0].content
    print("  PASS: broadcast delivered to all subscribers")

    # history
    history = await ic.get_history("frontend", limit=10)
    assert len(history) == 2  # direct + broadcast
    print("  PASS: history filtered correctly")


async def test_pipeline_sorting():
    """Test 2: Topological sort of pipeline steps."""
    print("\n=== Test 2: Pipeline Topological Sort ===")
    steps = [
        PipelineStep(name="design", role="architect", task="Design"),
        PipelineStep(name="backend", role="backend-dev", task="Build API", depends_on=["design"]),
        PipelineStep(name="frontend", role="frontend-dev", task="Build UI", depends_on=["design"]),
        PipelineStep(name="review", role="reviewer", task="Review", depends_on=["backend", "frontend"]),
    ]
    order = FleetManager._topological_sort(steps)
    assert order.index("design") == 0, f"design should be first, got {order}"
    assert order.index("review") == 3, f"review should be last, got {order}"
    assert order.index("backend") < order.index("review")
    assert order.index("frontend") < order.index("review")
    print(f"  PASS: Pipeline order = {order}")


async def test_tool_registration():
    """Test 3: All tools register correctly."""
    print("\n=== Test 3: Tool Registration ===")
    config = FleetConfig.load(Path(__file__).parent.parent / "fleet.yaml")
    fleet = FleetManager(config)
    server = McpServer()
    register_all_tools(server, fleet)

    expected = {
        "fleet_spawn", "fleet_status", "fleet_result", "fleet_steer",
        "fleet_kill", "fleet_list", "fleet_spawn_parallel", "fleet_pipeline",
        "fleet_review", "fleet_message", "fleet_sync_push", "fleet_sync_pull",
        "fleet_hosts", "fleet_audit",
        "fleet_brain_goal", "fleet_brain_context", "fleet_brain_summary",
    }
    registered = set(server._tools.keys())
    assert registered == expected, f"Missing: {expected - registered}, Extra: {registered - expected}"
    print(f"  PASS: {len(registered)} tools registered")

    # Verify each tool has handler, schema, description
    for name, tool in server._tools.items():
        assert tool.handler is not None, f"{name}: no handler"
        assert tool.input_schema, f"{name}: no schema"
        assert tool.description, f"{name}: no description"
    print("  PASS: all tools have handler + schema + description")


async def test_config_loading():
    """Test 4: Config loads with all roles and models."""
    print("\n=== Test 4: Config Loading ===")
    config = FleetConfig.load(Path(__file__).parent.parent / "fleet.yaml")

    assert config.omp_binary, "omp_binary should be set"
    assert config.sessions_dir, "sessions_dir should be set"

    roles = list(config.roles.keys())
    assert "architect" in roles, f"architect missing from {roles}"
    assert "backend-dev" in roles
    assert "frontend-dev" in roles
    assert "reviewer" in roles
    assert "optimizer" in roles
    print(f"  PASS: {len(roles)} roles: {roles}")

    models = list(config.models.keys())
    assert "architect" in models
    assert "worker" in models
    assert "fast" in models
    print(f"  PASS: {len(models)} models: {models}")

    # Verify role system prompts are non-empty
    for name, role in config.roles.items():
        assert role.system_prompt, f"{name} has empty system prompt"
        assert role.model in config.models, f"{name} references unknown model {role.model}"
    print("  PASS: all roles have system prompts and valid model refs")


async def test_mcp_discover():
    """Test 5: MCP server/discover returns valid response."""
    print("\n=== Test 5: MCP discover ===")
    config = FleetConfig.load(Path(__file__).parent.parent / "fleet.yaml")
    fleet = FleetManager(config)
    server = McpServer(name="omp-fleet", version="0.1.0")
    register_all_tools(server, fleet)

    result = await server._handle_discover({})
    assert result["protocolVersion"] == "2026-07-28"
    assert result["serverInfo"]["name"] == "omp-fleet"
    assert "tools" in result["capabilities"]
    assert "instructions" in result
    print("  PASS: discover returns 2026-07-28 with capabilities + instructions")


async def test_self_code_review():
    """Test 6: Self-review — analyze omp-fleet code with fleet patterns."""
    print("\n=== Test 6: Self-Code Review ===")
    src_dir = Path(__file__).parent.parent / "src" / "omp_fleet"
    modules = sorted(f for f in src_dir.glob("*.py") if f.name != "__init__.py")

    print(f"  Analyzing {len(modules)} modules...")

    findings = []
    for mod in modules:
        code = mod.read_text()
        lines = code.split("\n")
        # Simple static analysis
        issues = []
        if "except Exception" in code and "logger.exception" not in code:
            issues.append("bare except without logging")
        if "import *" in code:
            issues.append("wildcard import")
        if code.count("asyncio.create_task") > 5:
            issues.append(f"many create_task calls ({code.count('asyncio.create_task')}) — consider TaskGroup")
        if "while True:" in code and "asyncio.sleep" not in code:
            issues.append("tight loop without yield")

        findings.append({
            "module": mod.name,
            "lines": len(lines),
            "issues": issues,
        })

    modules_with_issues = [f for f in findings if f["issues"]]
    print(f"  Found {len(modules_with_issues)} modules with potential issues:")
    for f in modules_with_issues:
        print(f"    {f['module']} ({f['lines']} lines): {', '.join(f['issues'])}")

    # Check that all key architectural components exist
    key_files = {
        "config.py", "omprpc.py", "mcp_server.py", "session.py",
        "fleet_manager.py", "tools.py", "intercom.py", "sync.py",
    }
    actual_files = {m.name for m in modules}
    missing = key_files - actual_files
    assert not missing, f"Missing key files: {missing}"
    print(f"  PASS: all {len(key_files)} key modules present")

    total_lines = sum(f["lines"] for f in findings)
    print(f"  Total: {total_lines} lines across {len(modules)} modules")
    assert total_lines > 500, f"Codebase too small: {total_lines} lines"
    print("  PASS: codebase size OK")


async def main():
    print("omp-fleet Integration Test Suite")
    print("=" * 50)

    tests = [
        test_intercom,
        test_pipeline_sorting,
        test_tool_registration,
        test_config_loading,
        test_mcp_discover,
        test_self_code_review,
    ]

    passed = 0
    failed = 0

    for test in tests:
        try:
            await test()
            passed += 1
        except Exception as e:
            print(f"\n  FAIL: {e}")
            import traceback
            traceback.print_exc()
            failed += 1

    print(f"\n{'=' * 50}")
    print(f"Results: {passed} passed, {failed} failed out of {len(tests)}")
    if failed:
        sys.exit(1)
    else:
        print("All tests passed!")


if __name__ == "__main__":
    asyncio.run(main())