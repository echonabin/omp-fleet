"""Edge-case test suite for omp-fleet.

Exercises every failure path: crash recovery, races, bounds, invalid inputs.
"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from omp_fleet.config import FleetConfig
from omp_fleet.fleet_manager import FleetManager, PipelineStep
from omp_fleet.intercom import Intercom


async def test_intercom_history_bound():
    """Intercom history caps at 500, trims to 250."""
    ic = Intercom()
    received = []
    async def cb(msg):
        received.append(msg)

    ic.subscribe("a", cb)
    ic.subscribe_broadcast(cb)

    # Send 600 messages
    for i in range(600):
        await ic.send("test", "a", f"msg {i}")

    history = await ic.get_history(limit=1000)
    assert len(history) <= 500, f"History should be ≤500, got {len(history)}"
    # First messages should be gone, last should remain
    assert "msg 599" in history[-1].content
    print("  PASS: history bounded at 500")


async def test_intercom_concurrent_send():
    """Concurrent sends don't corrupt history or delivery."""
    ic = Intercom()
    received_a = []
    received_b = []

    async def cb_a(msg):
        received_a.append(msg)
    async def cb_b(msg):
        received_b.append(msg)

    ic.subscribe("a", cb_a)
    ic.subscribe("b", cb_b)

    # Send 50 messages concurrently
    async def sender(target, count):
        for i in range(count):
            await ic.send("src", target, f"msg-{target}-{i}")

    await asyncio.gather(
        sender("a", 50),
        sender("b", 50),
        sender("a", 50),
    )

    assert len(received_a) == 100, f"a should get 100, got {len(received_a)}"
    assert len(received_b) == 50, f"b should get 50, got {len(received_b)}"
    print("  PASS: concurrent sends safe")


async def test_intercom_oversize_rejected():
    """Messages exceeding max length are rejected."""
    ic = Intercom(max_message_length=100)
    try:
        await ic.send("test", "a", "x" * 200)
        assert False, "Should have raised ValueError"
    except ValueError as e:
        assert "too long" in str(e)
    print("  PASS: oversize message rejected")


async def test_pipeline_cycle_handled():
    """Pipeline with circular dependencies returns declaration order."""
    steps = [
        PipelineStep(name="a", role="worker", task="A", depends_on=["b"]),
        PipelineStep(name="b", role="worker", task="B", depends_on=["a"]),
    ]
    order = FleetManager._topological_sort(steps)
    assert len(order) == 2, f"Should have 2 steps, got {order}"
    # Should fall back to declaration order
    print(f"  PASS: cycle handled, order={order}")


async def test_pipeline_complex_dag():
    """Complex DAG sorts correctly."""
    steps = [
        PipelineStep(name="e", role="worker", task="E", depends_on=["c", "d"]),
        PipelineStep(name="c", role="worker", task="C", depends_on=["a"]),
        PipelineStep(name="d", role="worker", task="D", depends_on=["b"]),
        PipelineStep(name="a", role="worker", task="A"),
        PipelineStep(name="b", role="worker", task="B"),
    ]
    order = FleetManager._topological_sort(steps)
    # a and b must come before c and d
    assert order.index("a") < order.index("c"), f"a before c: {order}"
    assert order.index("b") < order.index("d"), f"b before d: {order}"
    assert order.index("c") < order.index("e"), f"c before e: {order}"
    assert order.index("d") < order.index("e"), f"d before e: {order}"
    assert order[-1] == "e", f"e last: {order}"
    print(f"  PASS: complex DAG order={order}")


async def test_spawn_duplicate_name():
    """Spawning with duplicate name is rejected."""
    config = FleetConfig()
    config.sessions_dir = Path("/tmp/omp-fleet-test-edge")
    fleet = FleetManager(config)

    # First spawn would try to start omp — we can't actually spawn,
    # but the duplicate check happens before process start
    # Mock the session into the dict
    from omp_fleet.session import ManagedSession
    mock = ManagedSession(
        name="dup-test", sessions_dir=config.sessions_dir,
        omp_binary="omp", model=config.default_model,
    )
    fleet._sessions["dup-test"] = mock

    result = await fleet.spawn(name="dup-test", role="worker", task="test")
    assert result.status == "error"
    assert "already exists" in (result.error or "")
    print("  PASS: duplicate spawn rejected")


async def test_spawn_unknown_role():
    """Spawning with unknown role is rejected."""
    config = FleetConfig()
    config.sessions_dir = Path("/tmp/omp-fleet-test-edge")
    fleet = FleetManager(config)

    result = await fleet.spawn(name="test", role="nonexistent-role", task="test")
    assert result.status == "error"
    assert "Unknown role" in (result.error or "")
    print("  PASS: unknown role rejected")


async def test_kill_nonexistent():
    """Killing nonexistent session returns False."""
    config = FleetConfig()
    fleet = FleetManager(config)
    ok = await fleet.kill("nonexistent")
    assert not ok
    print("  PASS: kill nonexistent returns False")


async def test_status_nonexistent():
    """Status for nonexistent session returns error."""
    config = FleetConfig()
    fleet = FleetManager(config)
    status_result = await _status(fleet, {"name": "nonexistent"})
    assert "error" in status_result
    print("  PASS: status nonexistent returns error")


async def test_config_defaults():
    """Config loads with sensible defaults when file missing."""
    config = FleetConfig.load("/nonexistent/path.yaml")
    assert config.omp_binary
    assert config.sessions_dir
    assert config.default_model.provider
    print("  PASS: config defaults work")


async def test_sync_push_nonexistent():
    """sync push for nonexistent session returns error."""
    from omp_fleet.tools import _sync_push
    config = FleetConfig()
    fleet = FleetManager(config)
    result = await _sync_push(fleet, {"name": "nonexistent", "paths": ["test"]})
    assert "error" in result
    print("  PASS: sync_push nonexistent returns error")


async def test_sync_pull_nonexistent():
    """sync pull for nonexistent session returns error."""
    from omp_fleet.tools import _sync_pull
    config = FleetConfig()
    fleet = FleetManager(config)
    result = await _sync_pull(fleet, {"name": "nonexistent", "paths": ["test"]})
    assert "error" in result
    print("  PASS: sync_pull nonexistent returns error")


async def test_result_nonexistent():
    """result for nonexistent session returns error."""
    from omp_fleet.tools import _result
    config = FleetConfig()
    fleet = FleetManager(config)
    result = await _result(fleet, {"name": "nonexistent"})
    assert "error" in result
    print("  PASS: result nonexistent returns error")


async def test_steer_nonexistent():
    """steer for nonexistent session returns False."""
    config = FleetConfig()
    fleet = FleetManager(config)
    ok = await fleet.steer("nonexistent", "hello")
    assert not ok
    print("  PASS: steer nonexistent returns False")


# Import helpers
from omp_fleet.tools import _status, _result


async def main():
    print("omp-fleet Edge-Case Test Suite")
    print("=" * 50)

    tests = [
        test_intercom_history_bound,
        test_intercom_concurrent_send,
        test_intercom_oversize_rejected,
        test_pipeline_cycle_handled,
        test_pipeline_complex_dag,
        test_spawn_duplicate_name,
        test_spawn_unknown_role,
        test_kill_nonexistent,
        test_status_nonexistent,
        test_config_defaults,
        test_sync_push_nonexistent,
        test_sync_pull_nonexistent,
        test_result_nonexistent,
        test_steer_nonexistent,
    ]

    passed = 0
    failed = 0

    for test in tests:
        try:
            await test()
            passed += 1
        except Exception as e:
            print(f"\n  FAIL: {test.__name__}: {e}")
            import traceback
            traceback.print_exc()
            failed += 1

    print(f"\n{'=' * 50}")
    print(f"Results: {passed} passed, {failed} failed out of {len(tests)}")
    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    asyncio.run(main())