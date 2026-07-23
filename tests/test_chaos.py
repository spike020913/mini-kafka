"""Short fault-injection run wired into pytest (the full harness is
tests/fault_injection.py; run it standalone for longer chaos)."""
from fault_injection import ChaosRun


def test_chaos_short(fresh_cluster):
    run = ChaosRun(fresh_cluster, duration=25, mode="mix", interval=4.0)
    assert run.run(), "acked writes lost or duplicated under fault injection"
    assert len(run.acked) > 0, "chaos run acked nothing — not a meaningful pass"
