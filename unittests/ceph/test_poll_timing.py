"""HRN-A4 tests: poll self-timing and orch-wedge detection (audit T5).

PollTimer records per-command durations with p50/p99/max and raises
stall events above the threshold - the "poll succeeded, took four
minutes" shape (mgr 83696-83704) must be visible. OrchWedgeProbe parses
the mgr's dump_ops_in_flight (JSON and text forms) and alerts when an
op has been queued-for-module longer than the threshold (21431's
SSH->agent-switch wedge shape). Fabric paths run against fake
installer/cluster nodes.
"""

import json
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "tests", "cephadm"))

from cephadm_agent.utils import scale_burst_ops as ops  # noqa: E402
from cephadm_agent.utils.scale_helpers import PollTimer  # noqa: E402

# ---------------------------------------------------------------------------
# PollTimer
# ---------------------------------------------------------------------------


def test_poll_timer_summary_percentiles():
    timer = PollTimer("t", warn_sec=0)
    for _ in range(10):
        timer.record("ceph health detail", 0.1)
    timer.record("ceph health detail", 5.0)
    summary = timer.summary()
    block = summary["ceph health detail"]
    assert block["n"] == 11
    assert block["p50"] == 0.1
    assert block["p99"] == 5.0
    assert block["max"] == 5.0
    assert summary["stalls"] == []


def test_poll_timer_stall_event():
    timer = PollTimer("t", warn_sec=1.0)
    timer.record("ceph health detail", 0.1)
    timer.record("ceph health detail", 240.0)  # four minutes: the 83696 shape
    summary = timer.summary()
    assert len(summary["stalls"]) == 1
    assert summary["stalls"][0]["poll"] == "ceph health detail"
    assert summary["stalls"][0]["duration_sec"] == 240.0


def test_poll_timer_timed_measures_and_propagates():
    timer = PollTimer("t", warn_sec=0)

    def work():
        return "out", ""

    assert timer.timed("cmd", work) == ("out", "")
    assert timer.summary()["cmd"]["n"] == 1

    def boom():
        raise RuntimeError("down")

    try:
        timer.timed("cmd", boom)
    except RuntimeError:
        pass
    else:
        raise AssertionError("exception must propagate")
    # a failed poll's duration is still a signal
    assert timer.summary()["cmd"]["n"] == 2


# ---------------------------------------------------------------------------
# parse_ops_in_flight
# ---------------------------------------------------------------------------


def test_parse_ops_in_flight_json():
    text = json.dumps(
        {
            "ops_in_flight": {
                "ops": [
                    {
                        "description": "mgrcmd{cmd}: queued for module",
                        "age": 1203.5,
                    },
                    {"description": "osd_op(whatever)", "age": 0.2},
                ],
                "num_ops": 2,
            }
        }
    )
    view = ops.parse_ops_in_flight(text)
    assert view["num_ops"] == 2
    assert view["queued_for_module_ops"] == 1
    assert view["max_queued_for_module_age_sec"] == 1203.5
    assert view["absent"] is False


def test_parse_ops_in_flight_text():
    text = (
        "ops_in_flight: 2\n"
        "op:\n"
        "  description: mgrcmd{cmd}: queued for module\n"
        "  initiated_at: 2027-01-01 00:00:00\n"
        "  age: 1200.0\n"
        "  duration: 0.000\n"
        "op:\n"
        "  description: ping\n"
        "  age: 0.1\n"
    )
    view = ops.parse_ops_in_flight(text)
    assert view["num_ops"] == 2
    assert view["queued_for_module_ops"] == 1
    assert view["max_queued_for_module_age_sec"] == 1200.0


def test_parse_ops_in_flight_absent_and_clean():
    assert ops.parse_ops_in_flight("")["absent"] is True
    view = ops.parse_ops_in_flight(
        json.dumps({"ops_in_flight": {"ops": [{"description": "ping", "age": 0.1}]}})
    )
    assert view["queued_for_module_ops"] == 0
    assert view["max_queued_for_module_age_sec"] is None


# ---------------------------------------------------------------------------
# OrchWedgeProbe + OrchestrationTimer._poll_once with fake fabric
# ---------------------------------------------------------------------------


class FakeInstaller:
    def __init__(self, responses):
        self.responses = dict(responses)
        self.commands = []

    def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
        self.commands.append(cmd)
        for needle, out in self.responses.items():
            if needle in cmd:
                return out, ""
        return "", ""


class FakeNode:
    def __init__(self, hostname, outputs):
        self.hostname = hostname
        self.shortname = hostname
        self.outputs = dict(outputs)
        self.commands = []

    def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
        self.commands.append(cmd)
        for needle, out in self.outputs.items():
            if needle in cmd:
                return out, ""
        return "", ""


class FakeCluster:
    def __init__(self, nodes):
        self.nodes = nodes

    def get_nodes(self):
        return self.nodes


WEDGE_DUMP = (
    "op:\n" "  description: mgrcmd{{cmd}}: queued for module\n" "  age: {age}\n"
)


def _wedge_installer(node_hostname="node1"):
    return FakeInstaller(
        {
            "ceph mgr dump -f json": json.dumps({"active_name": "mgr.node1"}),
            "ceph orch ps --daemon-type mgr": json.dumps(
                [
                    {
                        "daemon_id": "node1",
                        "daemon_type": "mgr",
                        "hostname": node_hostname,
                        "is_active": True,
                    }
                ]
            ),
        }
    )


def test_orch_wedge_probe_fires_on_stale_queued_op():
    node = FakeNode("node1", {"cephadm enter": WEDGE_DUMP.format(age="1200.0")})
    probe = ops.OrchWedgeProbe(
        _wedge_installer(), FakeCluster([node]), threshold_sec=900.0, interval=0
    )
    sample = probe.probe()
    assert sample["queued_for_module_ops"] == 1
    assert sample["wedge_age_sec"] == 1200.0
    summary = probe.summary()
    assert summary["max_queued_for_module_age_sec"] == 1200.0
    assert len(summary["events"]) == 1
    assert summary["events"][0]["queued_age_sec"] == 1200.0


def test_orch_wedge_probe_quiet_on_fresh_queue():
    node = FakeNode("node1", {"cephadm enter": WEDGE_DUMP.format(age="100.0")})
    probe = ops.OrchWedgeProbe(
        _wedge_installer(), FakeCluster([node]), threshold_sec=900.0, interval=0
    )
    probe.probe()
    assert probe.summary()["events"] == []


def test_orch_wedge_probe_tolerates_absent_surface():
    node = FakeNode("node1", {})  # cephadm enter unavailable -> empty output
    probe = ops.OrchWedgeProbe(
        _wedge_installer(), FakeCluster([node]), threshold_sec=900.0, interval=0
    )
    sample = probe.probe()
    assert sample["absent"] is True
    assert sample["wedge_age_sec"] is None
    assert probe.summary()["events"] == []


def test_orchestration_timer_times_poll_and_rides_probe():
    installer = FakeInstaller(
        {"ceph orch status -f json": json.dumps({"available": True})}
    )

    class FakeProbe:
        def __init__(self):
            self.probes = 0

        def due(self, now=None):
            return True

        def probe(self):
            self.probes += 1

    probe = FakeProbe()
    orch = ops.OrchestrationTimer(installer, poll_stall_warn_sec=0, wedge_probe=probe)
    orch._poll_once()
    summary = orch.poll_summary()
    assert summary["ceph orch status"]["n"] == 1
    assert len(orch.status_samples) == 1
    assert orch.status_samples[0]["available"] is True
    assert probe.probes == 1
    # wedge probe cadence: interval not yet elapsed -> not due again
    orch.wedge_probe = None
    orch._poll_once()
    assert summary["ceph orch status"]["n"] >= 1


def test_agent_stats_sampler_times_snapshot():
    installer = FakeInstaller(
        {"agent-stats -f json": json.dumps({"reports": {"total": 5}})}
    )
    sampler = ops.AgentStatsSampler(installer, poll_stall_warn_sec=0)
    stats = sampler.snapshot_once()
    assert stats["reports"]["total"] == 5
    summary = sampler.poll_summary()
    assert summary["ceph cephadm agent-stats"]["n"] == 1


def test_background_monitor_times_its_polls():
    from cephadm_agent.utils.scale_helpers import BackgroundMonitor

    installer = FakeInstaller(
        {
            "ceph health detail -f json": json.dumps(
                {"status": "HEALTH_OK", "checks": {}}
            ),
            "ceph mgr dump -f json": json.dumps({"active_name": "mgr.node1"}),
            "ceph orch ps --daemon-type mgr": json.dumps(
                [
                    {
                        "daemon_id": "node1",
                        "daemon_type": "mgr",
                        "hostname": "node1",
                        "is_active": True,
                    }
                ]
            ),
        }
    )
    node = FakeNode("node1", {"pgrep": "123456  2.0\n"})
    monitor = BackgroundMonitor(
        installer,
        FakeCluster([node]),
        watch_health=True,
        watch_rss=True,
        poll_stall_warn_sec=0,
    )
    monitor._health_enabled.set()
    monitor._sample_health()
    monitor._sample_rss()
    summary = monitor.poll_summary()
    assert summary["ceph health detail"]["n"] == 1
    assert summary["ceph mgr dump"]["n"] == 1
    assert summary["ceph orch ps"]["n"] == 1
    assert summary["ps ceph-mgr"]["n"] == 1
    assert monitor.rss_samples[-1].rss_kb == 123456
