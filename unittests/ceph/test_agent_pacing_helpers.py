"""Pure-logic tests for the cephadm agent pacing helpers (PR #64435).

These cover the formulas used by the agent refresh-rate tests without a
cluster: the auto pacing values, the 20 s explicit floor, and the
multiplier * (refresh + jitter) down threshold.
"""

import os
import sys
from unittest.mock import patch

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "tests", "cephadm"))

from cephadm_agent import helpers  # noqa: E402
from cephadm_agent.helpers import (  # noqa: E402
    _auto_pacing_for_hosts,
    get_agent_down_timeout,
    get_agent_effective_pacing,
)


def test_auto_pacing_10_hosts():
    assert _auto_pacing_for_hosts(10) == {
        "refresh": 20,
        "jitter": 10,
        "startup_delay": 10,
        "concurrency": 2,
    }


def test_auto_pacing_305_hosts():
    assert _auto_pacing_for_hosts(305) == {
        "refresh": 76,
        "jitter": 38,
        "startup_delay": 38,
        "concurrency": 8,
    }


def test_auto_pacing_500_hosts():
    assert _auto_pacing_for_hosts(500) == {
        "refresh": 90,
        "jitter": 45,
        "startup_delay": 45,
        "concurrency": 11,
    }


def test_explicit_rate_below_floor_is_clamped():
    cfg = {
        "agent_refresh_rate": "10",
        "agent_jitter_seconds": "-1",
        "agent_initial_startup_delay_max": "-1",
        "agent_avg_concurrency": "-1",
        "agent_down_multiplier": "3.0",
    }
    with patch.object(helpers, "get_agent_config", return_value=cfg), patch.object(
        helpers, "_agent_host_count", return_value=10
    ):
        pacing = get_agent_effective_pacing(None)
    assert pacing["refresh"] == 20
    assert pacing["jitter"] == 10
    assert pacing["adaptive"] is True


def test_down_timeout_uses_refresh_plus_jitter():
    cfg = {
        "agent_refresh_rate": "20",
        "agent_jitter_seconds": "10",
        "agent_initial_startup_delay_max": "10",
        "agent_avg_concurrency": "2",
        "agent_down_multiplier": "2.0",
    }
    with patch.object(helpers, "get_agent_config", return_value=cfg), patch.object(
        helpers, "_agent_host_count", return_value=10
    ):
        pacing = get_agent_effective_pacing(None)
        assert pacing["adaptive"] is True
        assert get_agent_down_timeout(None) == 60

    cfg["agent_down_multiplier"] = "1.0"
    with patch.object(helpers, "get_agent_config", return_value=cfg), patch.object(
        helpers, "_agent_host_count", return_value=10
    ):
        # PR #64435 raises multipliers below 1.5 to 1.5.
        assert get_agent_down_timeout(None) == int(1.5 * (20 + 10))


def test_legacy_pacing_has_no_jitter():
    """IBM Ceph 9.2-style builds only expose the original options."""
    cfg = {
        "agent_refresh_rate": "20",
        "agent_down_multiplier": "2.0",
    }
    with patch.object(helpers, "get_agent_config", return_value=cfg), patch.object(
        helpers, "_agent_host_count", return_value=10
    ):
        pacing = get_agent_effective_pacing(None)
        assert pacing["adaptive"] is False
        assert pacing["jitter"] == 0
        assert pacing["startup_delay"] == 0
        assert get_agent_down_timeout(None) == 40
