"""Pure-logic helpers for the tier2 cephadm-agent functional tests (PR366).

Mirrors the mgr-side auto-pacing formulas from
``src/pybind/mgr/cephadm/agent.py`` (class ``AgentEndpoint``) and walks
``ceph cephadm agent-stats`` JSON, so the expectations asserted by
``test_agent_pacing.py`` are unit-testable without a cluster
(``unittests/ceph/test_agent_functional_ops.py``).

The formulas are pure functions of the agent host count N:

    avg_concurrency C = max(2, min(20, int(sqrt(N) / 2)))
    refresh_rate    R = max(20, (N * 2) // C)
    startup delay   D = max(10, N // C)
    jitter          J = max(2, int(R * 0.5))
    report timeout  T = min(R, 120)

The keys returned by ``expected_pacing_values()`` mirror the output of
``ceph orch agent show-config`` one-to-one.
"""

from typing import Any, Dict

# Constants from src/pybind/mgr/cephadm/agent.py (AgentEndpoint)
MAX_REPORT_TIMEOUT_SECONDS = 120
DEFAULT_AGENT_TASK_DURATION_SECONDS = 2
MIN_AVG_CONCURRENCY = 2
MAX_AVG_CONCURRENCY = 20
MIN_REFRESH_RATE = 20
MIN_STARTUP_DELAY = 10
MIN_JITTER = 2
DEFAULT_AGENT_DOWN_MULTIPLIER = 3.0
DEFAULT_AGENT_STARTING_PORT = 4721

AUTO = "-1"  # the auto (-1) sentinel of the agent pacing mgr options


def expected_avg_concurrency(n: int) -> int:
    """C: agents per second allowed to report (auto mode)."""
    return max(MIN_AVG_CONCURRENCY, min(MAX_AVG_CONCURRENCY, int(n ** 0.5 / 2)))


def expected_refresh_rate(n: int) -> int:
    """R: seconds between agent reports (auto mode)."""
    concurrency = expected_avg_concurrency(n)
    refresh = (n * DEFAULT_AGENT_TASK_DURATION_SECONDS) // concurrency
    return max(MIN_REFRESH_RATE, refresh)


def expected_startup_delay_max(n: int) -> int:
    """D: max random seconds before an agent's first report (auto mode)."""
    concurrency = expected_avg_concurrency(n)
    return max(MIN_STARTUP_DELAY, n // concurrency)


def expected_jitter(n: int) -> int:
    """J: +/- jitter window on the report interval (auto mode)."""
    return max(MIN_JITTER, int(expected_refresh_rate(n) * 0.5))


def expected_report_timeout(n: int) -> int:
    """T: seconds an agent waits for the reply to a report (auto mode)."""
    return min(expected_refresh_rate(n), MAX_REPORT_TIMEOUT_SECONDS)


def expected_agent_down_threshold(n: int, down_multiplier: float = None) -> float:
    """Seconds without a report before an agent is marked down."""
    if down_multiplier is None:
        down_multiplier = DEFAULT_AGENT_DOWN_MULTIPLIER
    return max(down_multiplier, 1.5) * (
        expected_refresh_rate(n) + expected_jitter(n)
    )


def expected_pacing_values(
    n: int,
    down_multiplier: float = None,
    starting_port: int = None,
) -> Dict[str, int]:
    """
    The full ``ceph orch agent show-config`` expectation for ``n`` hosts.

    Keys and (string-ified) values match the mgr output exactly:
    ``show_agent_config`` returns every value as ``str()``.
    """
    if down_multiplier is None:
        down_multiplier = DEFAULT_AGENT_DOWN_MULTIPLIER
    if starting_port is None:
        starting_port = DEFAULT_AGENT_STARTING_PORT
    return {
        "agent_refresh_rate": str(expected_refresh_rate(n)),
        "agent_avg_concurrency": str(expected_avg_concurrency(n)),
        "agent_initial_startup_delay_max": str(expected_startup_delay_max(n)),
        "agent_jitter_seconds": str(expected_jitter(n)),
        "agent_report_timeout": str(expected_report_timeout(n)),
        "agent_down_multiplier": str(down_multiplier),
        "agent_starting_port": str(starting_port),
    }


def sum_skipped_counters(obj: Any) -> int:
    """
    Recursively sum every ``skipped`` counter in an agent-stats snapshot.

    The persistence block nests per-scope/per-category dicts
    (``agent``, ``host``, ``devices``) each carrying a ``skipped`` count;
    a recursive walk is robust to the exact shape across releases.
    """
    total = 0
    if isinstance(obj, dict):
        for key, val in obj.items():
            if key == "skipped" and isinstance(val, (int, float)):
                total += val
            else:
                total += sum_skipped_counters(val)
    elif isinstance(obj, list):
        for val in obj:
            total += sum_skipped_counters(val)
    return total


def parse_show_config_output(out: str) -> Dict[str, str]:
    """
    Parse ``ceph orch agent show-config`` output.

    Prefers ``-f json``; falls back to the plain ``key: value`` table for
    builds/cli paths that ignore the format flag.
    """
    import json

    text = (out or "").strip()
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return {str(k): str(v) for k, v in parsed.items()}
    except ValueError:
        pass
    values: Dict[str, str] = {}
    for line in text.splitlines():
        if ":" in line:
            key, _, val = line.partition(":")
            key = key.strip()
            val = val.strip()
            if key and val:
                values[key] = val
    return values


def agent_spec_yaml(
    host_pattern: str = None,
    label: str = None,
    ssl: bool = None,
    certificate_source: str = None,
) -> str:
    """Build a minimal agent service spec document for ``orch apply -i``."""
    lines = ["service_type: agent"]
    if host_pattern or label:
        lines.append("placement:")
        if host_pattern:
            lines.append("  host_pattern: '{0}'".format(host_pattern))
        if label:
            lines.append("  label: {0}".format(label))
    if ssl is not None:
        lines.append("ssl: {0}".format("true" if ssl else "false"))
    if certificate_source is not None:
        lines.append("certificate_source: {0}".format(certificate_source))
    return "\n".join(lines) + "\n"
