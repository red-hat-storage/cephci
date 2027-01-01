"""Slope gate for the multi-day soak (HRN-A2 / IBMCEPHQE-27470).

Pure logic, stdlib only: the module parses the detached soak collector's
JSONL samples, splits them into segments (an mgr failover or daemon
restart legitimately resets RSS, so each (active_mgr, hostname, pid)
run is regressed on its own), fits a least-squares RSS slope in KB/hour
per segment, and evaluates the gate:

    max_rss_slope_kb_per_hour > 0  -> enforce (slope above it fails)
    max_rss_slope_kb_per_hour = 0  -> report-only (audit T3: enable the
                                      slope gate only on the multi-day
                                      horizon; a spike gate would
                                      false-positive on an hour-scale soak)

The gate fires on SUSTAINED slope, never on spikes: a single sample
cannot move the regression enough to matter, which is exactly the
property the 23394/20993 verification needs (17 GiB over 4-5 days is a
~160 MB/hour drift - invisible to hour-scale clamped soaks by
construction, unmissable here).
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Tuple

# a segment must span at least this many samples before its slope is
# judged; below it the segment is reported with slope=None and skipped
DEFAULT_MIN_SAMPLES = 20
# the first hour of every segment is warmup (caches filling, module
# imports) and is excluded from the regression so organic early growth
# cannot false-positive the gate
DEFAULT_WARMUP_HOURS = 1.0


def parse_samples(text: str) -> List[Dict[str, Any]]:
    """JSONL text -> sample dicts; malformed lines are skipped, not fatal
    (the collector appends across days - a torn final line from a kill
    must not lose the run)."""
    samples = []
    for line in (text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            s = json.loads(line)
        except ValueError:
            continue
        if isinstance(s, dict) and "t" in s:
            samples.append(s)
    return samples


def load_samples(path: str) -> List[Dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as fh:
        return parse_samples(fh.read())


def _segment_key(sample: Dict[str, Any]) -> Tuple[Any, Any, Any]:
    return (
        sample.get("active_mgr") or sample.get("target") or "",
        sample.get("hostname") or "",
        sample.get("pid"),
    )


def segments(samples: List[Dict[str, Any]]) -> List[List[Dict[str, Any]]]:
    """Split the series wherever the monitored process identity changes
    (mgr failover, daemon restart): each segment gets its own regression.

    Failed samples never split the series: a transient ssh timeout or
    CLI hiccup carries no pid (the collector stamps only t/error), so
    keying on it would fragment the series on every network blip. Error
    samples keep the identity they arrived under - they stay in their
    segment for the summary and are skipped by the regression anyway
    (no rss)."""
    out: List[List[Dict[str, Any]]] = []
    current_key = None
    for s in samples:
        if s.get("rss_kb") is None and s.get("error"):
            # error-only sample: join the current segment; before the
            # first good sample there is nothing to join
            if out:
                out[-1].append(s)
            continue
        key = _segment_key(s)
        if key != current_key or not out:
            out.append([])
            current_key = key
        out[-1].append(s)
    return [seg for seg in out if seg]


def _to_float(value) -> Optional[float]:
    try:
        return float(str(value).strip().rstrip("%"))
    except (TypeError, ValueError):
        return None


def _regression_points(
    segment: List[Dict[str, Any]], warmup_hours: float
) -> List[Tuple[float, float]]:
    """(hours_since_segment_start, rss_kb) pairs the regression runs on:
    samples with an RSS reading, the segment's warmup window excluded."""
    points = [
        (float(s["t"]), s["rss_kb"]) for s in segment if s.get("rss_kb") is not None
    ]
    if not points:
        return []
    t0 = points[0][0]
    out = [((t - t0) / 3600.0, float(r)) for t, r in points]
    if warmup_hours > 0:
        out = [(h, r) for h, r in out if h >= warmup_hours]
    return out


def slope_kb_per_hour(
    segment: List[Dict[str, Any]],
    warmup_hours: float = DEFAULT_WARMUP_HOURS,
    min_samples: int = DEFAULT_MIN_SAMPLES,
) -> Optional[float]:
    """Least-squares KB/hour over one segment; None when insufficient.

    Warmup samples (the first ``warmup_hours`` of the segment) are
    excluded. Samples with a null rss (a failed ps) are skipped; time is
    relative to the segment's first sample, in hours.
    """
    points = _regression_points(segment, warmup_hours)
    if len(points) < max(2, min_samples):
        return None
    xs = [h for h, _ in points]
    ys = [r for _, r in points]
    n = float(len(xs))
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    var_x = sum((x - mean_x) ** 2 for x in xs)
    if var_x == 0:
        return None
    cov = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    return cov / var_x


def _segment_summary(seg: List[Dict[str, Any]], warmup_hours: float, min_samples: int):
    rss = [s.get("rss_kb") for s in seg if s.get("rss_kb") is not None]
    cpus = [c for c in (_to_float(s.get("cpu_pct")) for s in seg) if c is not None]
    t_first = float(seg[0]["t"])
    t_last = float(seg[-1]["t"])
    return {
        "active_mgr": seg[0].get("active_mgr") or seg[0].get("target") or "",
        "hostname": seg[0].get("hostname") or "",
        "pid": seg[0].get("pid"),
        "n": len(seg),
        "n_rss": len(rss),
        "rss_first_kb": rss[0] if rss else None,
        "rss_last_kb": rss[-1] if rss else None,
        "rss_delta_kb": (rss[-1] - rss[0]) if rss else None,
        "duration_h": round((t_last - t_first) / 3600.0, 3),
        "cpu_mean_pct": round(sum(cpus) / len(cpus), 2) if cpus else None,
        "slope_kb_per_hour": (
            None
            if not rss
            else slope_kb_per_hour(
                seg, warmup_hours=warmup_hours, min_samples=min_samples
            )
        ),
    }


def evaluate_soak(
    samples: List[Dict[str, Any]],
    max_rss_slope_kb_per_hour: float = 0.0,
    warmup_hours: float = DEFAULT_WARMUP_HOURS,
    min_samples: int = DEFAULT_MIN_SAMPLES,
) -> Dict[str, Any]:
    """Full gate evaluation over the collector's samples.

    Returns a report dict; ``problems`` is non-empty and ``gate`` is
    "fail" only when a segment's slope exceeds the configured maximum
    (a maximum of 0 keeps the gate report-only, per audit T3's
    sequencing: build the multi-day horizon first, then enable).
    """
    problems: List[str] = []
    seg_summaries = []
    error_samples = sum(1 for s in samples if s.get("error"))
    for seg in segments(samples):
        summary = _segment_summary(seg, warmup_hours, min_samples)
        seg_summaries.append(summary)
        slope = summary["slope_kb_per_hour"]
        if slope is None:
            # "no slope" is a gate problem only when the segment actually
            # had a full post-warmup window to regress on. A segment that
            # lies entirely inside its own warmup (an mgr failover shortly
            # before the gate job ran) is report-only: the 23394/20993
            # sign-off must not fail on a healthy cluster.
            post_warmup = len(_regression_points(seg, warmup_hours))
            if post_warmup >= max(2, min_samples):
                problems.append(
                    "segment {0}@{1}: no slope despite {2} post-warmup "
                    "samples".format(
                        summary["active_mgr"], summary["hostname"], post_warmup
                    )
                )
            continue
        if max_rss_slope_kb_per_hour > 0 and slope > max_rss_slope_kb_per_hour:
            problems.append(
                "segment {0}@{1} (pid {2}): RSS slope {3:.0f} KB/h exceeds the "
                "{4:.0f} KB/h gate ({5:.0f}s window, {6} samples)".format(
                    summary["active_mgr"],
                    summary["hostname"],
                    summary["pid"],
                    slope,
                    max_rss_slope_kb_per_hour,
                    summary["duration_h"] * 3600,
                    summary["n_rss"],
                )
            )
    slopes = [
        s["slope_kb_per_hour"]
        for s in seg_summaries
        if s["slope_kb_per_hour"] is not None
    ]
    if samples:
        window_h = (float(samples[-1]["t"]) - float(samples[0]["t"])) / 3600.0
    else:
        window_h = 0.0
    gate = "report_only"
    if max_rss_slope_kb_per_hour > 0:
        gate = "fail" if problems else "pass"
    return {
        "gate": gate,
        "max_rss_slope_kb_per_hour": float(max_rss_slope_kb_per_hour),
        "max_observed_slope_kb_per_hour": round(max(slopes), 3) if slopes else None,
        "window_duration_h": round(window_h, 3),
        "sample_count": len(samples),
        "error_sample_count": error_samples,
        "segments": seg_summaries,
        "problems": problems,
    }
