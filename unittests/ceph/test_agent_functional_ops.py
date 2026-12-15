"""Pure-logic tests for the cephadm agent functional (PR366 tier2) helpers.

Covers cephadm_agent/utils/functional_ops.py: the auto-pacing expectation
mirroring the mgr-side AgentEndpoint formulas (asserted at the bracketing
points of pr366_review_test_scenarios.md §3/§6), the recursive agent-stats
persistence-skip walker, the show-config output parser, and the agent
spec YAML builder.
"""

import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "tests", "cephadm"))

import unittest  # noqa: E402

from cephadm_agent.utils import functional_ops as fo  # noqa: E402


class TestPacingFormulas(unittest.TestCase):
    """The expectations must match the mgr AgentEndpoint formulas exactly.

    Reference values from pr366_review_test_scenarios.md §3 (verified
    against src/pybind/mgr/cephadm/agent.py):
    """

    def test_small_cluster_floor_regime(self):
        # N <= 16: everything pinned at the floors
        for n in (3, 8, 16):
            self.assertEqual(fo.expected_avg_concurrency(n), 2)
            self.assertEqual(fo.expected_refresh_rate(n), 20)
            self.assertEqual(fo.expected_startup_delay_max(n), 10)
            self.assertEqual(fo.expected_jitter(n), 10)
            self.assertEqual(fo.expected_report_timeout(n), 20)

    def test_documented_breakpoints(self):
        cases = {
            # N: (C, R, D, J, T)
            21: (2, 21, 10, 10, 21),
            100: (5, 40, 20, 20, 40),
            200: (7, 57, 28, 28, 57),
            305: (8, 76, 38, 38, 76),
            1000: (15, 133, 66, 66, 120),
        }
        for n, (c, r, d, j, t) in cases.items():
            self.assertEqual(fo.expected_avg_concurrency(n), c, f"N={n}")
            self.assertEqual(fo.expected_refresh_rate(n), r, f"N={n}")
            self.assertEqual(fo.expected_startup_delay_max(n), d, f"N={n}")
            self.assertEqual(fo.expected_jitter(n), j, f"N={n}")
            self.assertEqual(fo.expected_report_timeout(n), t, f"N={n}")

    def test_report_timeout_caps_at_120(self):
        # T == min(R, 120): equal to R below the cap, pinned at 120 above.
        # The cap first binds at N=849 (R=121 > 120).
        self.assertGreater(fo.expected_refresh_rate(849), 120)
        self.assertEqual(fo.expected_report_timeout(849), 120)
        self.assertEqual(fo.expected_report_timeout(850), 120)
        # below the crossover T tracks R exactly
        n = 800
        while fo.expected_refresh_rate(n) <= 120 and n < 2000:
            self.assertEqual(fo.expected_report_timeout(n), fo.expected_refresh_rate(n))
            n += 1
        self.assertEqual(fo.expected_report_timeout(n), 120)

    def test_concurrency_caps_at_20(self):
        self.assertEqual(fo.expected_avg_concurrency(1600), 20)
        self.assertEqual(fo.expected_avg_concurrency(10000), 20)

    def test_down_threshold_formula(self):
        # threshold = max(down_multiplier, 1.5) * (R + J)
        self.assertEqual(fo.expected_agent_down_threshold(305), 3 * (76 + 38))
        self.assertEqual(fo.expected_agent_down_threshold(305, 1.0), 1.5 * 114)
        self.assertEqual(fo.expected_agent_down_threshold(16), 3 * 30)

    def test_expected_pacing_values_keys_match_show_config(self):
        values = fo.expected_pacing_values(3)
        self.assertEqual(
            set(values),
            {
                "agent_refresh_rate",
                "agent_avg_concurrency",
                "agent_initial_startup_delay_max",
                "agent_jitter_seconds",
                "agent_report_timeout",
                "agent_down_multiplier",
                "agent_starting_port",
            },
        )
        # show_agent_config stringifies every value
        for val in values.values():
            self.assertIsInstance(val, str)
        self.assertEqual(values["agent_refresh_rate"], "20")
        self.assertEqual(values["agent_down_multiplier"], "3.0")
        self.assertEqual(values["agent_starting_port"], "4721")
        # overrides pass through
        values = fo.expected_pacing_values(100, down_multiplier=5.0, starting_port=5721)
        self.assertEqual(values["agent_down_multiplier"], "5.0")
        self.assertEqual(values["agent_starting_port"], "5721")


class TestSumSkippedCounters(unittest.TestCase):
    def test_walks_persistence_shape(self):
        stats = {
            "persistence": {
                "agent_request": {
                    "agent": {"calls": 10, "skipped": 8},
                    "host": {"calls": 4, "skipped": 2},
                    "devices": {"calls": 4, "skipped": 4},
                },
                "background": {
                    "host": {"calls": 2, "skipped": 1},
                },
            },
            "reports": {"total": 20, "skipped_not_counted": 999},
        }
        self.assertEqual(fo.sum_skipped_counters(stats), 15)

    def test_nested_lists_and_absence(self):
        self.assertEqual(
            fo.sum_skipped_counters({"a": [{"skipped": 1}, {"skipped": 2}]}), 3
        )
        self.assertEqual(fo.sum_skipped_counters({}), 0)
        self.assertEqual(fo.sum_skipped_counters(None), 0)
        # a bare 'skipped' key with a non-numeric value is ignored
        self.assertEqual(fo.sum_skipped_counters({"skipped": "x"}), 0)

    def test_non_numeric_skipped_is_ignored(self):
        # only 'skipped' keys with numeric values count; a dict or string
        # under 'skipped' (never occurs in the real shape) contributes 0
        stats = {"persistence": {"s": {"skipped": {"inner": 3}}}}
        self.assertEqual(fo.sum_skipped_counters(stats), 0)


class TestParseShowConfigOutput(unittest.TestCase):
    def test_json_form(self):
        out = '{"agent_refresh_rate": "20", "agent_jitter_seconds": "10"}'
        self.assertEqual(
            fo.parse_show_config_output(out),
            {"agent_refresh_rate": "20", "agent_jitter_seconds": "10"},
        )

    def test_plain_key_value_form(self):
        out = "agent_refresh_rate: 20\nagent_jitter_seconds: 10\n"
        self.assertEqual(
            fo.parse_show_config_output(out),
            {"agent_refresh_rate": "20", "agent_jitter_seconds": "10"},
        )

    def test_leading_noise_line(self):
        # a CLI warning before the JSON document is tolerated by the caller
        # (json.loads on the full text fails here, plain parse takes over)
        out = "debug: something\nagent_refresh_rate: 20\n"
        parsed = fo.parse_show_config_output(out)
        self.assertEqual(parsed.get("agent_refresh_rate"), "20")

    def test_empty(self):
        self.assertEqual(fo.parse_show_config_output(""), {})


class TestAgentSpecYaml(unittest.TestCase):
    def test_minimal_spec(self):
        self.assertEqual(fo.agent_spec_yaml(), "service_type: agent\n")

    def test_full_spec(self):
        spec = fo.agent_spec_yaml(
            host_pattern="*", ssl=True, certificate_source="cephadm-signed"
        )
        self.assertIn("host_pattern: '*'", spec)
        self.assertIn("ssl: true", spec)
        self.assertIn("certificate_source: cephadm-signed", spec)

    def test_label_placement(self):
        spec = fo.agent_spec_yaml(label="mon")
        self.assertIn("label: mon", spec)
        self.assertNotIn("host_pattern", spec)


if __name__ == "__main__":
    unittest.main()
