"""Thread-local log context for concurrent per-node work.

Every CephCI module logs through the shared "cephci" logger, so records
emitted by parallel worker threads -- node setup, VM provisioning, retries
-- carried no indication of which node they belonged to. The log context
stamps records with a "[key=value ...]" prefix, ceph.parallel.spawn
propagates the submitter's context onto the worker thread, and worker
threads are cleaned between tasks. These tests use assertLogs, so no log
files or handlers are needed.
"""

import logging
import unittest

import pytest

from ceph.parallel import parallel
from utility.log import (
    clear_log_context,
    get_log_context,
    log_context,
    set_log_context,
)

LOGGER = "cephci"


def _emit(msg="hello"):
    logging.getLogger(LOGGER).info(msg)


class TestLogContext(unittest.TestCase):
    def setUp(self):
        clear_log_context()

    def test_records_within_context_are_tagged(self):
        with log_context(node="node1"):
            with self.assertLogs(LOGGER, level="INFO") as captured:
                _emit()
        self.assertIn("[node=node1] hello", captured.output[0])

    def test_records_without_context_are_untagged(self):
        with self.assertLogs(LOGGER, level="INFO") as captured:
            _emit()
        self.assertTrue(captured.output[0].endswith("hello"))

    def test_nested_contexts_merge_and_restore(self):
        with log_context(node="node1"):
            with log_context(zone="zone-2"):
                self.assertEqual(
                    get_log_context(), {"node": "node1", "zone": "zone-2"}
                )
            self.assertEqual(get_log_context(), {"node": "node1"})
        self.assertEqual(get_log_context(), {})

    def test_context_restored_on_exception(self):
        with pytest.raises(ValueError):
            with log_context(node="node1"):
                raise ValueError("boom")
        self.assertEqual(get_log_context(), {})

    def test_set_log_context_merges_fields(self):
        set_log_context(node="node1")
        set_log_context(zone="zone-1")
        self.assertEqual(get_log_context(), {"node": "node1", "zone": "zone-1"})
        clear_log_context()
        self.assertEqual(get_log_context(), {})

    def test_third_party_loggers_are_tagged_too(self):
        # The record factory is process-wide, so records from any logger
        # carry the emitting thread's context.
        with log_context(node="node1"):
            with self.assertLogs("paramiko.transport", level="INFO") as captured:
                logging.getLogger("paramiko.transport").info("peer closed")
        self.assertIn("[node=node1] peer closed", captured.output[0])


class TestParallelContextPropagation(unittest.TestCase):
    def setUp(self):
        clear_log_context()

    def test_spawn_propagates_submitter_context(self):
        seen = []

        def work():
            seen.append(get_log_context())

        with log_context(node="node9"):
            with parallel() as p:
                p.spawn(work)

        self.assertEqual(seen, [{"node": "node9"}])

    def test_worker_context_does_not_leak_to_next_task(self):
        # Worker threads are reused; a finished task must not stamp the
        # next task's records with its node.
        seen = []

        def work():
            seen.append(get_log_context())

        with log_context(node="node1"):
            with parallel(max_workers=1) as p:
                p.spawn(work)
        with parallel(max_workers=1) as p:
            p.spawn(work)

        self.assertEqual(seen, [{"node": "node1"}, {}])

    def test_spawn_forwards_arguments(self):
        seen = []

        def work(positional, keyword=None):
            seen.append((positional, keyword, dict(get_log_context())))

        with log_context(node="node1"):
            with parallel() as p:
                p.spawn(work, "a", keyword="b")

        self.assertEqual(seen, [("a", "b", {"node": "node1"})])

    def test_exceptional_task_still_clears_context(self):
        seen = []

        def boom():
            raise ValueError("boom")

        def probe():
            seen.append(get_log_context())

        # The failing task's exception surfaces when the parallel block
        # exits; assertRaises needs the block inside it.
        with pytest.raises(ValueError):
            with parallel(max_workers=1) as p:
                p.spawn(boom)
        with parallel(max_workers=1) as p:
            p.spawn(probe)

        self.assertEqual(seen, [{}])
