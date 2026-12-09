"""Fixed worker-pool default for ceph.parallel.

ThreadPoolExecutor's default worker count (min(32, cpu_count + 4)) coupled
the suite's concurrency to the runner's CPU count: the same suite paced
differently per agent, and call sites without an explicit bound ran 12-wide
on an 8-vCPU Jenkins agent. The thread-pool default is now a fixed
DEFAULT_MAX_WORKERS; process pools keep the executor's one-per-CPU default
so a fixed count of 25 would not thrash an 8-vCPU agent with processes.
"""

import unittest
from concurrent.futures import ProcessPoolExecutor

from ceph.parallel import DEFAULT_MAX_WORKERS, parallel


class TestParallelWorkerDefaults(unittest.TestCase):
    def test_thread_pool_uses_fixed_default(self):
        with parallel() as p:
            self.assertEqual(p._executor._max_workers, DEFAULT_MAX_WORKERS)

    def test_explicit_max_workers_is_respected(self):
        with parallel(max_workers=7) as p:
            self.assertEqual(p._executor._max_workers, 7)

    def test_explicit_none_uses_fixed_default(self):
        with parallel(max_workers=None) as p:
            self.assertEqual(p._executor._max_workers, DEFAULT_MAX_WORKERS)

    def test_process_pool_default_is_unchanged(self):
        # Process pools must keep the executor's own default (one per CPU):
        # forcing 25 processes on a smaller agent would thrash it.
        with parallel(thread_pool=False) as p:
            with ProcessPoolExecutor() as reference:
                self.assertEqual(
                    p._executor._max_workers, reference._max_workers
                )

    def test_default_pool_completes_more_tasks_than_workers(self):
        seen = []

        def work(index):
            seen.append(index)
            return index

        count = DEFAULT_MAX_WORKERS + 15
        with parallel() as p:
            for i in range(count):
                p.spawn(work, i)

        self.assertEqual(sorted(seen), list(range(count)))
