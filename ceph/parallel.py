# -*- code: utf-8 -*-
"""
This module provides a context manager for running methods concurrently.

For backward compatability, spawn method is leveraged however one can also
choose to move submit. Likewise, thread pool executor is the default executor.

Timeout is an inherited feature provided by concurrent futures. Additionally,
one wait for all the threads/process to complete even when on thread or process
encounters an exception. This is useful when multiple test modules are
executing different test scenarios.

When a test module controls the threads then it can forcefully terminate all
threads when an exception is encountered.

Changelog:
    Version 1.0 used gevent module for parallel method execution.
    Version 2.0 uses concurrent.futures module instead of gevent.

You add functions to be run with the spawn method::

    with parallel() as p:
        for foo in bar:
            p.spawn(quux, foo, baz=True)

You can iterate over the results (which are in arbitrary order)::

    with parallel() as p:
        for foo in bar:
            p.spawn(quux, foo, baz=True)
        for result in p:
            print result

In version 2, you can choose whether to use threads or processes by

    with parallel(thread_pool=False, timeout=10) as p:
        _r = [p.spawn(quux, x) for name in names]

You can also specify the maximum number of worker threads/processes:
    with parallel(max_workers=20) as p:
        for foo in bar:
            p.spawn(quux, foo, baz=True)

If one of the spawned functions throws an exception, it will be thrown
when iterating over the results, or when the with block ends.

When the scope of with block changes, the main thread waits until all
spawned functions have completed within the given timeout. On timeout,
all pending threads/processes are issued shutdown command.
"""

import logging
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timedelta
from time import sleep
from typing import Callable, Dict, Iterable, List, Optional

from utility.log import clear_log_context, get_log_context, set_log_context

logger = logging.getLogger(__name__)

# Default worker count for the thread pool. ThreadPoolExecutor's own
# default (min(32, cpu_count + 4)) couples the suite's concurrency to the
# runner's CPU count: the same suite paced differently per agent, and the
# call sites without an explicit bound ran 12-wide on an 8-vCPU agent no
# matter how I/O-bound their tasks were. A fixed default decouples worker
# concurrency from the host. Call sites needing a different width still
# pass max_workers explicitly (provisioning, cleanup, install_prereq: 50).
DEFAULT_MAX_WORKERS = 25


def _run_with_log_context(fun, context, *args, **kwargs):
    """Run fun with the submitter's log context restored on this thread.

    Worker threads are reused across tasks, so the context is cleared when
    the task ends -- successful or not -- to keep it from leaking onto the
    next task's records.
    """
    if context:
        set_log_context(**context)
    try:
        return fun(*args, **kwargs)
    finally:
        clear_log_context()


class parallel:
    """This class is a context manager for concurrent method execution."""

    def __init__(
        self,
        thread_pool=True,
        timeout=None,
        shutdown_cancel_pending=False,
        max_workers=None,
    ):
        """Object initialization method.

        Args:
            thread_pool (bool)          Whether to use threads or processes.
            timeout (int | float)       Maximum allowed time.
            shutdown_cancel_pending (bool) If enabled, it would cancel pending tasks.
            max_workers (int)           Worker count. Unspecified thread pools
                                        use DEFAULT_MAX_WORKERS instead of the
                                        executor's CPU-count-derived default;
                                        process pools keep the executor
                                        default (one per CPU).
        """
        if thread_pool:
            if max_workers is None:
                max_workers = DEFAULT_MAX_WORKERS
            self._executor = ThreadPoolExecutor(max_workers=max_workers)
        else:
            self._executor = ProcessPoolExecutor(max_workers=max_workers)
        self._thread_pool = thread_pool
        self._timeout = timeout
        self._cancel_pending = shutdown_cancel_pending
        self._futures = list()
        self._results = list()
        self._iter_index = 0

    @property
    def count(self):
        return len(self._futures)

    @property
    def results(self):
        return self._results

    def spawn(self, fun, *args, **kwargs):
        """Triggers the first class method.

        On the thread pool, the submitting thread's log context is captured
        and restored on the worker thread, so records emitted by the task
        carry the same concurrency tags as the submitter's. (Process pools
        cannot run the context wrapper, so it is skipped there.)

        Args:
            func:       Function to be executed.
            args:       A list of variables to be passed to the function.
            kwargs      A dictionary of named variables.

        Returns:
            None
        """
        if self._thread_pool:
            _future = self._executor.submit(
                _run_with_log_context, fun, get_log_context(), *args, **kwargs
            )
        else:
            _future = self._executor.submit(fun, *args, **kwargs)
        self._futures.append(_future)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, trackback):
        _not_done = self._futures[:]
        _end_time = datetime.now() + timedelta(
            seconds=self._timeout if self._timeout else 3600
        )

        # Wait for all futures to complete within the given time or 1 hour.
        while datetime.now() < _end_time:
            # if the list is empty break
            if len(_not_done) == 0:
                break

            sleep(2.0)
            # Iterate over a copy: removing from the list while iterating it
            # skips every other completed future, dragging the poll loop out
            # to O(log n) sleep(2) passes and adding tens of seconds on large
            # fleets.
            for _f in _not_done[:]:
                if _f.done():
                    _not_done.remove(_f)

        # Graceful shutdown of running threads
        if _not_done:
            self._executor.shutdown(wait=False, cancel_futures=self._cancel_pending)

        if exc_value is not None:
            logger.exception(trackback)
            return False

        # Check for any exceptions and raise
        # At this point, all threads/processes should have completed or cancelled
        try:
            for _f in self._futures:
                self._results.append(_f.result())
        except Exception:
            logger.exception("Encountered an exception during parallel execution.")
            raise

        return True

    def __iter__(self):
        return self

    def __next__(self):
        if self.count == 0 or self._iter_index == self.count:
            self._iter_index = 0  # reset the counter
            raise StopIteration()

        try:
            # Keeping timeout consistent when called within the context
            _timeout = self._timeout if self._timeout else 3600
            out = self._futures[self._iter_index].result(timeout=_timeout)
        except Exception as e:
            logger.exception(e)
            out = e

        self._iter_index += 1
        return out


def parallel_for_nodes(
    nodes: Iterable,
    func: Callable,
    config: Optional[Dict] = None,
    timeout: int = 86400,
) -> List:
    """
    Run ``func(node)`` for every node concurrently on a bounded worker pool.

    The per-node work in the bootstrap path (repo setup, package install, key
    distribution) was historically serialized over SSH which dominates the
    wall-clock on large fleets. This helper fans the work out while keeping
    the pool bounded.

    The pacing knobs are set via ``--custom-config`` (run.py maps them into
    the test config):
      parallel_spawn_interval=<secs>  delay before each node submission
                                      (default 0 -- pacing disabled)
      parallel_max_worker=<n>         worker pool width
                                      (default ceph.parallel.DEFAULT_MAX_WORKERS)

    Args:
        nodes (Iterable): nodes to run the function on
        func (Callable):  per-node callable invoked as ``func(node)``
        config (Dict):    test data configuration holding the pacing knobs
        timeout (Int):    maximum seconds to wait for all nodes (default 86400)

    Returns:
        List of per-node results in submission order (List)
    """
    config = config or {}
    spawn_interval = float(config.get("parallel_spawn_interval") or 0)
    max_workers = int(config.get("parallel_max_worker", DEFAULT_MAX_WORKERS))

    with parallel(max_workers=max_workers, timeout=timeout) as p:
        for index, node in enumerate(nodes):
            if index and spawn_interval:
                sleep(spawn_interval)
            p.spawn(func, node)

    return p.results
