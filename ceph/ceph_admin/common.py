"""Contains common functions that can used across the module."""

from time import sleep
from typing import Callable, Dict, Iterable, List, Optional

from ceph.parallel import DEFAULT_MAX_WORKERS, parallel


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


def config_dict_to_string(data: Dict) -> str:
    """
    Convert the provided data to a string of optional arguments.

    Args:
        data (Dict):   Key/value pairs that are CLI optional arguments

    Return:
        string instead of the a data dict (Str)
    """
    rtn = ""
    for key, value in data.items():
        if isinstance(value, bool) and value is False:
            continue

        rtn += f" -{key}" if len(key) == 1 else f" --{key}"

        if not isinstance(value, bool):
            rtn += f" {value}"

    return rtn


def fetch_method(obj, method):
    """
    Fetch object attributes by name

    Args:
        obj (CephAdmin): class object
        method (Str): name of the method

    Returns:
        function (Func)
    """
    try:
        return getattr(obj, method)
    except AttributeError:
        raise NotImplementedError(f"{obj.__class__} has not implemented {method}")
