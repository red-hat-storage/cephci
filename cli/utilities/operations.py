import json

from ceph.waiter import WaitUntil
from cli.ceph.ceph import Ceph
from cli.exceptions import UnexpectedStateError
from utility.log import Log

log = Log(__name__)


def wait_for_cluster_health(node, status, timeout=300, interval=20):
    """Checks if cluster health is in expected status

    Args:
        timeout (int): Timeout duration in seconds
        interval (int): Interval duration in seconds
        node (ceph): Node to execute the cmd
        status (str): Expected status, e.g. HEALTH_OK/HEALTH_WARN

    Returns (bool): Based on expected v/s actual status
    """
    for w in WaitUntil(timeout=timeout, interval=interval):
        _status = Ceph(node).health()
        log.info(f"Cluster status is {_status}")
        if status in _status:
            log.info(f"Cluster status is in expected state {status}")
            return True
    if w.expired:
        log.error(f"Cluster is not in {status} state even after {timeout} secs")
        return False


def wait_for_osd_daemon_state(client, id, state):
    """Wait for OSD daemon state

    Args:
        client (CephNode): Ceph node object
        id (str): OSD daemon id
        state (str): Expected daemon state
    """
    timeout, interval = 300, 20
    for w in WaitUntil(timeout=timeout, interval=interval):
        # Get osd tree and check whether the deleted osd is present or not
        tree = Ceph(client).osd.tree(states=state, format="json")
        for daemon in json.loads(tree).get("nodes"):
            _id = daemon.get("id")
            _state = daemon.get("status")
            if str(_id) == str(id) and _state == state:
                log.info(f"OSD 'osd.{_id}' is in '{_state}' state")
                return True

        log.info(f"OSD 'osd.{id}' is not in '{state}' state. Retrying")

    if w.expired:
        raise UnexpectedStateError(
            f"Failed to get OSD 'osd.{id}' in '{state}' state within {timeout} sec"
        )


def wait_for_ceph_orch_daemon(
    client,
    daemon_type,
    daemon_id,
    expected_status=None,
    timeout=300,
    interval=10,
):
    """Wait until a daemon is visible in the orchestrator daemon inventory.

    The orchestrator can briefly return an empty result for a newly deployed daemon,
    even after the daemon is present in the OSD map.  cephadm-ansible queries this
    inventory before changing a daemon state, so invoking it during that window makes
    the module fail before it can perform the requested operation.

    Args:
        client (CephNode): Node from which to query the orchestrator.
        daemon_type (str): Daemon type, for example ``osd``.
        daemon_id (str): Daemon identifier, for example ``1``.
        expected_status (int): Optional orchestrator status, where ``1`` is running
            and ``0`` is stopped. This matches the status values consumed by the
            cephadm-ansible ``ceph_orch_daemon`` module.
        timeout (int): Maximum number of seconds to wait.
        interval (int): Number of seconds between attempts.

    Returns:
        dict: The matching daemon record.

    Raises:
        UnexpectedStateError: If the daemon is not visible before the timeout.
    """
    daemon_name = f"{daemon_type}.{daemon_id}"
    for w in WaitUntil(timeout=timeout, interval=interval):
        output = Ceph(client).orch.ps(
            daemon_type=daemon_type,
            daemon_id=daemon_id,
            format="json",
            refresh=True,
        )
        try:
            daemons = json.loads(output) if output else []
        except (TypeError, json.JSONDecodeError):
            daemons = []

        for daemon in daemons:
            status = daemon.get("status")
            if daemon.get("daemon_name") == daemon_name and (
                expected_status is None or status == expected_status
            ):
                log.info(
                    f"Daemon '{daemon_name}' is visible to the orchestrator "
                    f"with status '{status}' "
                    f"(status_desc='{daemon.get('status_desc')}')"
                )
                return daemon

        expectation = (
            "be visible"
            if expected_status is None
            else f"report status '{expected_status}'"
        )
        log.info(f"Waiting for daemon '{daemon_name}' to {expectation}. Retrying")

    if w.expired:
        expectation = (
            "visible to the orchestrator"
            if expected_status is None
            else f"in orchestrator status '{expected_status}'"
        )
        raise UnexpectedStateError(
            f"Daemon '{daemon_name}' was not {expectation} within {timeout} sec"
        )
