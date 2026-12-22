import json

from ceph.waiter import WaitUntil
from cli.cephadm.cephadm import CephAdm


class LabelNoScheduleError(Exception):
    pass


def run(ceph_cluster, **kw):
    """verify "__no_schedule" label
    Args:
        **kw: Key/value pairs of configuration information to be used in the test.
    """
    installer_node = ceph_cluster.get_nodes(role="installer")
    config = kw.get("config")
    # node = ceph_cluster.get_nodes()[1]
    # daemon_type, node_name, label = "osd", node.hostname, "_no_schedule"
    daemon_type, label = "osd", "_no_schedule"

    for node in config.get("nodes"):
        node_name = ceph_cluster.get_nodes()[int(node[-1]) - 1].hostname
        exp_out = f"Added label _no_schedule to host {node_name}"
        # Adding "__no_schedule" label and checking daemons to node.
        result = CephAdm(installer_node).ceph.orch.label.add(node_name, label)
        result = list(result.values())[0][0].strip()
        if exp_out != result:
            raise LabelNoScheduleError("Failed to add _no_schedule label to node")

        # Verfiy label added to host
        timeout, interval = 300, 6
        for w in WaitUntil(timeout=timeout, interval=interval):
            try:
                result = CephAdm(installer_node).ceph.orch.host.ls(
                    format="json", host_pattern=node_name
                )
                host_data = json.loads(list(result.values())[0][0])
                labels = host_data[0].get("labels", [])

                if label in labels:
                    break
            except (IndexError, KeyError, json.JSONDecodeError):
                # Orchestrator state not updated yet, retry
                pass

        if w.expired:
            raise LabelNoScheduleError(
                f"Failed to verify '{label}' label on node {node_name}"
            )

        # Checking all the deamons in node.
        timeout, interval = 1200, 5
        for w in WaitUntil(timeout=timeout, interval=interval):
            try:
                result = CephAdm(installer_node).ceph.orch.ps(
                    hostname=node_name, format="json"
                )
                output = result[installer_node[0].hostname][0]

                if not output or not output.strip():
                    continue
                all_running_daemons = json.loads(output)
                if all(
                    data.get("daemon_type") == daemon_type
                    for data in all_running_daemons
                ):
                    break
            except (IndexError, KeyError, json.JSONDecodeError):
                continue
        if w.expired:
            raise LabelNoScheduleError(f"Daemons check failed on node {node_name}")
    return 0
