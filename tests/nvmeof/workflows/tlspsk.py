"""
TLS-PSK workflow utilities for NVMe-oF tests.

Implements every step from:
  https://www.ibm.com/docs/en/storage-ceph/9.9.1?topic=gateways-configuring-tls-psk-authentication-nvme

Full procedure (in order)
--------------------------

**Phase 1 — Deploy the NVMe-oF gateway service with TLS-PSK support**
  (NVMeService.deploy() sets the flags generate_nvmeof_spec already uses to
  create the RSA key and write enable_encryption into the orch spec)

**Phase 2 — Install and configure the TLS daemon on the initiator**

    dnf install ktls-utils -y

    # /etc/tlshd.conf:
    [authenticate]
    keyrings = .nvme

    systemctl enable --now tlshd

**Phase 3 — Generate and register the TLS key on the initiator**

    cat /etc/nvme/hostnqn                           # retrieve host NQN
    nvme gen-tls-key                                 # generate PSK → KEY_DATA
    modprobe nvme-tcp
    nvme check-tls-key --insert \\
        --hostnqn=HOST_NQN --subsysnqn=SUBSYSTEM_NQN \\
        --keydata=KEY_DATA --identity=0

**Phase 4 — Configure the NVMe-oF subsystem with secure listeners (gateway CLI)**

    ceph nvmeof subsystem add SUBSYSTEM_NQN --secure_listeners
    ceph nvmeof namespace add --nqn SUBSYSTEM_NQN ...
    ceph nvmeof listener add --nqn SUBSYSTEM_NQN --secure

**Phase 5 — Add host with PSK (gateway CLI)**

    ceph nvmeof host add --nqn SUBSYSTEM_NQN \\
        --host_nqn HOST_NQN --psk KEY_DATA

**Phase 6 — Connect from initiator**

    nvme connect --transport tcp --traddr GATEWAY_IP \\
        --trsvcid 4420 --nqn SUBSYSTEM_NQN --tls
"""

import json
import time

from ceph.ceph import CommandFailed
from utility.log import Log

LOG = Log(__name__)

# Default path for the RSA encryption key on gateway nodes (Phase 1 / orch spec)
DEFAULT_ENCRYPTION_KEY_PATH = "/root/encryption.key"

# TCP-level failures. These mean the listener is not accepting connections.
# They are not a TLS handshake or NVMe connect rejection.
_LISTENER_DOWN_MARKERS = (
    "connection refused",
    "failed to connect to remote host",
    "failed to connect to all addresses",
    "is going down",
    "no route to host",
    "network is unreachable",
)

# tlshd config block required on the initiator
TLSHD_CONF_BLOCK = "[authenticate]\nkeyrings = .nvme\n"


# ---------------------------------------------------------------------------
# Phase 2 — TLS daemon setup on initiator node
# ---------------------------------------------------------------------------


def setup_tlshd(initiator_node):
    """Install ktls-utils, configure tlshd, and enable the daemon.

    Runs the exact steps from the doc on *initiator_node*:

        dnf install ktls-utils -y
        # write [authenticate] / keyrings = .nvme to /etc/tlshd.conf
        systemctl enable --now tlshd

    Args:
        initiator_node: CephNode for the initiator (RHEL 9.7+).
    """
    LOG.info("setup_tlshd: Installing ktls-utils on %s", initiator_node.hostname)
    initiator_node.exec_command(cmd="dnf install ktls-utils -y", sudo=True)

    LOG.info("setup_tlshd: Configuring /etc/tlshd.conf on %s", initiator_node.hostname)
    # Preserve any existing sections; append/replace [authenticate] block
    initiator_node.exec_command(
        cmd=(
            "grep -q '\\[authenticate\\]' /etc/tlshd.conf 2>/dev/null || "
            "echo -e '[authenticate]\\nkeyrings = .nvme' >> /etc/tlshd.conf"
        ),
        sudo=True,
    )
    # Ensure keyrings = .nvme is set under [authenticate]
    initiator_node.exec_command(
        cmd=(
            'python3 -c "'
            "import configparser, os; "
            "c = configparser.ConfigParser(); "
            "c.read('/etc/tlshd.conf'); "
            "c.setdefault('authenticate', {})['keyrings'] = '.nvme'; "
            "open('/etc/tlshd.conf', 'w').write('\\n'.join("
            "  f'[{s}]' + '\\n' + '\\n'.join(f'{k} = {v}' for k,v in c[s].items())"
            '  for s in c.sections()))"'
        ),
        sudo=True,
    )

    LOG.info("setup_tlshd: Enabling tlshd on %s", initiator_node.hostname)
    initiator_node.exec_command(cmd="systemctl enable --now tlshd", sudo=True)
    LOG.info("setup_tlshd: tlshd enabled on %s", initiator_node.hostname)


# ---------------------------------------------------------------------------
# Phase 3 — Generate and register TLS PSK on initiator
# ---------------------------------------------------------------------------


def get_host_nqn(initiator_node):
    """Read (or generate) the host NQN on the initiator.

    Strategy:
      1. Try ``nvme show-hostnqn`` (RHEL 10+ preferred command).
      2. Fall back to ``cat /etc/nvme/hostnqn`` (RHEL 9 and earlier).
      3. If both return empty (hostnqn not yet generated), run
         ``nvme gen-hostnqn`` and persist it to ``/etc/nvme/hostnqn``
         so that both ``nvme show-hostnqn`` and the nvme-cli tools
         find a stable NQN on subsequent calls.

    Args:
        initiator_node: CephNode for the initiator.

    Returns:
        str: Host NQN string (e.g. ``nqn.2014-08.org.nvmexpress:uuid:...``).
    """
    # Step 1 — try nvme show-hostnqn (RHEL 10+)
    try:
        out, _ = initiator_node.exec_command(cmd="nvme show-hostnqn", sudo=True)
        hostnqn = out.strip()
        if hostnqn:
            LOG.info(
                "get_host_nqn (nvme show-hostnqn): %s → %s",
                initiator_node.hostname,
                hostnqn,
            )
            return hostnqn
    except Exception:
        pass

    # Step 2 — fall back to the flat file (RHEL 9 and earlier)
    try:
        out, _ = initiator_node.exec_command(cmd="cat /etc/nvme/hostnqn", sudo=True)
        hostnqn = out.strip()
        if hostnqn:
            LOG.info(
                "get_host_nqn (/etc/nvme/hostnqn): %s → %s",
                initiator_node.hostname,
                hostnqn,
            )
            return hostnqn
    except Exception:
        pass

    # Step 3 — hostnqn not yet generated; create one and persist it.
    # This happens on fresh RHEL 10 nodes where /etc/nvme/hostnqn does not
    # exist and nvme show-host-nqn returns empty until a hostnqn is written.
    LOG.info(
        "get_host_nqn: no hostnqn found on %s — generating with nvme gen-hostnqn",
        initiator_node.hostname,
    )
    initiator_node.exec_command(
        cmd="mkdir -p /etc/nvme && nvme gen-hostnqn > /etc/nvme/hostnqn",
        sudo=True,
    )
    out, _ = initiator_node.exec_command(cmd="cat /etc/nvme/hostnqn", sudo=True)
    hostnqn = out.strip()
    LOG.info(
        "get_host_nqn (generated): %s → %s",
        initiator_node.hostname,
        hostnqn,
    )
    return hostnqn


def generate_tls_key(initiator_node):
    """Run ``nvme gen-tls-key`` and return the generated key data string.

    Doc step::

        nvme gen-tls-key

    Args:
        initiator_node: CephNode for the initiator.

    Returns:
        str: The TLS key data string produced by nvme gen-tls-key.

    Raises:
        RuntimeError: If no key data can be parsed from the output.
    """
    LOG.info(
        "generate_tls_key: Running nvme gen-tls-key on %s", initiator_node.hostname
    )
    out, _ = initiator_node.exec_command(cmd="nvme gen-tls-key", sudo=True)
    # nvme gen-tls-key output format:
    # NVMeTLSkey-1:01:<base64data>:
    # or just the key on stdout depending on version
    key_data = out.strip()
    if not key_data:
        raise RuntimeError(
            f"generate_tls_key: nvme gen-tls-key produced no output on {initiator_node.hostname}"
        )
    LOG.info("generate_tls_key: key_data=%s", key_data[:40] + "...")
    return key_data


def load_nvme_tcp_module(initiator_node):
    """Load the nvme-tcp kernel module on the initiator.

    Doc step::

        modprobe nvme-tcp

    Args:
        initiator_node: CephNode for the initiator.
    """
    LOG.info("load_nvme_tcp_module: modprobe nvme-tcp on %s", initiator_node.hostname)
    initiator_node.exec_command(cmd="modprobe nvme-tcp", sudo=True)


def insert_tls_key(initiator_node, hostnqn, subsysnqn, key_data, identity=0):
    """Insert the TLS PSK into the kernel keyring via nvme check-tls-key.

    Doc step::

        nvme check-tls-key --insert \\
            --hostnqn=HOST_NQN --subsysnqn=SUBSYSTEM_NQN \\
            --keydata=KEY_DATA --identity=0

    Args:
        initiator_node: CephNode for the initiator.
        hostnqn (str): Host NQN (from /etc/nvme/hostnqn).
        subsysnqn (str): Subsystem NQN.
        key_data (str): Key data string from nvme gen-tls-key.
        identity (int): TLS identity (0 or 1). Doc uses 0.

    Returns:
        str: Output from nvme check-tls-key (may include key serial/description).
    """
    cmd = (
        f"nvme check-tls-key --insert "
        f"--hostnqn={hostnqn} "
        f"--subsysnqn={subsysnqn} "
        f"--keydata={key_data} "
        f"--identity={identity}"
    )
    LOG.info("insert_tls_key: %s on %s", cmd, initiator_node.hostname)
    out, _ = initiator_node.exec_command(cmd=cmd, sudo=True)
    LOG.info("insert_tls_key: result=%s", out.strip())
    return out.strip()


def setup_initiator_tls_psk(initiator_node, subsysnqn):
    """Run all Phase 2 + Phase 3 steps on the initiator for one subsystem.

    Convenience wrapper that runs the complete initiator-side TLS-PSK setup:
      1. Install and configure tlshd (Phase 2).
      2. Get host NQN.
      3. Generate TLS key (nvme gen-tls-key).
      4. Load nvme-tcp module.
      5. Insert key into kernel keyring (nvme check-tls-key --insert).

    Args:
        initiator_node: CephNode for the initiator.
        subsysnqn (str): Subsystem NQN to associate the key with.

    Returns:
        dict: {
            "hostnqn": str,
            "key_data": str,
        }
    """
    setup_tlshd(initiator_node)
    hostnqn = get_host_nqn(initiator_node)
    key_data = generate_tls_key(initiator_node)
    load_nvme_tcp_module(initiator_node)
    insert_tls_key(initiator_node, hostnqn, subsysnqn, key_data, identity=0)
    return {"hostnqn": hostnqn, "key_data": key_data}


# ---------------------------------------------------------------------------
# Phase 4 — Secure listener on gateway (via gateway entities / CLI)
# ---------------------------------------------------------------------------


# Peer CLI can return this before OMAP has the subsystem created on GW0.
_SUBSYSTEM_NOT_FOUND_MARKERS = (
    "can't find subsystem",
    "cannot find subsystem",
    "could not find subsystem",
)

# Wait for peer OMAP sync when listener add is aimed at a peer GW.
_LISTENER_SYNC_RETRIES = 18
_LISTENER_SYNC_INTERVAL_SEC = 5


def listener_already_present(exc):
    """True when listener add failed because a listener already exists.

    On Ceph >= 20.2.1, ``subsystem add --network_mask`` (optionally with
    ``--secure_listeners``) creates listeners for every GW address in the
    mask. A later manual ``listener add`` then fails with
    ``Subsystem already listens on address``, or with the mask/manual
    mutual-exclusion error — treat both as success.
    """
    err = str(exc).lower()
    if "already exists" in err or "already listens" in err:
        return True
    return "network mask configured" in err and "manual listeners" in err


def _subsystem_not_on_gateway(exc):
    """True when the CLI target has not yet learned the subsystem from peers."""
    err = str(exc).lower()
    return any(marker in err for marker in _SUBSYSTEM_NOT_FOUND_MARKERS)


def add_secure_listeners(cli_gateway, gateways, nqn, trsvcid):
    """Add a secure listener for every gateway via *cli_gateway*.

    Always route the CLI through the gateway that already has the subsystem
    (usually ``gateways[0]``). Aiming ``--server_address`` at a peer before
    OMAP sync finishes returns ``can't find subsystem`` — especially with
    ``state_update_notify=false``.
    """
    for target in gateways:
        add_secure_listener(
            cli_gateway,
            nqn,
            target.node.ip_address,
            trsvcid,
            target.node.hostname,
        )


def add_secure_listener(
    gateway,
    nqn,
    traddr,
    trsvcid,
    host_name,
    sync_retries=_LISTENER_SYNC_RETRIES,
    sync_interval=_LISTENER_SYNC_INTERVAL_SEC,
):
    """Add a TLS-secure listener to a subsystem.

    Idempotent: silently skips when a secure listener already exists at the
    same address:port (leftover OMAP or a prior successful add; see
    :func:`listener_already_present`). Raises if the clash is with an
    *insecure* listener — that indicates a YAML misconfiguration
    (``secure_listener: true`` missing from the subsystem block).

    Retries when the CLI target has not yet synced the subsystem from a peer
    (``can't find subsystem``). Prefer :func:`add_secure_listeners` so peer
    listeners are created through the primary gateway instead.

    Doc step::

        ceph nvmeof listener add --nqn SUBSYSTEM_NQN --secure

    Passes ``secure=True`` to the listener add CLI call.

    Args:
        gateway: NVMeGateway instance (has .listener attribute).
        nqn (str): Subsystem NQN.
        traddr (str): Gateway IP address.
        trsvcid (int|str): Listener port (default 4420).
        host_name (str): Gateway hostname.
        sync_retries (int): Attempts when the peer lacks the subsystem.
        sync_interval (int|float): Seconds between sync retries.
    """
    LOG.info(
        "add_secure_listener: nqn=%s traddr=%s trsvcid=%s secure=True",
        nqn,
        traddr,
        trsvcid,
    )
    last_exc = None
    for attempt in range(1, sync_retries + 1):
        try:
            gateway.listener.add(
                **{
                    "args": {
                        "subsystem": nqn,
                        "traddr": traddr,
                        "trsvcid": trsvcid,
                        "host-name": host_name,
                        "secure": True,
                    }
                }
            )
            return
        except Exception as exc:
            last_exc = exc
            err_str = str(exc)
            if listener_already_present(exc):
                LOG.info(
                    "add_secure_listener: listener %s:%s already present on %s — skipping",
                    traddr,
                    trsvcid,
                    nqn,
                )
                return
            if "clashes with the existing insecure listener" in err_str:
                raise RuntimeError(
                    f"add_secure_listener: INSECURE listener clash on {nqn} at "
                    f"{traddr}:{trsvcid}. Ensure 'secure_listener: true' is set in "
                    f"the subsystem config block so that "
                    f"'subsystem add --secure_listeners True' is used (not the "
                    f"default insecure add). Original error: {exc}"
                ) from exc
            if _subsystem_not_on_gateway(exc) and attempt < sync_retries:
                LOG.info(
                    "add_secure_listener: subsystem %s not yet on CLI target "
                    "(attempt %s/%s); waiting %ss for peer sync",
                    nqn,
                    attempt,
                    sync_retries,
                    sync_interval,
                )
                time.sleep(sync_interval)
                continue
            raise
    if last_exc:
        raise last_exc


def add_plain_listener(
    gateway,
    nqn,
    traddr,
    trsvcid,
    host_name,
    sync_retries=_LISTENER_SYNC_RETRIES,
    sync_interval=_LISTENER_SYNC_INTERVAL_SEC,
):
    """Add a plaintext listener, skipping if one already exists.

    Non-TLS suites on Ceph >= 20.2.1 often create listeners via
    ``subsystem add --network_mask``. Manual add then fails with the
    mask/manual mutual-exclusion error — treat that as already present.
    (TLS-PSK skips ``--network_mask`` and uses :func:`add_secure_listener`.)

    Retries on peer ``can't find subsystem`` the same way as
    :func:`add_secure_listener`.
    """
    LOG.info(
        "add_plain_listener: nqn=%s traddr=%s trsvcid=%s",
        nqn,
        traddr,
        trsvcid,
    )
    last_exc = None
    for attempt in range(1, sync_retries + 1):
        try:
            gateway.listener.add(
                **{
                    "args": {
                        "subsystem": nqn,
                        "traddr": traddr,
                        "trsvcid": trsvcid,
                        "host-name": host_name,
                    }
                }
            )
            return
        except Exception as exc:
            last_exc = exc
            if listener_already_present(exc):
                LOG.info(
                    "add_plain_listener: listener %s:%s already present on %s — skipping",
                    traddr,
                    trsvcid,
                    nqn,
                )
                return
            if _subsystem_not_on_gateway(exc) and attempt < sync_retries:
                LOG.info(
                    "add_plain_listener: subsystem %s not yet on CLI target "
                    "(attempt %s/%s); waiting %ss for peer sync",
                    nqn,
                    attempt,
                    sync_retries,
                    sync_interval,
                )
                time.sleep(sync_interval)
                continue
            raise
    if last_exc:
        raise last_exc


# ---------------------------------------------------------------------------
# Phase 5 — Add host with PSK on gateway CLI
# ---------------------------------------------------------------------------


def host_psk_args(nqn, hostnqn, key_data, dhchap_key=None):
    """Build ``host add`` arguments for a TLS-PSK host.

    A subsystem that already has a DH-HMAC-CHAP key rejects a host that does
    not have one. ``dhchap_key`` is that host key, passed as ``--dhchap-key``
    next to ``--psk``.
    """
    args = {"subsystem": nqn, "host": hostnqn, "psk": key_data}
    if dhchap_key:
        args["dhchap-key"] = dhchap_key
    return args


def add_host_with_psk(gateway, nqn, hostnqn, key_data, dhchap_key=None):
    """Register an initiator host with its TLS PSK on the gateway.

    Idempotent: if the host is already registered (EINVAL: Host is already added),
    the existing entry is deleted first then re-added with the new PSK.  This
    handles the case where a previous test run's cleanup failed and left stale
    OMAP state, or where the caller simply wants to update the PSK.

    When the subsystem has a DH-HMAC-CHAP key, pass the host's own key as
    ``dhchap_key``. The gateway rejects a PSK-only host in that case.

    Doc step::

        ceph nvmeof host add --nqn SUBSYSTEM_NQN \\
            --host_nqn HOST_NQN --psk TLS_PSK_KEY

    Args:
        gateway: NVMeGateway instance (has .host attribute).
        nqn (str): Subsystem NQN.
        hostnqn (str): Initiator host NQN.
        key_data (str): TLS PSK key data from nvme gen-tls-key.
        dhchap_key (str|None): Host DH-HMAC-CHAP key, required when the
            subsystem has a DHCHAP key.
    """
    LOG.info("add_host_with_psk: subsystem=%s host_nqn=%s psk=<key_data>", nqn, hostnqn)
    args = host_psk_args(nqn, hostnqn, key_data, dhchap_key)
    try:
        gateway.host.add(**{"args": args})
    except Exception as exc:
        err_str = str(exc)
        if "Host is already added" in err_str or "already added" in err_str.lower():
            LOG.warning(
                "add_host_with_psk: host %s already exists on %s — "
                "deleting stale entry and re-adding with new PSK (leftover from prior run?)",
                hostnqn,
                nqn,
            )
            # force=True: host may be in a namespace grant / netmask (TS-12),
            # which rejects a plain host del.
            gateway.host.delete(
                **{
                    "args": {
                        "subsystem": nqn,
                        "host": hostnqn,
                        "force": True,
                    }
                }
            )
            gateway.host.add(**{"args": args})
            LOG.info(
                "add_host_with_psk: re-added host %s on %s with fresh PSK", hostnqn, nqn
            )
        else:
            raise


def _gateway_label(gateway):
    """Hostname for logs; fall back to the listener IP."""
    node = getattr(gateway, "node", None)
    if node is None:
        return str(gateway)
    return getattr(node, "hostname", None) or getattr(node, "ip_address", str(gateway))


def _peer_gateways(primary, gateways):
    """Gateways other than *primary* (matched by listener IP)."""
    primary_ip = getattr(getattr(primary, "node", None), "ip_address", None)
    peers = []
    for gw in gateways or []:
        if gw is primary:
            continue
        gw_ip = getattr(getattr(gw, "node", None), "ip_address", None)
        if primary_ip and gw_ip and gw_ip == primary_ip:
            continue
        peers.append(gw)
    return peers


def gateway_has_subsystem(gateway, nqn):
    """Return True when *gateway*'s SPDK/CLI view lists subsystem *nqn*."""
    try:
        out, _ = gateway.subsystem.list(**{"base_cmd_args": {"format": "json"}})
        data = json.loads(out) if out else {}
        return any(sub.get("nqn") == nqn for sub in data.get("subsystems", []))
    except Exception as exc:
        LOG.debug(
            "gateway_has_subsystem: %s nqn=%s failed: %s",
            _gateway_label(gateway),
            nqn,
            exc,
        )
        return False


def gateway_has_host(gateway, nqn, hostnqn):
    """Return True when *gateway*'s host list includes *hostnqn* on *nqn*.

    ``host list`` reflects the SPDK-side host (and its PSK keyring entry), not
    merely the OMAP local cache. That distinction matters with
    ``state_update_notify=false``: a bulk OMAP catch-up can absorb a ``host_``
    key into local state without ever calling ``add_host`` / ``Added PSK``.
    """
    try:
        out, _ = gateway.host.list(
            **{
                "base_cmd_args": {"format": "json"},
                "args": {"subsystem": nqn},
            }
        )
        data = json.loads(out) if out else {}
        return any(host.get("nqn") == hostnqn for host in data.get("hosts", []))
    except Exception as exc:
        LOG.debug(
            "gateway_has_host: %s nqn=%s host=%s failed: %s",
            _gateway_label(gateway),
            nqn,
            hostnqn,
            exc,
        )
        return False


def wait_for_subsystem_on_gateways(gateways, nqn, timeout=150, interval=5):
    """Block until every gateway lists *nqn* (OMAP peer catch-up).

    Raises:
        AssertionError: A gateway still lacks the subsystem after *timeout*.
    """
    pending = list(gateways or [])
    if not pending:
        return
    deadline = time.monotonic() + timeout
    while pending:
        still = [gw for gw in pending if not gateway_has_subsystem(gw, nqn)]
        if not still:
            LOG.info(
                "wait_for_subsystem_on_gateways: all gateways have %s",
                nqn,
            )
            return
        if time.monotonic() >= deadline:
            missing = [_gateway_label(gw) for gw in still]
            raise AssertionError(
                f"Gateways still missing subsystem {nqn} after {timeout}s: {missing}"
            )
        LOG.info(
            "wait_for_subsystem_on_gateways: waiting on %s for %s",
            [_gateway_label(gw) for gw in still],
            nqn,
        )
        pending = still
        time.sleep(interval)


def wait_for_host_on_gateways(gateways, nqn, hostnqn, timeout=150, interval=5):
    """Block until every gateway's host list includes *hostnqn* on *nqn*.

    Returns:
        list: Gateways still missing the host (empty on success).
    """
    pending = list(gateways or [])
    if not pending:
        return []
    deadline = time.monotonic() + timeout
    while pending:
        still = [gw for gw in pending if not gateway_has_host(gw, nqn, hostnqn)]
        if not still:
            LOG.info(
                "wait_for_host_on_gateways: all gateways have host %s on %s",
                hostnqn,
                nqn,
            )
            return []
        if time.monotonic() >= deadline:
            return still
        LOG.info(
            "wait_for_host_on_gateways: waiting on %s for host %s on %s",
            [_gateway_label(gw) for gw in still],
            hostnqn,
            nqn,
        )
        pending = still
        time.sleep(interval)
    return pending


def _force_readd_host_with_psk(gateway, nqn, hostnqn, key_data, dhchap_key=None):
    """Delete then re-add the host so peers see a fresh OMAP host delta."""
    LOG.warning(
        "force re-add host %s on %s — peer SPDK never installed the PSK "
        "(bulk OMAP catch-up under state_update_notify=false)",
        hostnqn,
        nqn,
    )
    try:
        gateway.host.delete(
            **{
                "args": {
                    "subsystem": nqn,
                    "host": hostnqn,
                    "force": True,
                }
            }
        )
    except Exception as exc:
        LOG.warning(
            "force re-add: host delete on %s returned %s — continuing with add",
            nqn,
            exc,
        )
    time.sleep(2)
    add_host_with_psk(gateway, nqn, hostnqn, key_data, dhchap_key=dhchap_key)


def ensure_host_psk_replicated(
    primary,
    gateways,
    nqn,
    hostnqn,
    key_data,
    dhchap_key=None,
    sync_timeout=150,
    interval=5,
):
    """Add host+PSK on *primary* only after peers already have the subsystem.

    With ``state_update_notify=false``, a peer that catches up a large OMAP
    delta (subsystem + NS + listeners + host in one poll) can
    ``local.reset`` the ``host_`` key into its cache without ever running
    ``add_host`` / ``Added PSK`` (HLZ9QV: peer update 7→16). Later
    ``update-trigger`` versions are no-ops, so ``nvme connect --tls`` to that
    peer fails with ``Could not find PSK for identity`` for the whole retry
    budget.

    Waiting until peers already list the subsystem makes the host write a
    small incremental OMAP update. After add, ``host list`` on each peer is
    checked (SPDK view). If a peer still lacks the host, force delete+add on
    *primary* once so a fresh host delta is published.

    Mid-test rotations that must keep the OMAP keep_connections race intact
    should keep calling :func:`add_host_with_psk` on a single gateway instead.

    Args:
        primary: Gateway that receives ``host add`` (usually gateways[0]).
        gateways (list): All gateways in the group (primary + peers).
        nqn (str): Subsystem NQN.
        hostnqn (str): Initiator host NQN.
        key_data (str): TLS PSK from nvme gen-tls-key.
        dhchap_key (str|None): Host DHCHAP key when the subsystem has one.
        sync_timeout (int): Seconds to wait for subsystem / host on peers.
        interval (int): Poll interval in seconds.
    """
    peers = _peer_gateways(primary, gateways)
    # Include primary so we do not host-add before its own CLI sees the NQN.
    wait_for_subsystem_on_gateways(
        list(gateways or [primary]),
        nqn,
        timeout=sync_timeout,
        interval=interval,
    )
    add_host_with_psk(primary, nqn, hostnqn, key_data, dhchap_key=dhchap_key)
    if not peers:
        return

    missing = wait_for_host_on_gateways(
        peers, nqn, hostnqn, timeout=sync_timeout, interval=interval
    )
    if not missing:
        return

    LOG.warning(
        "ensure_host_psk_replicated: peers %s still missing host %s on %s "
        "after %ss — forcing primary host delete+add",
        [_gateway_label(gw) for gw in missing],
        hostnqn,
        nqn,
        sync_timeout,
    )
    _force_readd_host_with_psk(primary, nqn, hostnqn, key_data, dhchap_key=dhchap_key)
    missing = wait_for_host_on_gateways(
        peers, nqn, hostnqn, timeout=sync_timeout, interval=interval
    )
    if missing:
        raise AssertionError(
            "Peers still missing host PSK after force re-add: "
            f"{[_gateway_label(gw) for gw in missing]} (nqn={nqn}, host={hostnqn})"
        )


# ---------------------------------------------------------------------------
# Phase 6 — Connect from initiator with --tls
# ---------------------------------------------------------------------------


def psk_peer_sync_timeout(config):
    """Seconds to wait for a peer GW to learn a host PSK from OMAP.

    With ``state_update_notify=false``, a ``host add`` that lands just after a
    poll can leave peers without the key for nearly two full
    ``state_update_interval_sec`` windows. Suite YAML may override via
    ``peer_sync_wait_sec``.

    Args:
        config (dict): Suite / test config.

    Returns:
        int: Retry budget for ``connect_with_tls_until`` /
        :func:`ensure_host_psk_replicated`.
    """
    interval = int(config.get("state_update_interval_sec", 30))
    default = (2 * interval) + 30
    return int(config.get("peer_sync_wait_sec", default))


def nvme_connect_command(
    traddr,
    trsvcid,
    nqn,
    tls=False,
    dhchap_secret=None,
    keep_alive_tmo=None,
    ctrl_loss_tmo=None,
    reconnect_delay=None,
    hostnqn=None,
    duplicate_connect=False,
):
    """Build one ``nvme connect`` command.

    TLS-PSK and the DHCHAP stacking cases share this string. Callers add
    ``--tls`` and ``--dhchap-secret`` only when that case needs them.
    ``hostnqn`` presents a specific host identity; omit it to use the
    initiator's own ``/etc/nvme/hostnqn``.
    ``duplicate_connect`` is required when adding another path to an NQN that
    already has a live controller (multi-listener / ANA setups).
    """
    cmd = (
        f"nvme connect --transport tcp "
        f"--traddr {traddr} --trsvcid {trsvcid} "
        f"--nqn {nqn}"
    )
    if hostnqn:
        cmd += f" --hostnqn {hostnqn}"
    if tls:
        cmd += " --tls"
    if dhchap_secret:
        cmd += f" --dhchap-secret {dhchap_secret}"
    if keep_alive_tmo is not None:
        cmd += f" --keep-alive-tmo {keep_alive_tmo}"
    if ctrl_loss_tmo is not None:
        cmd += f" --ctrl-loss-tmo {ctrl_loss_tmo}"
    if reconnect_delay is not None:
        cmd += f" --reconnect-delay {reconnect_delay}"
    if duplicate_connect:
        cmd += " --duplicate-connect"
    return cmd


def connect_with_tls(
    initiator_node,
    traddr,
    trsvcid,
    nqn,
    expect_failure=False,
    keep_alive_tmo=None,
    ctrl_loss_tmo=None,
    reconnect_delay=None,
    dhchap_secret=None,
    tls=True,
    hostnqn=None,
    duplicate_connect=False,
):
    """Connect to the NVMe-oF target using TLS.

    Doc step::

        nvme connect --transport tcp --traddr GATEWAY_IP \\
            --trsvcid 4420 --nqn SUBSYSTEM_NQN --tls

    Args:
        initiator_node: CephNode for the initiator.
        traddr (str): Gateway IP address.
        trsvcid (int|str): Listener port.
        nqn (str): Subsystem NQN.
        expect_failure (bool): When True, assert that the connect fails.
        keep_alive_tmo (int|None): ``--keep-alive-tmo`` value in seconds.
            When set, overrides the kernel NVMe driver default (~5 s) so the
            controller is not declared lost prematurely during a PSK rotation
            window.  Pass ``None`` (default) to omit the flag entirely.
        ctrl_loss_tmo (int|None): ``--ctrl-loss-tmo`` value in seconds.
            Controls how long the kernel driver keeps retrying before deleting
            the controller.  Use ``-1`` for infinite.  Pass ``None`` (default)
            to omit the flag.
        reconnect_delay (int|None): ``--reconnect-delay`` value in seconds.
            How frequently the driver retries within the ``ctrl_loss_tmo``
            window.  Pass ``None`` (default) to omit the flag.
        dhchap_secret (str|None): Host DH-HMAC-CHAP secret for ``--dhchap-secret``.
        tls (bool): Include ``--tls``. The DHCHAP-only negative leaves this false.
        hostnqn (str|None): Host NQN to present as ``--hostnqn``. None uses the
            initiator's own host NQN.
        duplicate_connect (bool): Pass ``--duplicate-connect`` so a second path
            to an already-connected NQN is accepted.

    Returns:
        tuple: (stdout, stderr) on success; (None, str(exc)) on expected failure.

    Raises:
        AssertionError: If outcome does not match expect_failure.
    """
    cmd = nvme_connect_command(
        traddr,
        trsvcid,
        nqn,
        tls=tls,
        dhchap_secret=dhchap_secret,
        keep_alive_tmo=keep_alive_tmo,
        ctrl_loss_tmo=ctrl_loss_tmo,
        reconnect_delay=reconnect_delay,
        hostnqn=hostnqn,
        duplicate_connect=duplicate_connect,
    )
    LOG.info("connect_with_tls: %s (expect_failure=%s)", cmd, expect_failure)
    try:
        out, err = initiator_node.exec_command(cmd=cmd, sudo=True)
        if expect_failure:
            raise AssertionError(
                f"Expected TLS connect to {nqn} to fail, but it succeeded. "
                f"stdout={out!r} stderr={err!r}"
            )
        LOG.info("connect_with_tls: succeeded")
        return out, err
    except CommandFailed as exc:
        if not expect_failure:
            raise AssertionError(
                f"Expected TLS connect to {nqn} to succeed but got CommandFailed: {exc}"
            ) from exc
        LOG.info("connect_with_tls: correctly refused (expected): %s", exc)
        return None, str(exc)


def connect_error_is_stale_psk(exc):
    """Return True when a connect failed because the peer has an old host PSK.

    A gateway that just received ``host add`` applies the new key at once.
    The other gateways copy it from OMAP on ``state_update_interval_sec``.
    Until then ``nvme connect --tls`` fails with ``failed to write to
    nvme-fabrics device``. A closed listener is a different failure and must
    not be retried as key replication.

    Args:
        exc: Exception or message from ``nvme connect``.
    """
    if connect_failure_is_listener_down(exc):
        return False
    return "failed to write to nvme-fabrics" in str(exc).lower()


def connect_with_tls_until(
    initiator_node,
    traddr,
    trsvcid,
    nqn,
    timeout,
    interval=5,
    **connect_kwargs,
):
    """Retry ``nvme connect --tls`` until the peer gateway has the new host PSK.

    Args:
        initiator_node: CephNode for the initiator.
        traddr (str): Gateway IP address.
        trsvcid (int|str): Listener port.
        nqn (str): Subsystem NQN.
        timeout (int): Seconds to keep retrying a stale-PSK refusal.
        interval (int): Seconds between attempts.
        connect_kwargs: Forwarded to ``connect_with_tls``.

    Returns:
        tuple: (stdout, stderr) from the successful connect.

    Raises:
        AssertionError: The connect failed for another reason, or the stale-PSK
            refusal lasted through ``timeout``.
    """
    deadline = time.monotonic() + timeout
    while True:
        try:
            return connect_with_tls(
                initiator_node, traddr, trsvcid, nqn, **connect_kwargs
            )
        except AssertionError as exc:
            if not connect_error_is_stale_psk(exc) or time.monotonic() >= deadline:
                raise
            LOG.info(
                "connect_with_tls: %s still has the previous host PSK, "
                "retrying for up to %ss",
                traddr,
                timeout,
            )
            time.sleep(interval)


def connect_tls_listeners(
    initiator_node,
    addrs,
    trsvcid,
    nqn,
    timeout,
    **connect_kwargs,
):
    """Connect ``--tls`` to every listener, with multipath-safe extras.

    The first address is connected normally (it is usually the GW that just
    took ``host add`` and already has the PSK). Later addresses use
    ``--duplicate-connect`` so the kernel accepts another path to the same
    NQN, and ``connect_with_tls_until`` so peers that still lack the OMAP-
    replicated host PSK are retried.

    Args:
        initiator_node: CephNode for the initiator.
        addrs (list): Gateway listener IP addresses.
        trsvcid (int|str): Listener port.
        nqn (str): Subsystem NQN.
        timeout (int): Peer PSK sync retry budget in seconds.
        connect_kwargs: Forwarded to ``connect_with_tls`` /
            ``connect_with_tls_until`` (for example ``hostnqn``).
    """
    for index, addr in enumerate(addrs):
        kwargs = dict(connect_kwargs)
        if index > 0:
            kwargs["duplicate_connect"] = True
        if timeout:
            connect_with_tls_until(
                initiator_node,
                addr,
                trsvcid,
                nqn,
                timeout=timeout,
                **kwargs,
            )
        else:
            connect_with_tls(
                initiator_node,
                addr,
                trsvcid,
                nqn,
                expect_failure=False,
                **kwargs,
            )


def nvmeof_daemons_serving(daemons):
    """Return True when every daemon is running and was not user-stopped.

    ``ceph orch daemon stop`` sets ``user_stopped`` and leaves the daemon
    stopped. A restart is only complete when every daemon is ``running``
    and ``user_stopped`` is false.

    Args:
        daemons (list): ``ceph orch ps --format json`` entries.

    Returns:
        bool
    """
    if not daemons:
        return False
    return all(
        d.get("status_desc") == "running" and not d.get("user_stopped") for d in daemons
    )


def nvmeof_daemons_restarted(before, after):
    """Return True when *after* is a new serving generation versus *before*.

    ``ceph orch daemon restart`` and ``ceph orch redeploy`` are asynchronous.
    The first ``orch ps`` after the command can still show the previous
    process as running. A restart counts only when every daemon is serving
    and the daemon name or ``started`` timestamp has changed.

    Args:
        before (list): ``ceph orch ps`` entries taken before the restart.
        after (list): Current ``ceph orch ps`` entries.

    Returns:
        bool
    """
    if not nvmeof_daemons_serving(after):
        return False
    before_started = {
        daemon.get("daemon_name"): daemon.get("started") for daemon in before or []
    }
    after_started = {
        daemon.get("daemon_name"): daemon.get("started") for daemon in after
    }
    return before_started != after_started


def all_daemons_restarted(before, after):
    """Return True when every daemon in *before* has a new serving generation.

    A full service redeploy restarts every gateway. ``nvmeof_daemons_restarted``
    passes as soon as any one ``started`` value changes, so use this stricter
    check when every daemon must be replaced.

    Args:
        before (list): ``ceph orch ps`` entries taken before the redeploy.
        after (list): Current ``ceph orch ps`` entries.

    Returns:
        bool
    """
    if not nvmeof_daemons_serving(after):
        return False
    after_started = {
        daemon.get("daemon_name"): daemon.get("started") for daemon in after
    }
    return all(
        daemon.get("daemon_name") in after_started
        and after_started[daemon.get("daemon_name")] != daemon.get("started")
        for daemon in before or []
    )


def connect_failure_is_listener_down(exc):
    """Return True when *exc* is a closed port, not an NVMe/TLS rejection.

    Args:
        exc: Exception or message from ``nvme connect``.
    """
    text = str(exc).lower()
    return any(marker in text for marker in _LISTENER_DOWN_MARKERS)


def assert_plain_connect_refused(initiator_node, traddr, trsvcid, nqn, context=""):
    """Assert a plain ``nvme connect`` (no ``--tls``) is refused by TLS.

    A successful connect means TLS enforcement is gone. ``connection refused``
    and the other listener-down markers mean the gateway port is not up; that
    is a test error, not evidence that TLS is enforced.

    Args:
        initiator_node: CephNode for the initiator.
        traddr (str): Gateway IP address.
        trsvcid (int|str): Listener port.
        nqn (str): Subsystem NQN.
        context (str): Short label included in assertion messages.

    Raises:
        AssertionError: Connect succeeded, or failed because the listener is down.
    """
    label = f"{context}: " if context else ""
    cmd = nvme_connect_command(traddr, trsvcid, nqn)
    LOG.info("%splain connect (no --tls) must be refused: %s", label, cmd)
    try:
        initiator_node.exec_command(cmd=cmd, sudo=True)
    except CommandFailed as exc:
        err = str(exc).lower()
        # Still attached via --tls: a second connect reports "already connected"
        # and is not evidence that a plain session was refused (D5A1N4 HA).
        if "already connected" in err or "already exist" in err:
            raise AssertionError(
                f"{label}plain connect inconclusive — initiator is still "
                f"connected to {nqn}; disconnect before checking TLS refusal: {exc}"
            ) from exc
        if connect_failure_is_listener_down(exc):
            raise AssertionError(
                f"{label}plain connect failed because the listener is down, "
                f"not because TLS refused it: {exc}"
            ) from exc
        LOG.info("%splain connect refused by TLS: %s", label, exc)
        return
    raise AssertionError(f"{label}plain connect succeeded — TLS enforcement lost")


def disconnect_nqn(initiator_node, nqn):
    """Disconnect the initiator from *nqn*.

    Args:
        initiator_node: CephNode for the initiator.
        nqn (str): Subsystem NQN to disconnect.
    """
    LOG.info("disconnect_nqn: nvme disconnect --nqn %s", nqn)
    try:
        initiator_node.exec_command(cmd=f"nvme disconnect --nqn {nqn}", sudo=True)
    except CommandFailed as exc:
        LOG.warning("disconnect_nqn: %s (ignored)", exc)


# ---------------------------------------------------------------------------
# PSK key rotation helper
# ---------------------------------------------------------------------------


def rotate_psk(
    initiator_node,
    gateway,
    nqn,
    hostnqn,
    gw_nodes,
    new_key_path=DEFAULT_ENCRYPTION_KEY_PATH,
    trsvcid=4420,
):
    """Rotate the TLS-PSK for one subsystem/host pair.

    Steps:
        1. Re-run nvme gen-tls-key on initiator → new KEY_DATA.
        2. Load nvme-tcp module (idempotent).
        3. Insert new key into kernel keyring.
        4. Re-add host with new PSK on gateway.

    The gateway RSA key stays the one ``generate_nvmeof_spec`` installed.
    This rotates the host PSK only.

    Args:
        initiator_node: CephNode for the initiator.
        gateway: NVMeGateway instance.
        nqn (str): Subsystem NQN.
        hostnqn (str): Initiator host NQN.
        gw_nodes (list): All CephNode instances for GW nodes.
        new_key_path (str): Path for the new RSA key on GW nodes.
        trsvcid (int): Listener port.

    Returns:
        str: New key_data.
    """
    LOG.info(
        "rotate_psk: host PSK only; leaving gateway key %s on %d node(s)",
        new_key_path,
        len(gw_nodes),
    )

    # New host PSK on the initiator
    new_key_data = generate_tls_key(initiator_node)
    load_nvme_tcp_module(initiator_node)
    insert_tls_key(initiator_node, hostnqn, nqn, new_key_data, identity=0)

    # Step 5 — update host PSK on gateway
    add_host_with_psk(gateway, nqn, hostnqn, new_key_data)

    LOG.info("rotate_psk: rotation complete for %s / %s", nqn, hostnqn)
    return new_key_data
