"""Enable io_uring on OSD hosts for the cephadm Crimson suite.

RHEL 10 lab images set ``kernel.io_uring_disabled=2``, which blocks the
reactor Crimson uses. The shared Crimson pre-req does not call this, so
the RGW Crimson suites keep the host sysctl unchanged.
"""

from utility.log import Log

log = Log(__name__)


def enable_io_uring_on_osd_hosts(hosts):
    """Set ``kernel.io_uring_disabled=0`` when the host has it turned off.

    The change is runtime-only and does not survive a reboot.
    """
    for host in hosts:
        out, _ = host.exec_command(cmd="sysctl -n kernel.io_uring_disabled", sudo=True)
        if isinstance(out, bytes):
            current = out.decode().strip()
        else:
            current = str(out or "").strip()
        if current == "0":
            log.info("io_uring already enabled on %s", host.hostname)
            continue
        log.info(
            "Enabling io_uring on %s (kernel.io_uring_disabled=%s)",
            host.hostname,
            current,
        )
        host.exec_command(cmd="sysctl -w kernel.io_uring_disabled=0", sudo=True)
