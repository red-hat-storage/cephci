"""Shared builders for SSH key authorization on cluster nodes.

The same idempotent, safely-quoted commands are needed from several execution
channels:

- ``ceph.ceph`` runs them over a raw paramiko client or a system ``ssh``
  subprocess, where ``sudo`` must be embedded in the command itself.
- ``cli.utilities.configure.authorize_key`` covers the framework's own node
  session flavour (``node.exec_command`` with framework-managed sudo).

Keep this module free of framework imports -- it is loaded by the low-level
``ceph.ceph`` module and must not create import cycles.
"""

import base64

CEPH_USER = "cephuser"

# Decoded payload carried by a single append command. Base64 inflates it by
# 4/3, so a 16 KiB chunk lands well under the per-packet limit of an SSH
# exec request.
APPEND_CHUNK_BYTES = 16 * 1024

# Upper bound for the total length of one remote command string assembled by
# pack_exec_cmds().
MAX_EXEC_CMD_BYTES = 28 * 1024


def key_blob(public_key):
    """Return the unique blob part of a public key line.

    The blob is safe to embed in a ``grep -F`` pattern, unlike the full line
    whose comment field may contain shell metacharacters.

    Args:
        public_key (str): Public key content (single line)

    Returns: the key blob (str)
    """
    fields = public_key.strip().split()
    return fields[1] if len(fields) > 1 else public_key.strip()


def key_b64(public_key):
    """Return the base64 encoding of the full public key line.

    Transporting the key as base64 sidesteps shell quoting entirely on
    channels that expand the command more than once.

    Args:
        public_key (str): Public key content (single line)

    Returns: base64 encoded key (str)
    """
    return base64.b64encode(public_key.strip().encode()).decode()


def build_user_setup_cmds(username=CEPH_USER):
    """Return commands ensuring ``username`` exists with passwordless sudo.

    Args:
        username (str): User to create (idempotent when it already exists)

    Returns: list of self-contained shell commands (sudo embedded)
    """
    return [
        f"id {username} >/dev/null 2>&1 || "
        f"(sudo groupadd -f {username} && "
        f"sudo useradd -m -s /bin/bash -g {username} {username})",
        f"echo '{username} ALL=(ALL) NOPASSWD:ALL' "
        f"| sudo tee /etc/sudoers.d/{username}",
        f"sudo chmod 440 /etc/sudoers.d/{username}",
    ]


def build_authorize_key_cmds(public_key, home, owner=None):
    """Return commands appending ``public_key`` to ``home``'s authorized_keys.

    The append is idempotent (the key blob is grepped for first) and never
    truncates existing entries -- removing the key the framework logged in
    with would lock it out of the node.

    Args:
        public_key (str): Public key content (single line)
        home (str): Home directory of the target account
        owner (str): chown the .ssh tree to this user when given

    Returns: list of self-contained shell commands (sudo embedded)
    """
    authorized_keys = f"{home}/.ssh/authorized_keys"
    cmds = [
        f"sudo mkdir -p {home}/.ssh && sudo chmod 700 {home}/.ssh",
        f"sudo touch {authorized_keys}",
        f"(sudo grep -qF '{key_blob(public_key)}' {authorized_keys} || "
        f"echo '{key_b64(public_key)}' | base64 -d | sudo tee -a {authorized_keys})",
        f"sudo chmod 600 {authorized_keys}",
    ]
    if owner:
        cmds.append(f"sudo chown -R {owner}:{owner} {home}/.ssh")
    return cmds


def build_append_cmds(path, content, chunk_size=APPEND_CHUNK_BYTES):
    """Return command(s) appending ``content`` to ``path`` without truncation.

    The payload rides base64-encoded inside the command line so no shell
    quoting is involved. ``exec_command`` dispatches the command string as a
    single SSH exec request, so large payloads are split into bounded
    chunks; concatenating every chunk's decoded output reproduces
    ``content`` byte-for-byte (the payload is sliced on its encoded form, so
    multi-byte characters split across chunks reassemble exactly). Payloads
    of one chunk yield a single command.

    Args:
        path (str): Remote file to append to (created when absent)
        content (str): Text to append
        chunk_size (int): Decoded bytes per command (default 16 KiB)

    Returns: list of self-contained shell commands (list)
    """
    payload = content.encode()
    cmds = []
    for offset in range(0, len(payload), chunk_size):
        chunk = payload[offset : offset + chunk_size]
        cmds.append(
            f"echo '{base64.b64encode(chunk).decode()}'" f" | base64 -d >> {path}"
        )
    return cmds


# Prepended to every packed call so an intermediate line failing aborts the
# script with a non-zero exit status; without it the packed call would
# report only the last line's exit status and swallow earlier failures.
FAIL_FAST_PREFIX = "set -e\n"


def pack_exec_cmds(cmds, max_cmd_bytes=MAX_EXEC_CMD_BYTES):
    """Pack command lines into the fewest sequential exec calls.

    Order is preserved and only adjacent lines are merged. Each packed call
    stays under ``max_cmd_bytes`` so the exec request remains below the SSH
    per-packet limit even when a line on its own approaches the bound, and
    is prefixed with ``set -e`` so any failing line aborts the call instead
    of being masked by a successful last line.

    Args:
        cmds (list): Shell command lines, in execution order
        max_cmd_bytes (int): Length bound per packed call

    Raises:
        ValueError: when a single line cannot fit one packed call

    Returns: list of packed command strings (list)
    """
    # Room left for a line once the fail-fast prefix is accounted for.
    prefix_len = len(FAIL_FAST_PREFIX.encode())
    line_budget = max_cmd_bytes - prefix_len

    for cmd in cmds:
        if len(cmd.encode()) > line_budget:
            raise ValueError(
                f"command of {len(cmd.encode())} bytes cannot fit a "
                f"{max_cmd_bytes}-byte exec call: {cmd[:64]!r}..."
            )

    packed, buf = [], ""
    for cmd in cmds:
        candidate = cmd if not buf else f"{buf}\n{cmd}"
        if buf and prefix_len + len(candidate.encode()) > max_cmd_bytes:
            packed.append(buf)
            buf = cmd
        else:
            buf = candidate
    if buf:
        packed.append(buf)
    return [FAIL_FAST_PREFIX + call for call in packed]
