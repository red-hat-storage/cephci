"""setup_ssh_keys runs as two fanned-out phases without SFTP.

The generation loop (per-node key pair + hostname normalization) and the
distribution loop (authorized_keys, /etc/hosts, ~/.ssh/config) historically
ran serially, and the distribution opened one SFTP session per file per
node even for a few hundred bytes. On a 249-node fleet the two loops cost
~80 minutes of wall-clock. These tests pin the new contract:

- both phases run through parallel_for_nodes, forwarding the config so the
  pacing knobs apply here as well
- distribution is plain exec commands; sudo is used only for /etc/hosts
- base64 chunking reproduces the payload exactly (byte-for-byte, even when
  multi-byte characters split across chunks) and stays bounded per exec
- every packed exec is fail-fast: an intermediate line failing aborts the
  call instead of being masked by a successful last line
- no remote_file/SFTP call is made anymore

Everything is mocked, so no cluster is needed.
"""

import base64
import re
from unittest.mock import MagicMock, patch

import pytest

from ceph.ceph import Ceph
from ceph.parallel import parallel_for_nodes
from cli.utilities.ssh_keys import (
    APPEND_CHUNK_BYTES,
    FAIL_FAST_PREFIX,
    MAX_EXEC_CMD_BYTES,
    build_append_cmds,
    pack_exec_cmds,
)

HOSTKEYCHECK = "Host *\n\tStrictHostKeyChecking no\n\tServerAliveInterval 2400\n"
APPEND_RE = re.compile(
    r"^echo '(?P<b64>[A-Za-z0-9+/=]+)' \| base64 -d >> (?P<path>\S+)$"
)


def _decode_appends(cmd):
    """Return [(path, decoded payload)] for every append line in ``cmd``."""
    found = []
    for line in cmd.splitlines():
        match = APPEND_RE.match(line.strip())
        if match:
            found.append(
                (match.group("path"), base64.b64decode(match.group("b64")).decode())
            )
    return found


def _mock_node(index, ipv6=None):
    node = MagicMock(hostname=f"node-{index}")
    node.id_rsa_pub = f"ssh-rsa AAAAnode{index} fake@host\n"
    node.ipv4_address = f"10.70.{index // 256}.{index % 256}"
    node.hostname = f"node-{index}.example.com"
    node.shortname = f"node-{index}"
    node.ipv6_address = ipv6
    return node


class TestBuildAppendCmds:
    def test_small_payload_is_a_single_command(self):
        content = "Host *\n\tStrictHostKeyChecking no\n"
        cmds = build_append_cmds("~/.ssh/config", content)
        assert len(cmds) == 1
        assert _decode_appends(cmds[0]) == [("~/.ssh/config", content)]

    def test_chunked_payload_roundtrips_exactly(self):
        content = "".join(f"ssh-rsa AAAAkey{i:06d} user@host\n" for i in range(3000))
        cmds = build_append_cmds("~/.ssh/authorized_keys", content)
        assert len(cmds) == -(-len(content) // APPEND_CHUNK_BYTES)
        assert all(len(cmd.encode()) < MAX_EXEC_CMD_BYTES for cmd in cmds)
        decoded = b"".join(
            base64.b64decode(APPEND_RE.match(cmd).group("b64")) for cmd in cmds
        )
        assert decoded.decode() == content

    def test_empty_content_yields_no_commands(self):
        assert build_append_cmds("/etc/hosts", "") == []

    def test_multibyte_payload_chunks_on_bytes_and_roundtrips(self):
        # 4-byte UTF-8 characters sliced on encoded bytes split mid-character
        content = "𐍈" * 100  # 400 bytes, 4 bytes per character
        cmds = build_append_cmds("/etc/hosts", content, chunk_size=64)
        assert len(cmds) == -(-len(content.encode()) // 64)
        decoded = b"".join(
            base64.b64decode(APPEND_RE.match(cmd).group("b64")) for cmd in cmds
        )
        assert decoded == content.encode()
        assert all(len(cmd.encode()) < MAX_EXEC_CMD_BYTES for cmd in cmds)


class TestPackExecCmds:
    def test_adjacent_small_lines_merge_into_one_fail_fast_call(self):
        cmds = ["true", "echo one", "echo two", "chmod 400 x"]
        assert pack_exec_cmds(cmds) == [FAIL_FAST_PREFIX + "\n".join(cmds)]

    def test_bound_is_respected_and_order_kept(self):
        # 7 bytes are reserved for the fail-fast prefix on every call.
        big = "x" * (MAX_EXEC_CMD_BYTES - len(FAIL_FAST_PREFIX) - 1)
        cmds = ["true", big, "echo tail"]
        packed = pack_exec_cmds(cmds)
        # neither 'true'+big nor big+'echo tail' fit alongside the prefix
        assert len(packed) == 3
        assert packed[0] == f"{FAIL_FAST_PREFIX}true"
        assert packed[1] == f"{FAIL_FAST_PREFIX}{big}"
        assert packed[2] == f"{FAIL_FAST_PREFIX}echo tail"
        assert all(c.startswith(FAIL_FAST_PREFIX) for c in packed)
        assert all(len(c.encode()) <= MAX_EXEC_CMD_BYTES for c in packed)

    def test_oversized_line_is_rejected(self):
        oversized = "x" * MAX_EXEC_CMD_BYTES
        with pytest.raises(ValueError):
            pack_exec_cmds(["true", oversized])

    def test_no_commands_yield_no_calls(self):
        assert pack_exec_cmds([]) == []


class TestSetupSshKeysFanout:
    def test_both_phases_fan_out_with_config(self):
        nodes = [_mock_node(i) for i in range(3)]
        cluster = Ceph("cluster", node_list=nodes)
        config = {"parallel_spawn_interval": "2"}
        with patch("ceph.ceph.parallel_for_nodes", wraps=parallel_for_nodes) as pfn:
            cluster.setup_ssh_keys(config=config)
        assert pfn.call_count == 2
        for call in pfn.call_args_list:
            assert call.args[0] == nodes
            assert call.args[2] == config
        for node in nodes:
            node.generate_id_rsa.assert_called_once_with()

    def test_distribution_is_exec_only(self):
        nodes = [_mock_node(i, ipv6=None) for i in range(4)]
        nodes.append(_mock_node(7, ipv6="fd00::7"))
        cluster = Ceph("cluster", node_list=nodes)
        cluster.setup_ssh_keys()

        expected_keys = "".join(node.id_rsa_pub for node in nodes)
        expected_hosts = ""
        for node in nodes:
            expected_hosts += (
                f"{node.ipv4_address}\t{node.hostname}\t{node.shortname}\n"
            )
            if node.ipv6_address:
                expected_hosts += (
                    f"{node.ipv6_address}\t{node.hostname}\t{node.shortname}\n"
                )

        for node in nodes:
            assert not node.remote_file.called
            calls = node.exec_command.call_args_list
            user_calls = [c for c in calls if not c.kwargs.get("sudo")]
            sudo_calls = [c for c in calls if c.kwargs.get("sudo")]
            # ordinary clusters: one exec per side
            assert len(user_calls) == 1 and len(sudo_calls) == 1

            user_cmd = user_calls[0].kwargs["cmd"]
            assert user_cmd.startswith(FAIL_FAST_PREFIX)
            # the legacy config-permission loosener must not fail the pack
            assert "[ -f ~/.ssh/config ] && chmod 700 ~/.ssh/config || true" in (
                user_cmd
            )
            assert user_cmd.splitlines()[-1] == (
                "chmod 600 ~/.ssh/authorized_keys && chmod 400 ~/.ssh/config"
            )
            appends = dict()
            for path, payload in _decode_appends(user_cmd):
                appends.setdefault(path, "")
                appends[path] += payload
            assert appends["~/.ssh/authorized_keys"] == expected_keys
            assert appends["~/.ssh/config"] == HOSTKEYCHECK

            sudo_cmd = sudo_calls[0].kwargs["cmd"]
            assert [p for p, _ in _decode_appends(sudo_cmd)] == ["/etc/hosts"]
            assert _decode_appends(sudo_cmd)[0][1] == expected_hosts

    def test_large_fleet_payload_splits_but_roundtrips(self):
        nodes = []
        for i in range(300):
            node = _mock_node(i)
            node.id_rsa_pub = f"ssh-rsa {'A' * 380} node-{i}\n"  # ~400 bytes
            nodes.append(node)
        cluster = Ceph("cluster", node_list=nodes)
        cluster.setup_ssh_keys()

        expected_keys = "".join(node.id_rsa_pub for node in nodes)
        expected_hosts = "".join(
            f"{node.ipv4_address}\t{node.hostname}\t{node.shortname}\n"
            for node in nodes
        )
        sample = nodes[42]
        user_cmds = [
            c.kwargs["cmd"]
            for c in sample.exec_command.call_args_list
            if not c.kwargs.get("sudo")
        ]
        assert 2 < len(user_cmds)  # the keys blob cannot fit one packet
        assert all(len(c.encode()) <= MAX_EXEC_CMD_BYTES for c in user_cmds)
        keys = ""
        hosts = ""
        for cmd in user_cmds + [
            c.kwargs["cmd"]
            for c in sample.exec_command.call_args_list
            if c.kwargs.get("sudo")
        ]:
            for path, payload in _decode_appends(cmd):
                if path == "~/.ssh/authorized_keys":
                    keys += payload
                elif path == "/etc/hosts":
                    hosts += payload
        assert keys == expected_keys
        assert hosts == expected_hosts
