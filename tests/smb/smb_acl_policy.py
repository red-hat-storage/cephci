"""Validate SMB cluster/share ACL policy precedence.

Each invocation owns a unique users/groups resource, SMB cluster, share,
subvolume group, and subvolume so cleanup cannot affect a pre-existing SMB
deployment.
"""

import json
import re
import shlex
from secrets import token_urlsafe
from uuid import uuid4

from smb_operations import enable_smb_module, generate_smb_spec

from ceph.waiter import WaitUntil
from cli.exceptions import ConfigError, OperationFailedError
from utility.log import Log

log = Log(__name__)

ACL_VALUES = ("omitted", "default", "disabled")


def _effective_acl_policy(cluster_acl, share_acl):
    """Return the effective policy for one cluster/share combination."""
    if share_acl != "omitted":
        return share_acl
    if cluster_acl != "omitted":
        return cluster_acl
    return "default"


def _validate_policy(value, name):
    if value not in ACL_VALUES:
        raise ConfigError(
            f"{name} must be one of {', '.join(ACL_VALUES)}; got {value!r}"
        )


def _build_spec(
    cluster_id,
    users_groups_id,
    share_id,
    volume,
    group,
    subvolume,
    users,
    cluster_acl,
    share_acl,
    placement_label,
):
    """Build resources while preserving omitted ACL fields."""
    cluster = {
        "resource_type": "ceph.smb.cluster",
        "cluster_id": cluster_id,
        "auth_mode": "user",
        "user_group_settings": [{"source_type": "resource", "ref": users_groups_id}],
        "placement": {"label": placement_label},
    }
    if cluster_acl != "omitted":
        cluster["share_defaults"] = {"acl_support": cluster_acl}

    share = {
        "resource_type": "ceph.smb.share",
        "cluster_id": cluster_id,
        "share_id": share_id,
        "cephfs": {
            "volume": volume,
            "subvolumegroup": group,
            "subvolume": subvolume,
            "path": "/",
        },
    }
    if share_acl != "omitted":
        share["acl_support"] = share_acl

    return [
        cluster,
        {
            "resource_type": "ceph.smb.usersgroups",
            "users_groups_id": users_groups_id,
            "values": {"users": users, "groups": []},
        },
        share,
    ]


def _find_resource(payload, resource_type, cluster_id, share_id=None):
    """Extract one resource from supported ``ceph smb show`` shapes."""
    candidates = payload
    if isinstance(payload, dict) and "resources" in payload:
        candidates = payload["resources"]
    if isinstance(candidates, dict):
        candidates = [candidates]
    if not isinstance(candidates, list):
        raise AssertionError(f"Unexpected SMB resource response: {payload!r}")

    matches = []
    for resource in candidates:
        if not isinstance(resource, dict):
            continue
        if resource.get("resource_type") != resource_type:
            continue
        if resource.get("cluster_id") != cluster_id:
            continue
        if share_id is not None and resource.get("share_id") != share_id:
            continue
        matches.append(resource)
    if len(matches) != 1:
        raise AssertionError(
            f"Expected one {resource_type} resource, found {len(matches)}: {payload!r}"
        )
    return matches[0]


def _assert_stored_policy(resource, policy, field="acl_support"):
    """Verify that omitted fields remain omitted and explicit values persist."""
    if policy == "omitted":
        if field == "share_defaults":
            defaults = resource.get("share_defaults", {})
            if "acl_support" in defaults:
                raise AssertionError(
                    f"Omitted cluster ACL was persisted explicitly: {resource}"
                )
        elif field in resource:
            raise AssertionError(f"Omitted share ACL was persisted: {resource}")
        return

    actual = (
        resource.get("share_defaults", {}).get("acl_support")
        if field == "share_defaults"
        else resource.get(field)
    )
    if actual != policy:
        raise AssertionError(
            f"Stored {field} is {actual!r}; expected explicit {policy!r}: {resource}"
        )


def _assert_runtime_policy(testparm_output, expected):
    """Verify the selected share's effective Samba ACL configuration."""
    normalized = testparm_output.lower()
    has_acl_xattr = bool(re.search(r"\bacl_xattr\b", normalized))
    if expected == "disabled":
        if has_acl_xattr:
            raise AssertionError(
                "acl_xattr is present for an effectively disabled ACL policy: "
                f"{testparm_output}"
            )
        return

    has_security_acl = bool(
        re.search(
            r"acl_xattr:security[_ ]acl[_ ]name\s*=\s*user\.ntacl",
            normalized,
        )
    )
    if not has_acl_xattr or not has_security_acl:
        raise AssertionError(
            "Default ACL policy did not enable acl_xattr with user.NTACL: "
            f"{testparm_output}"
        )


def _command_result(node, command, sudo=True):
    result = node.exec_command(sudo=sudo, cmd=command, check_ec=False, verbose=True)
    output, error = result[0], result[1]
    status = result[2] if len(result) > 2 else 0
    return output, error, status


def _ceph_json(installer, command):
    output, error, status = _command_result(
        installer, f"cephadm shell -- ceph {command}"
    )
    if status:
        raise OperationFailedError(f"Command failed: ceph {command}: {error}")
    try:
        return json.loads(output)
    except json.JSONDecodeError as exc:
        raise OperationFailedError(
            f"Command did not return JSON: ceph {command}: {output}"
        ) from exc


def _apply_checked(installer, spec_file, expect_rejected=False):
    """Inspect the command result; the shared apply helper drops exit status."""
    output, error, status = _command_result(
        installer,
        "cephadm shell --mount /tmp:/tmp -- ceph smb apply -i "
        + shlex.quote(spec_file),
    )
    try:
        payload = json.loads(output)
    except json.JSONDecodeError:
        payload = None

    def rejected(value):
        if isinstance(value, dict):
            return value.get("success") is False or any(
                rejected(item) for item in value.values()
            )
        if isinstance(value, list):
            return any(rejected(item) for item in value)
        return False

    failed = bool(status or rejected(payload))
    if expect_rejected:
        # Only an explicit SMB validation rejection counts, not a transport or
        # cephadm failure. Stored-state assertions run immediately afterwards.
        validation_error = re.search(
            r"invalid|immutable|unsupported|acl.support|cannot.*chang|may not.*chang",
            f"{output}\n{error}",
            re.IGNORECASE,
        )
        if failed and validation_error:
            log.info("SMB resource rejected as expected: %s%s", output, error)
            return
        raise AssertionError(
            f"Expected SMB validation rejection; exit={status}: {output}\n{error}"
        )
    if failed:
        raise OperationFailedError(f"SMB apply failed ({status}): {output}\n{error}")


def _wait_for_share(
    installer,
    smb_nodes,
    cluster_id,
    share_id,
    readonly=None,
    exclude_daemon=None,
    timeout=300,
):
    """Wait for an actual share section on a running daemon after reconciliation."""
    last = "No running SMB daemon"
    for waiter in WaitUntil(timeout=timeout, interval=10):
        daemons = _ceph_json(
            installer,
            f"orch ps --service_name=smb.{cluster_id} --refresh --format=json",
        )
        for daemon in daemons:
            if daemon.get("status_desc", "").lower() != "running":
                continue
            if daemon["daemon_name"] == exclude_daemon:
                continue
            node = _daemon_node(smb_nodes, daemon["hostname"])
            output, error, status = _command_result(
                node,
                f"cephadm enter --name {shlex.quote(daemon['daemon_name'])} "
                f"-- testparm -s --section-name={shlex.quote(share_id)}",
            )
            last = f"{output}\n{error}"
            if status or f"[{share_id}]" not in output:
                continue
            if readonly is not None:
                expected = "yes" if readonly else "no"
                if not re.search(
                    r"read only\s*=\s*" + expected + r"\b", output, re.IGNORECASE
                ):
                    continue
            return daemon, node, output
    raise OperationFailedError(f"SMB share {share_id} did not converge: {last}")


def _wait_for_smb_daemon(installer, cluster_id, timeout=300):
    command = f"orch ps --service_name=smb.{cluster_id} --format=json"
    for waiter in WaitUntil(timeout=timeout, interval=10):
        daemons = _ceph_json(installer, command)
        running = [
            daemon
            for daemon in daemons
            if str(daemon.get("status_desc", "")).lower() == "running"
        ]
        if running:
            return running[0]
    if waiter.expired:
        raise OperationFailedError(f"SMB cluster {cluster_id} did not become ready")


def _daemon_node(smb_nodes, hostname):
    expected = hostname.split(".")[0]
    for node in smb_nodes:
        names = {
            str(getattr(node, "hostname", "")),
            str(getattr(node, "shortname", "")),
        }
        if hostname in names or expected in {name.split(".")[0] for name in names}:
            return node
    raise OperationFailedError(f"No SMB node object matches daemon host {hostname}")


def _run_smb_crud(client, server, share_id, username, password, scenario):
    """Run create/read/rename/delete in separate authenticated sessions."""
    suffix = uuid4().hex[:8]
    auth_file = f"/tmp/smb-acl-{suffix}.auth"
    payload = f"/tmp/smb-acl-{suffix}.txt"
    downloaded = f"/tmp/smb-acl-{suffix}.downloaded"
    remote_name = f"{scenario}-{suffix}.txt"
    renamed = f"{scenario}-{suffix}-renamed.txt"
    unc = f"//{server}/{share_id}"

    try:
        with client.remote_file(
            sudo=True, file_name=auth_file, file_mode="w"
        ) as credentials:
            credentials.write(f"username={username}\npassword={password}\n")
            credentials.flush()
        client.exec_command(sudo=True, cmd=f"chmod 600 {shlex.quote(auth_file)}")
        client.exec_command(
            sudo=True,
            cmd=(
                f"printf '%s\\n' {shlex.quote('SMB ACL ' + scenario)} "
                f"> {shlex.quote(payload)}"
            ),
        )

        operations = (
            f"put {payload} {remote_name}",
            f"get {remote_name} {downloaded}",
            f"rename {remote_name} {renamed}",
            f"del {renamed}",
        )
        for operation in operations:
            command = (
                f"smbclient {shlex.quote(unc)} -m SMB3 "
                f"-A {shlex.quote(auth_file)} -c {shlex.quote(operation)}"
            )
            output, error, status = _command_result(client, command)
            response = f"{output}\n{error}"
            if status or "NT_STATUS" in response:
                raise OperationFailedError(
                    f"SMB operation failed for {scenario}: {operation}: {response}"
                )
            if operation.startswith("get "):
                client.exec_command(
                    sudo=True,
                    cmd=f"cmp {shlex.quote(payload)} {shlex.quote(downloaded)}",
                )
    finally:
        try:
            client.exec_command(
                sudo=True,
                cmd="rm -f "
                + " ".join(
                    shlex.quote(path) for path in (auth_file, payload, downloaded)
                ),
                check_ec=False,
            )
        except Exception as exc:
            log.warning("Failed to remove temporary SMB client files: %s", exc)


def _auth_file(client, username, password, suffix):
    path = f"/tmp/smb-acl-{username}-{suffix}.auth"
    with client.remote_file(sudo=True, file_name=path, file_mode="w") as auth:
        auth.write(f"username={username}\npassword={password}\n")
        auth.flush()
    client.exec_command(sudo=True, cmd=f"chmod 600 {shlex.quote(path)}")
    return path


def _smbclient(client, server, share_id, auth_file, commands, expect_failure=False):
    unc = f"//{server}/{share_id}"
    command = (
        f"smbclient {shlex.quote(unc)} -m SMB3 -A {shlex.quote(auth_file)} "
        f"-c {shlex.quote(commands)}"
    )
    output, error, status = _command_result(client, command)
    response = f"{output}\n{error}"
    failed = bool(status or "NT_STATUS" in response)
    if (
        expect_failure
        and failed
        and not re.search(
            r"NT_STATUS_(ACCESS_DENIED|MEDIA_WRITE_PROTECTED|PRIVILEGE_NOT_HELD)",
            response,
        )
    ):
        raise OperationFailedError(f"Unexpected SMB failure: {commands}: {response}")
    if expect_failure and not failed:
        raise AssertionError(
            f"SMB command unexpectedly succeeded: {commands}: {response}"
        )
    if not expect_failure and failed:
        raise OperationFailedError(f"SMB command failed: {commands}: {response}")
    return response


def _smbcacls(
    client,
    server,
    share_id,
    auth_file,
    path,
    args="",
    expect_failure=False,
):
    unc = f"//{server}/{share_id}"
    command = (
        f"smbcacls {shlex.quote(unc)} {shlex.quote(path)} "
        f"-A {shlex.quote(auth_file)} {args}"
    )
    output, error, status = _command_result(client, command)
    response = f"{output}\n{error}"
    failed = bool(status or "NT_STATUS" in response)
    if (
        expect_failure
        and failed
        and not re.search(r"NT_STATUS_(ACCESS_DENIED|PRIVILEGE_NOT_HELD)", response)
    ):
        raise OperationFailedError(f"Unexpected smbcacls failure: {response}")
    if expect_failure and not failed:
        raise AssertionError(f"smbcacls unexpectedly succeeded: {command}: {response}")
    if not expect_failure and failed:
        raise OperationFailedError(f"smbcacls failed: {command}: {response}")
    return output


def _mount_native(client, installer, volume, group, subvolume, suffix):
    output, error, status = _command_result(
        installer,
        "cephadm shell -- ceph fs subvolume getpath "
        f"{shlex.quote(volume)} {shlex.quote(subvolume)} "
        f"--group_name {shlex.quote(group)}",
    )
    if status:
        raise OperationFailedError(f"Unable to get subvolume path: {error}")
    subpath = output.strip()
    mountpoint = f"/mnt/smb-acl-{suffix}"
    client.exec_command(sudo=True, cmd=f"mkdir -p {shlex.quote(mountpoint)}")
    client.exec_command(
        sudo=True,
        cmd=(
            f"mount -t ceph :{shlex.quote(subpath)} {shlex.quote(mountpoint)} "
            f"-o name=admin,fs={shlex.quote(volume)}"
        ),
    )
    return mountpoint


def _unmount_native(client, mountpoint):
    if not mountpoint:
        return
    client.exec_command(
        sudo=True,
        cmd=f"umount {shlex.quote(mountpoint)}",
        check_ec=False,
    )
    client.exec_command(
        sudo=True,
        cmd=f"rmdir {shlex.quote(mountpoint)}",
        check_ec=False,
    )


def _apply_resource_expect_rejected(installer, resource, spec_files):
    spec_file = generate_smb_spec(installer, "yaml", [resource])
    spec_files.append(spec_file)
    _apply_checked(installer, spec_file, expect_rejected=True)


def _verify_policy_unchanged(installer, cluster_id, share_id, cluster_acl, share_acl):
    cluster = _find_resource(
        _ceph_json(installer, f"smb show ceph.smb.cluster.{cluster_id}"),
        "ceph.smb.cluster",
        cluster_id,
    )
    share = _find_resource(
        _ceph_json(installer, f"smb show ceph.smb.share.{cluster_id}.{share_id}"),
        "ceph.smb.share",
        cluster_id,
        share_id,
    )
    _assert_stored_policy(cluster, cluster_acl, "share_defaults")
    _assert_stored_policy(share, share_acl)


def _execute_extended_scenario(context, config, cluster_spec, share_spec):
    operation = config.get("operation", "precedence")
    if operation in ("precedence", "declarative_creation"):
        _run_smb_crud(
            context["client"],
            context["server"],
            context["share_id"],
            context["owner"],
            context["credentials"][context["owner"]],
            context["scenario"],
        )
        return

    client = context["client"]
    installer = context["installer"]
    server = context["server"]
    share_id = context["share_id"]
    suffix = context["suffix"]
    owner_auth = _auth_file(
        client,
        context["owner"],
        context["credentials"][context["owner"]],
        suffix,
    )
    reader_auth = _auth_file(
        client,
        context["reader"],
        context["credentials"][context["reader"]],
        suffix,
    )
    outsider_auth = _auth_file(
        client,
        context["outsider"],
        context["credentials"][context["outsider"]],
        suffix,
    )
    auth_files = (owner_auth, reader_auth, outsider_auth)
    mountpoint = None
    try:
        if operation in (
            "directory_acl_roundtrip",
            "file_acl_roundtrip",
            "windows_dacl",
            "windows_inheritance",
        ):
            target = (
                "acl-dir"
                if "directory" in operation or "inheritance" in operation
                else "acl-file"
            )
            if target == "acl-dir":
                _smbclient(client, server, share_id, owner_auth, f"mkdir {target}")
            else:
                payload = f"/tmp/{target}-{suffix}"
                client.exec_command(sudo=True, cmd=f"touch {shlex.quote(payload)}")
                _smbclient(
                    client,
                    server,
                    share_id,
                    owner_auth,
                    f"put {payload} {target}",
                )
            acl = (
                f"ACL:{context['owner']}:ALLOWED/0x0/FULL,"
                f"ACL:{context['reader']}:ALLOWED/0x0/READ"
            )
            if operation == "windows_inheritance":
                acl = (
                    f"ACL:{context['owner']}:ALLOWED/OI|CI/FULL,"
                    f"ACL:{context['reader']}:ALLOWED/OI|CI/READ"
                )
            _smbcacls(
                client,
                server,
                share_id,
                owner_auth,
                target,
                f"--set {shlex.quote(acl)}",
            )
            first = _smbcacls(client, server, share_id, owner_auth, target)
            second = _smbcacls(client, server, share_id, owner_auth, target)
            if not first.strip() or first != second:
                raise AssertionError("SMB ACL did not persist across fresh sessions")
            if operation == "windows_inheritance":
                _smbclient(
                    client, server, share_id, owner_auth, f"mkdir {target}/child"
                )
                child_acl = _smbcacls(
                    client, server, share_id, owner_auth, f"{target}/child"
                )
                if context["reader"].lower() not in child_acl.lower():
                    raise AssertionError("Inheritable ACE was not present on the child")
            return

        native_operations = {
            "native_file_mode",
            "native_directory_gate",
            "named_posix_acl",
            "native_default_acl_inheritance",
            "native_metadata_refresh",
            "nonowner_acl_broaden",
        }
        if operation in native_operations:
            mountpoint = _mount_native(
                client,
                installer,
                context["volume"],
                context["group"],
                context["subvolume"],
                suffix,
            )

        if operation == "native_file_mode":
            payload = f"/tmp/native-mode-{suffix}"
            client.exec_command(sudo=True, cmd=f"echo native-mode > {payload}")
            _smbclient(client, server, share_id, owner_auth, f"put {payload} mode-file")
            client.exec_command(sudo=True, cmd=f"chmod 0600 {mountpoint}/mode-file")
            _smbclient(
                client,
                server,
                share_id,
                reader_auth,
                "get mode-file /tmp/reader-mode",
                True,
            )
            client.exec_command(sudo=True, cmd=f"chmod 0644 {mountpoint}/mode-file")
            _smbclient(
                client, server, share_id, reader_auth, "get mode-file /tmp/reader-mode"
            )
            client.exec_command(sudo=True, cmd=f"chmod 0600 {mountpoint}/mode-file")
            _smbclient(
                client,
                server,
                share_id,
                reader_auth,
                "get mode-file /tmp/reader-mode",
                True,
            )
            return

        if operation == "native_directory_gate":
            _smbclient(client, server, share_id, owner_auth, "mkdir write-gate")
            client.exec_command(sudo=True, cmd=f"chmod 0700 {mountpoint}/write-gate")
            _smbclient(
                client, server, share_id, owner_auth, "put /etc/hosts write-gate/owner"
            )
            _smbclient(
                client,
                server,
                share_id,
                reader_auth,
                "put /etc/hosts write-gate/reader",
                True,
            )
            _, error, status = _command_result(
                client, f"test ! -e {mountpoint}/write-gate/reader"
            )
            if status:
                raise AssertionError(f"Denied write created a file: {error}")
            return

        if operation in ("named_posix_acl", "native_default_acl_inheritance"):
            # Resolve the identity through a real SMB operation. Standalone
            # user-mode servers do not necessarily run winbind.
            _smbclient(
                client,
                server,
                share_id,
                reader_auth,
                "put /etc/hosts reader-identity",
            )
            uid_output, uid_error, uid_status = _command_result(
                client,
                f"stat -c %u {mountpoint}/reader-identity",
            )
            reader_uid = uid_output.strip()
            if uid_status or not reader_uid.isdigit():
                raise OperationFailedError(
                    f"Unable to resolve the SMB reader Unix identity: {uid_error}"
                )
            if operation == "named_posix_acl":
                client.exec_command(
                    sudo=True,
                    cmd=(
                        f"touch {mountpoint}/posix-acl && chmod 0600 {mountpoint}/posix-acl && "
                        f"setfacl -m u:{reader_uid}:r--,m::r-- {mountpoint}/posix-acl"
                    ),
                )
                _smbclient(
                    client,
                    server,
                    share_id,
                    reader_auth,
                    "get posix-acl /tmp/posix-reader",
                )
                client.exec_command(
                    sudo=True, cmd=f"setfacl -m m::--- {mountpoint}/posix-acl"
                )
                _smbclient(
                    client,
                    server,
                    share_id,
                    reader_auth,
                    "get posix-acl /tmp/posix-reader",
                    True,
                )
                client.exec_command(
                    sudo=True, cmd=f"setfacl -m m::r-- {mountpoint}/posix-acl"
                )
                _smbclient(
                    client,
                    server,
                    share_id,
                    reader_auth,
                    "get posix-acl /tmp/posix-reader",
                )
            else:
                _smbclient(client, server, share_id, owner_auth, "mkdir default-acl")
                client.exec_command(
                    sudo=True,
                    cmd=(
                        f"setfacl -m d:u:{reader_uid}:r-x,d:m::r-x {mountpoint}/default-acl"
                    ),
                )
                _smbclient(
                    client,
                    server,
                    share_id,
                    owner_auth,
                    "put /etc/hosts default-acl/child",
                )
                acl_output, _, _ = _command_result(
                    client, f"getfacl -n {mountpoint}/default-acl/child"
                )
                if f"user:{reader_uid}:" not in acl_output:
                    raise AssertionError("Default POSIX ACL was not inherited")
            return

        if operation == "native_metadata_refresh":
            _smbclient(client, server, share_id, owner_auth, "put /etc/hosts metadata")
            client.exec_command(
                sudo=True,
                cmd=f"chmod 0644 {mountpoint}/metadata",
            )
            before = _smbcacls(client, server, share_id, owner_auth, "metadata")
            _smbclient(
                client, server, share_id, reader_auth, "get metadata /tmp/meta-reader"
            )
            client.exec_command(sudo=True, cmd=f"chmod 0600 {mountpoint}/metadata")
            _smbclient(
                client,
                server,
                share_id,
                reader_auth,
                "get metadata /tmp/meta-reader",
                True,
            )
            after = _smbcacls(client, server, share_id, owner_auth, "metadata")
            if before == after:
                raise AssertionError("Exposed ACL did not refresh after native chmod")
            return

        if operation == "nonowner_acl_broaden":
            client.exec_command(
                sudo=True,
                cmd=f"touch {mountpoint}/nonowner && chmod 0644 {mountpoint}/nonowner",
            )
            _smbcacls(
                client,
                server,
                share_id,
                reader_auth,
                "nonowner",
                f"--modify {shlex.quote('ACL:' + context['reader'] + ':ALLOWED/0x0/FULL')}",
                True,
            )
            _smbclient(
                client, server, share_id, reader_auth, "put /etc/hosts nonowner", True
            )
            return

        if operation == "readonly_share":
            writable = f"/tmp/readonly-{suffix}"
            client.exec_command(sudo=True, cmd=f"touch {writable}")
            _smbclient(
                client, server, share_id, owner_auth, f"put {writable} before-readonly"
            )
            updated = dict(share_spec)
            updated["readonly"] = True
            spec_file = generate_smb_spec(installer, "yaml", [updated])
            context["spec_files"].append(spec_file)
            _apply_checked(installer, spec_file)
            _, ready_node, _ = _wait_for_share(
                installer,
                context["smb_nodes"],
                context["cluster_id"],
                share_id,
                readonly=True,
            )
            server = ready_node.ip_address
            _smbclient(
                client, server, share_id, owner_auth, f"put {writable} blocked", True
            )
            updated["readonly"] = False
            spec_file = generate_smb_spec(installer, "yaml", [updated])
            context["spec_files"].append(spec_file)
            _apply_checked(installer, spec_file)
            _, ready_node, _ = _wait_for_share(
                installer,
                context["smb_nodes"],
                context["cluster_id"],
                share_id,
                readonly=False,
            )
            server = ready_node.ip_address
            _smbclient(client, server, share_id, owner_auth, f"put {writable} restored")
            return

        if operation == "invalid_share_cli":
            invalid_share = f"invalid{suffix}"
            output, error, status = _command_result(
                installer,
                "cephadm shell -- ceph smb share create "
                f"{shlex.quote(context['cluster_id'])} "
                f"{shlex.quote(invalid_share)} {shlex.quote(context['volume'])} / "
                f"--subvolume={shlex.quote(context['group'] + '/' + context['subvolume'])} "
                "--acl-support=unsupported",
            )
            if not status:
                raise AssertionError(
                    f"CLI accepted an unsupported ACL value: {output} {error}"
                )
            if "unsupported not in default|disabled" not in f"{output}\n{error}":
                raise OperationFailedError(
                    f"CLI failed without validating the ACL value: {output} {error}"
                )
            shares = _ceph_json(
                installer,
                f"smb share ls {context['cluster_id']} --format=json",
            )
            if invalid_share in shares:
                raise AssertionError("Rejected CLI share was partially persisted")
            return

        if operation.startswith("invalid_"):
            invalid = dict(
                cluster_spec if operation == "invalid_cluster" else share_spec
            )
            if operation == "invalid_cluster":
                invalid["share_defaults"] = {"acl_support": "unsupported"}
            else:
                invalid["acl_support"] = "unsupported"
            _apply_resource_expect_rejected(installer, invalid, context["spec_files"])
            _verify_policy_unchanged(
                installer,
                context["cluster_id"],
                share_id,
                context["cluster_acl"],
                context["share_acl"],
            )
            return

        if operation in ("immutable_share", "immutable_cluster"):
            target = config["target_acl"]
            resource = dict(
                share_spec if operation == "immutable_share" else cluster_spec
            )
            if operation == "immutable_share":
                if target == "omitted":
                    resource.pop("acl_support", None)
                else:
                    resource["acl_support"] = target
            elif target == "omitted":
                resource.pop("share_defaults", None)
            else:
                resource["share_defaults"] = {"acl_support": target}
            _apply_resource_expect_rejected(installer, resource, context["spec_files"])
            _verify_policy_unchanged(
                installer,
                context["cluster_id"],
                share_id,
                context["cluster_acl"],
                context["share_acl"],
            )
            _run_smb_crud(
                client,
                server,
                share_id,
                context["owner"],
                context["credentials"][context["owner"]],
                context["scenario"],
            )
            return

        if operation == "same_policy_update":
            replay = dict(share_spec)
            replay["comment"] = f"same-policy-{suffix}"
            spec_file = generate_smb_spec(installer, "yaml", [replay])
            context["spec_files"].append(spec_file)
            _apply_checked(installer, spec_file)
            _verify_policy_unchanged(
                installer,
                context["cluster_id"],
                share_id,
                context["cluster_acl"],
                context["share_acl"],
            )
            return

        if operation in ("restart_recovery", "ha_recovery"):
            _smbclient(
                client, server, share_id, owner_auth, "put /etc/hosts recovery-file"
            )
            command = (
                "cephadm shell -- ceph orch daemon restart "
                if operation == "restart_recovery"
                else "cephadm shell -- ceph orch daemon stop "
            )
            installer.exec_command(
                sudo=True,
                cmd=command + shlex.quote(context["daemon_name"]) + " --force",
            )
            try:
                _, recovered_node, _ = _wait_for_share(
                    installer,
                    context["smb_nodes"],
                    context["cluster_id"],
                    share_id,
                    exclude_daemon=(
                        context["daemon_name"] if operation == "ha_recovery" else None
                    ),
                    timeout=600,
                )
                for waiter in WaitUntil(timeout=180, interval=5):
                    try:
                        _smbclient(
                            client,
                            recovered_node.ip_address,
                            share_id,
                            owner_auth,
                            "get recovery-file /tmp/recovery-file",
                        )
                        break
                    except OperationFailedError:
                        if waiter.expired:
                            raise
                else:
                    raise OperationFailedError(
                        "SMB did not recover after daemon action"
                    )
            finally:
                if operation == "ha_recovery":
                    installer.exec_command(
                        sudo=True,
                        cmd="cephadm shell -- ceph orch daemon start "
                        + shlex.quote(context["daemon_name"]),
                    )
            return

        if operation == "ad_behavior":
            raise ConfigError(
                "AD ACL scenarios require the dedicated AD suite and domain credentials"
            )

        raise ConfigError(f"Unsupported SMB ACL operation: {operation}")
    finally:
        _unmount_native(client, mountpoint)
        client.exec_command(
            sudo=True,
            cmd="rm -f " + " ".join(shlex.quote(path) for path in auth_files),
            check_ec=False,
        )


def _cleanup(
    installer,
    cluster_id,
    share_id,
    users_groups_id,
    volume,
    group,
    subvolume,
    spec_files,
):
    """Remove resources owned by the case without masking its result."""
    cleanup_ok = True
    prefix = "cephadm shell -- ceph"
    commands = (
        f"{prefix} smb share rm {shlex.quote(cluster_id)} {shlex.quote(share_id)}",
        f"{prefix} smb cluster rm {shlex.quote(cluster_id)}",
        f"{prefix} fs subvolume rm {shlex.quote(volume)} "
        f"{shlex.quote(subvolume)} --group_name {shlex.quote(group)}",
        f"{prefix} fs subvolumegroup rm {shlex.quote(volume)} "
        f"{shlex.quote(group)} --force",
    )
    for command in commands:
        try:
            output, error, status = _command_result(installer, command)
            if status:
                cleanup_ok = False
                log.warning(
                    "Cleanup command failed (status %s): %s: %s%s",
                    status,
                    command,
                    output,
                    error,
                )
        except Exception as exc:
            cleanup_ok = False
            log.warning("Cleanup command raised for %s: %s", command, exc)

    try:
        removal_spec = generate_smb_spec(
            installer,
            "yaml",
            [
                {
                    "resource_type": "ceph.smb.usersgroups",
                    "users_groups_id": users_groups_id,
                    "intent": "removed",
                }
            ],
        )
        spec_files.append(removal_spec)
        _apply_checked(installer, removal_spec)
    except Exception as exc:
        cleanup_ok = False
        log.warning("Users/groups cleanup failed for %s: %s", users_groups_id, exc)

    if spec_files:
        try:
            installer.exec_command(
                sudo=True,
                cmd="rm -f " + " ".join(shlex.quote(path) for path in spec_files),
                check_ec=False,
            )
        except Exception as exc:
            cleanup_ok = False
            log.warning("Failed to remove temporary SMB spec files: %s", exc)
    return cleanup_ok


def run(ceph_cluster, **kw):
    """Run one cluster/share ACL policy precedence scenario."""
    config = kw.get("config") or {}
    cluster_acl = config.get("cluster_acl", "omitted")
    share_acl = config.get("share_acl", "omitted")
    _validate_policy(cluster_acl, "cluster_acl")
    _validate_policy(share_acl, "share_acl")

    operation = config.get("operation", "precedence")
    scenario = f"{operation}-cluster-{cluster_acl}-share-{share_acl}"
    expected = _effective_acl_policy(cluster_acl, share_acl)
    installer = ceph_cluster.get_nodes(role="installer")[0]
    client = ceph_cluster.get_nodes(role="client")[0]
    smb_nodes = ceph_cluster.get_nodes(role="smb")
    if not smb_nodes:
        raise ConfigError("At least one node with the smb role is required")

    suffix = uuid4().hex[:7]
    volume = config.get("cephfs_volume", "cephfs")
    group = f"aclg{suffix}"
    subvolume = f"aclv{suffix}"
    cluster_id = f"aclc{suffix}"
    share_id = f"acls{suffix}"
    users_groups_id = f"aclu{suffix}"
    owner = config.get("owner_user", "aclowner")
    reader = config.get("reader_user", "aclreader")
    outsider = config.get("outsider_user", "acloutside")
    credentials = {
        owner: token_urlsafe(18),
        reader: token_urlsafe(18),
        outsider: token_urlsafe(18),
    }
    users = [
        {"name": name, "password": credential}
        for name, credential in credentials.items()
    ]
    placement_label = config.get("placement_label", "smb")
    spec_files = []
    result = 0

    log.info(
        "%s: expected effective policy=%s",
        scenario,
        expected,
    )
    try:
        enable_smb_module(installer, cluster_id)
        installer.exec_command(
            sudo=True,
            cmd=(
                f"cephadm shell -- ceph fs subvolumegroup create "
                f"{shlex.quote(volume)} {shlex.quote(group)} --mode 0777"
            ),
        )
        installer.exec_command(
            sudo=True,
            cmd=(
                f"cephadm shell -- ceph fs subvolume create "
                f"{shlex.quote(volume)} {shlex.quote(subvolume)} "
                f"--group_name {shlex.quote(group)} --mode 0777"
            ),
        )

        spec = _build_spec(
            cluster_id,
            users_groups_id,
            share_id,
            volume,
            group,
            subvolume,
            users,
            cluster_acl,
            share_acl,
            placement_label,
        )
        spec_file = generate_smb_spec(installer, "yaml", spec)
        spec_files.append(spec_file)
        _apply_checked(installer, spec_file)

        daemon, daemon_node, output = _wait_for_share(
            installer, smb_nodes, cluster_id, share_id
        )
        cluster_resource = _find_resource(
            _ceph_json(
                installer,
                f"smb show ceph.smb.cluster.{shlex.quote(cluster_id)}",
            ),
            "ceph.smb.cluster",
            cluster_id,
        )
        share_resource = _find_resource(
            _ceph_json(
                installer,
                "smb show ceph.smb.share."
                f"{shlex.quote(cluster_id)}.{shlex.quote(share_id)}",
            ),
            "ceph.smb.share",
            cluster_id,
            share_id,
        )
        _assert_stored_policy(cluster_resource, cluster_acl, "share_defaults")
        _assert_stored_policy(share_resource, share_acl)

        daemon_name = daemon["daemon_name"]
        _assert_runtime_policy(output, expected)
        _execute_extended_scenario(
            {
                "installer": installer,
                "client": client,
                "smb_nodes": smb_nodes,
                "daemon_node": daemon_node,
                "daemon_name": daemon_name,
                "server": daemon_node.ip_address,
                "cluster_id": cluster_id,
                "share_id": share_id,
                "users_groups_id": users_groups_id,
                "volume": volume,
                "group": group,
                "subvolume": subvolume,
                "suffix": suffix,
                "scenario": scenario,
                "cluster_acl": cluster_acl,
                "share_acl": share_acl,
                "owner": owner,
                "reader": reader,
                "outsider": outsider,
                "credentials": credentials,
                "spec_files": spec_files,
            },
            config,
            spec[0],
            spec[2],
        )
    except Exception as exc:
        log.error("%s failed: %s", scenario, exc)
        result = 1
    finally:
        cleanup_ok = _cleanup(
            installer,
            cluster_id,
            share_id,
            users_groups_id,
            volume,
            group,
            subvolume,
            spec_files,
        )
        if not cleanup_ok:
            result = 1
    return result
