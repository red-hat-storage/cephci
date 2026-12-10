import os
import re
import secrets
import time

from utility.log import Log

log = Log(__name__)

DEFAULT_LDAP_CONTAINER = "ldap-server"
DEFAULT_LDAP_PORT = 389
DEFAULT_LDAP_ORG = "Ceph"
DEFAULT_LDAP_DOMAIN = "ceph.com"
DEFAULT_LDAP_BASE_DN = "dc=ceph,dc=com"
DEFAULT_LDAP_TEST_USER = "tester"
DEFAULT_LDAP_TEST_USER_2 = "tester2"
DEFAULT_NFS_LDAP_CLUSTER = "cephfs-nfs-ldap"
DEFAULT_LDAP_MOUNT = "/mnt/nfs_ldap"
LDAP_ADMIN_PASS_STASH = "/tmp/cephci-ldap-admin.pass"


def get_default_ldap_admin_password():
    return os.environ.get("CEPHCI_LDAP_ADMIN_PASSWORD") or secrets.token_urlsafe(16)


def stash_admin_password(node, password):
    node.remote_file(sudo=True, file_name=LDAP_ADMIN_PASS_STASH, file_mode="w").write(
        password
    )
    node.exec_command(
        sudo=True, cmd="chmod 600 {}".format(LDAP_ADMIN_PASS_STASH), check_ec=False
    )


def load_stashed_admin_password(node):
    out, _ = node.exec_command(
        sudo=True,
        cmd="test -s {} && cat {}".format(LDAP_ADMIN_PASS_STASH, LDAP_ADMIN_PASS_STASH),
        check_ec=False,
    )
    if out and str(out).strip():
        return str(out).strip()
    return None


class LDAPSetup:
    def __init__(
        self,
        node,
        ldap_container_name=DEFAULT_LDAP_CONTAINER,
        ldap_port=DEFAULT_LDAP_PORT,
        ldap_admin_pass=None,
        ldap_org=DEFAULT_LDAP_ORG,
        ldap_domain=DEFAULT_LDAP_DOMAIN,
        ldap_base_dn=DEFAULT_LDAP_BASE_DN,
        test_user=DEFAULT_LDAP_TEST_USER,
        test_uid=10005,
        test_gid=10005,
        test_user_2=DEFAULT_LDAP_TEST_USER_2,
        test_uid_2=10006,
        test_gid_2=10006,
        ldap_image=(
            # Pinned by digest so every pull is byte-identical: osixia re-pushes
            # tags (the 2026-11-23 re-push of :latest/2.6.15 changed the runtime
            # contract - uid 911, internal ports 3890/6360, env vars ignored on
            # bootstrap). Verified locally against this exact digest.
            "docker.io/osixia/openldap@sha256:b804ae8b3f3e50be7315916e929ad7b21897a2f7eb3a482096967f509c61d264"
        ),
    ):
        self.node = node
        self.ldap_container_name = ldap_container_name
        self.ldap_port = ldap_port
        self.ldap_admin_pass = ldap_admin_pass or get_default_ldap_admin_password()
        self.ldap_org = ldap_org
        self.ldap_domain = ldap_domain
        self.ldap_base_dn = ldap_base_dn
        self.ldap_uri = "ldap://localhost:389"
        self.test_user = test_user
        self.test_uid = test_uid
        self.test_gid = test_gid
        self.test_user_2 = test_user_2
        self.test_uid_2 = test_uid_2
        self.test_gid_2 = test_gid_2
        self.ldap_image = ldap_image

    def is_container_running(self):
        out, _ = self.node.exec_command(
            sudo=True,
            cmd="podman ps --filter name=^{} --format '{{{{.Names}}}}'".format(
                self.ldap_container_name
            ),
            check_ec=False,
        )
        return self.ldap_container_name in (out or "")

    def setup_ldap_container(self):
        """Deploy OpenLDAP container and populate test users."""
        log.info("Setting up LDAP container on {}".format(self.node.hostname))

        if self.is_container_running():
            log.info(
                "LDAP container %s already running on %s; refreshing users",
                self.ldap_container_name,
                self.node.hostname,
            )
            self.restore_test_users()
            return

        self._start_ldap_container()

        # Readiness poll (umbrella-reg #5/#7/#8/#10/#11/#14 + #15): a fixed
        # sleep(15) races slower nodes, and a poll that never verified the
        # container masked a dead container for its whole window. Probe the
        # SAME in-container bind path ldapadd uses, fail fast when the
        # container is not Running, log the container evidence at ERROR
        # level, and give one re-create attempt before giving up.
        self._wait_ldap_ready()
        self.restore_test_users()

    def _ldap_container_state(self):
        """Return the container's Running state (True/False) or None if the
        container does not exist / inspect failed."""
        out, _ = self.node.exec_command(
            sudo=True,
            cmd=(
                "podman inspect -f '{{{{.State.Running}}}}' "
                "{} 2>/dev/null".format(self.ldap_container_name)
            ),
            check_ec=False,
        )
        state = str(out or "").strip().lower()
        if state == "true":
            return True
        if state == "false":
            return False
        return None

    def _log_ldap_container_evidence(self):
        """Dump container state + last log lines at ERROR level (works under
        --log-level ERROR) so dead-container causes are visible in CI."""
        out, _ = self.node.exec_command(
            sudo=True,
            cmd="podman ps -a --filter name={} --format "
            "'{{{{.Names}}}} {{{{.Status}}}}'".format(self.ldap_container_name),
            check_ec=False,
        )
        log.error("podman ps [%s]: %s", self.ldap_container_name, out)
        out, _ = self.node.exec_command(
            sudo=True,
            cmd="podman logs --tail 50 {} 2>&1".format(self.ldap_container_name),
            check_ec=False,
        )
        log.error("podman logs [%s]: %s", self.ldap_container_name, out)

    def _wait_ldap_ready(self, timeout=300):
        """Poll the in-container bind path (ldapwhoami with the real admin
        DN/password) until slapd answers, bounded at `timeout` seconds.
        Fails fast when the container is not Running, logging podman
        evidence; gives the container one re-create attempt."""
        # slapd 2.6.x images listen on a subset of {ldap://localhost:389,
        # ldaps://localhost:636, ldapi://} depending on build/env; the
        # default URI (ldap://localhost:389) is not guaranteed (umbrella-reg
        # #16: container Up, slapd started, binds failed 300s on the
        # default URI). Discover a working URI once and remember it.
        probe_tpl = (
            "podman exec {container} ldapwhoami -x -H {uri} "
            "-D 'cn=admin,{base_dn}' -w '{password}'"
        )
        uris = [
            "ldap://localhost:3890",
            "ldapi:///",
            "ldap://localhost:389",
            "ldaps://localhost:6360",
            "ldaps://localhost:636",
        ]
        deadline = time.time() + timeout
        recreated = False
        while time.time() < deadline:
            for uri in uris:
                probe = probe_tpl.format(
                    container=self.ldap_container_name,
                    uri=uri,
                    base_dn=self.ldap_base_dn,
                    password=self.ldap_admin_pass,
                )
                _, _, rc, _ = self.node.exec_command(
                    sudo=True, cmd=probe, check_ec=False, verbose=True
                )
                if rc == 0:
                    self.ldap_uri = uri
                    log.error("LDAP answering on %s", uri)
                    return
            state = self._ldap_container_state()
            if state is not True:
                log.error(
                    "LDAP container %s not Running (state=%s) on %s; "
                    "container evidence follows",
                    self.ldap_container_name,
                    state,
                    self.node.hostname,
                )
                self._log_ldap_container_evidence()
                if not recreated:
                    log.error("Re-creating the LDAP container once")
                    recreated = True
                    self._start_ldap_container()
                    deadline = time.time() + timeout
                    continue
                raise RuntimeError(
                    "LDAP container {} is not Running on {} after one "
                    "re-create attempt; see podman evidence above".format(
                        self.ldap_container_name, self.node.hostname
                    )
                )
            time.sleep(5)
        log.error(
            "LDAP server did not answer binds on %s within %ss; container "
            "evidence follows",
            self.node.hostname,
            timeout,
        )
        self._log_ldap_container_evidence()
        raise RuntimeError(
            "LDAP server on {} did not answer binds within {}s".format(
                self.node.hostname, timeout
            )
        )

    def _ensure_ldap_ready(self):
        """Re-verify the bind path before an LDAP operation; if the bind
        fails (slapd briefly restarting inside the container — umbrella-reg
        #20: bind OK at bootstrap, refused 3 minutes later mid-workflow),
        re-run the readiness poll once before giving the caller a working
        server."""
        probe = (
            "podman exec {container} ldapwhoami -x -H {uri} "
            "-D 'cn=admin,{base_dn}' -w '{password}'"
        ).format(
            container=self.ldap_container_name,
            uri=self.ldap_uri,
            base_dn=self.ldap_base_dn,
            password=self.ldap_admin_pass,
        )
        _, _, rc, _ = self.node.exec_command(
            sudo=True, cmd=probe, check_ec=False, verbose=True
        )
        if rc != 0:
            log.error(
                "LDAP bind lost on %s before an operation; re-polling",
                self.node.hostname,
            )
            self._wait_ldap_ready()

    def _start_ldap_container(self):
        """(Re-)create the OpenLDAP container. Split from
        setup_ldap_container so the readiness path can retry once."""
        self.node.exec_command(
            sudo=True,
            cmd="podman rm -f {}".format(self.ldap_container_name),
            check_ec=False,
        )
        # osixia/openldap 2.6.15+ runs slapd as uid 911 and listens on
        # ldap://:3890 / ldaps://:6360 internally (ports <1024 need root);
        # older images listen on 389. Bridge the suite port to the new
        # internal port; the readiness poll handles both.
        cmd = (
            "podman run -d -p {port}:3890 -p {port2}:389 --name {name} "
            "--env LDAP_ORGANISATION='{org}' "
            "--env LDAP_DOMAIN='{domain}' "
            "--env LDAP_ADMIN_PASSWORD='{password}' "
            "{image}"
        ).format(
            port2=self.ldap_port + 1000,
            port=self.ldap_port,
            name=self.ldap_container_name,
            org=self.ldap_org,
            domain=self.ldap_domain,
            password=self.ldap_admin_pass,
            image=self.ldap_image,
        )
        self.node.exec_command(sudo=True, cmd=cmd)
        self.node.exec_command(
            sudo=True,
            cmd="firewall-cmd --add-port={}/tcp --permanent".format(self.ldap_port),
            check_ec=False,
        )
        self.node.exec_command(sudo=True, cmd="firewall-cmd --reload", check_ec=False)
        self._normalize_ldap_config()

    def _normalize_ldap_config(self, timeout=120):
        """osixia/openldap 2.6.15+ ignores LDAP_DOMAIN/LDAP_ADMIN_PASSWORD
        env on bootstrap (generates dc=example,dc=org and random root
        passwords — umbrella-reg #16/#17 evidence). After container start,
        read the generated config-admin password from podman logs and force
        OUR suffix / rootDN / rootPW via cn=config over the ldapi socket.
        Idempotent: skipped when a bind with our credentials already works
        (older images that honor the env)."""
        probe = (
            "podman exec {container} ldapwhoami -x -H ldap://localhost:3890 "
            "-D 'cn=admin,{base_dn}' -w '{password}'"
        ).format(
            container=self.ldap_container_name,
            base_dn=self.ldap_base_dn,
            password=self.ldap_admin_pass,
        )
        deadline = time.time() + timeout
        while time.time() < deadline:
            _, _, rc, _ = self.node.exec_command(
                sudo=True, cmd=probe, check_ec=False, verbose=True
            )
            if rc == 0:
                log.error(
                    "LDAP already honors configured credentials on %s",
                    self.node.hostname,
                )
                return
            # fetch the generated config root password from container logs
            out, _ = self.node.exec_command(
                sudo=True,
                cmd="podman logs {} 2>&1 | grep 'Generated config root "
                "password' | tail -1 | awk '{{print $NF}}'".format(
                    self.ldap_container_name
                ),
                check_ec=False,
            )
            cfg_pw = str(out or "").strip()
            if cfg_pw:
                break
            time.sleep(5)
        if not cfg_pw:
            log.error(
                "Could not read generated config password from podman logs "
                "on %s; skipping normalize",
                self.node.hostname,
            )
            return
        ldif = (
            "dn: olcDatabase={{1}}mdb,cn=config\n"
            "changetype: modify\n"
            "replace: olcSuffix\n"
            "olcSuffix: {base_dn}\n"
            "-\n"
            "replace: olcRootDN\n"
            "olcRootDN: cn=admin,{base_dn}\n"
            "-\n"
            "replace: olcRootPW\n"
            "olcRootPW: {password}\n"
        ).format(base_dn=self.ldap_base_dn, password=self.ldap_admin_pass)
        cmd = (
            "printf '{ldif}' | podman exec -i {container} "
            "ldapmodify -x -H ldapi:/// -D 'cn=admin,cn=config' -w {cfg_pw}"
        ).format(
            ldif=ldif,
            container=self.ldap_container_name,
            cfg_pw=cfg_pw,
        )
        out, _ = self.node.exec_command(sudo=True, cmd=cmd, check_ec=False)
        log.error(
            "LDAP config normalized on %s (suffix=%s): %s",
            self.node.hostname,
            self.ldap_base_dn,
            (out or "").strip()[:200],
        )
        # ensure the base entry exists so user/group adds succeed
        base_ldif = (
            "dn: {base_dn}\n"
            "objectClass: top\n"
            "objectClass: dcObject\n"
            "objectClass: organization\n"
            "o: {org}\n"
            "dc: {dc}\n"
        ).format(
            base_dn=self.ldap_base_dn,
            org=self.ldap_org,
            dc=self.ldap_base_dn.split(",")[0].split("=")[1],
        )
        cmd2 = (
            "printf '{ldif}' | podman exec -i {container} "
            "ldapadd -c -x -H ldap://localhost:3890 "
            "-D 'cn=admin,{base_dn}' -w {password}"
        ).format(
            ldif=base_ldif,
            container=self.ldap_container_name,
            base_dn=self.ldap_base_dn,
            password=self.ldap_admin_pass,
        )
        out2, _ = self.node.exec_command(sudo=True, cmd=cmd2, check_ec=False)
        log.error(
            "LDAP base entry ensure: %s",
            (out2 or "").strip()[:200],
        )

    def _users_ldif_content(self):
        return """
dn: cn=ceph-users,{base_dn}
objectClass: top
objectClass: groupOfNames
objectClass: posixGroup
cn: ceph-users
gidNumber: {gid}
member: uid={user},{base_dn}
member: uid={user2},{base_dn}

dn: uid={user},{base_dn}
objectClass: inetOrgPerson
objectClass: posixAccount
objectClass: top
cn: {user}
sn: user
uid: {user}
uidNumber: {uid}
gidNumber: {gid}
homeDirectory: /home/{user}
loginShell: /bin/bash
userPassword: {user_pw}

dn: uid={user2},{base_dn}
objectClass: inetOrgPerson
objectClass: posixAccount
objectClass: top
cn: {user2}
sn: user2
uid: {user2}
uidNumber: {uid2}
gidNumber: {gid2}
homeDirectory: /home/{user2}
loginShell: /bin/bash
userPassword: {user2_pw}
""".format(
            base_dn=self.ldap_base_dn,
            gid=self.test_gid,
            user=self.test_user,
            uid=self.test_uid,
            user2=self.test_user_2,
            uid2=self.test_uid_2,
            gid2=self.test_gid_2,
            user_pw=secrets.token_urlsafe(12),
            user2_pw=secrets.token_urlsafe(12),
        )

    def _ldap_dns_present(self, dns):
        """Return True when every DN in ``dns`` exists (one ldapsearch round-trip)."""
        if not dns:
            return True
        ldap_filter = "(|(cn=ceph-users)(uid={user})(uid={user2}))".format(
            user=self.test_user,
            user2=self.test_user_2,
        )
        cmd = (
            "podman exec {container} ldapsearch -x -LLL -H {uri} "
            "-D 'cn=admin,{base_dn}' -w {password} "
            "-b '{base_dn}' '{filter}' dn"
        ).format(
            container=self.ldap_container_name,
            uri=self.ldap_uri,
            base_dn=self.ldap_base_dn,
            password=self.ldap_admin_pass,
            filter=ldap_filter,
        )
        out, _ = self.node.exec_command(sudo=True, cmd=cmd, check_ec=False)
        found = {
            match.group(1).strip().lower()
            for match in re.finditer(
                r"^dn:\s*(.+)$", out or "", re.IGNORECASE | re.MULTILINE
            )
        }
        required = {dn.lower() for dn in dns}
        return required.issubset(found)

    def _required_ldap_dns(self):
        return [
            "cn=ceph-users,{}".format(self.ldap_base_dn),
            "uid={},{}".format(self.test_user, self.ldap_base_dn),
            "uid={},{}".format(self.test_user_2, self.ldap_base_dn),
        ]

    def restore_test_users(self):
        """Create or refresh LDAP test users and group (idempotent)."""
        required_dns = self._required_ldap_dns()
        if self._ldap_dns_present(required_dns):
            log.info("LDAP test users already present on %s", self.node.hostname)
            return

        self._ensure_ldap_ready()
        ldif_path = "/tmp/cephci-users.ldif"
        self.node.remote_file(sudo=True, file_name=ldif_path, file_mode="w").write(
            self._users_ldif_content()
        )
        log.info("Adding LDAP test users on %s", self.node.hostname)
        cmd = (
            "cat {path} | podman exec -i {container} ldapadd -c -x -H {uri} "
            "-D 'cn=admin,{base_dn}' -w {password} -f /dev/stdin"
        ).format(
            path=ldif_path,
            container=self.ldap_container_name,
            uri=self.ldap_uri,
            base_dn=self.ldap_base_dn,
            password=self.ldap_admin_pass,
        )
        out, err = self.node.exec_command(sudo=True, cmd=cmd, check_ec=False)
        combined = "{}\n{}".format(out or "", err or "")
        lowered = combined.lower()
        ok_markers = (
            "adding new entry",
            "already exists",
            "entryalreadyexists",
            "ldap_add: already exists",
        )
        if not any(marker in lowered for marker in ok_markers) and combined.strip():
            raise RuntimeError(
                "ldapadd failed on {}: {}".format(self.node.hostname, combined.strip())
            )

        if not self._ldap_dns_present(required_dns):
            raise RuntimeError(
                "LDAP entries missing after restore on {}".format(self.node.hostname)
            )
        log.error("LDAP test users ensured on %s", self.node.hostname)

    def delete_test_user(self, username=None):
        self._ensure_ldap_ready()
        user = username or self.test_user
        cmd = (
            "podman exec {container} ldapdelete -x -H {uri} "
            "-D 'cn=admin,{base_dn}' -w {password} 'uid={user},{base_dn}'"
        ).format(
            container=self.ldap_container_name,
            uri=self.ldap_uri,
            base_dn=self.ldap_base_dn,
            password=self.ldap_admin_pass,
            user=user,
        )
        self.node.exec_command(sudo=True, cmd=cmd, check_ec=False)

    def cleanup_ldap(self):
        """Remove LDAP container."""
        log.info("Cleaning up LDAP container on %s...", self.node.hostname)
        self.node.exec_command(
            sudo=True,
            cmd="podman rm -f {}".format(self.ldap_container_name),
            check_ec=False,
        )
