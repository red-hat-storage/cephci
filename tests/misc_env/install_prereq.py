import base64
import json
import re
import time

from ceph.parallel import parallel
from ceph.utils import config_ntp, enable_coredump, is_client, update_ca_cert
from ceph.waiter import WaitUntil
from cli.exceptions import ConfigError
from cli.utilities.packages import Package
from cli.utilities.packages import SubscriptionManager as sm
from cli.utilities.packages import SubscriptionManagerError
from cli.utilities.utils import (
    enable_fips_mode,
    get_service_state,
    is_fips_mode_enabled,
    os_major_version,
    reboot_node,
    set_service_state,
)
from utility.log import Log, log_context
from utility.registry_auth import CDN_REGISTRY_HOSTS, write_podman_auth_file
from utility.utils import (
    get_cephci_config,
    is_unsecured_registry,
    parse_custom_config_list,
    registry_host_from_image,
    resolve_registry_login,
)

log = Log(__name__)


class ConfigNotFoundError(Exception):
    pass


class RepoConfigError(Exception):
    pass


class FIPSConfigError(Exception):
    pass


def _cfg_flag(config, key, default=False):
    """Resolve a custom-config / suite-YAML flag that may be a string.

    Custom-config values parsed from the CLI (--custom-config k=v) are plain
    strings and bool("false") is truthy, so parse explicitly. Suite-YAML
    ``config:`` entries arrive as real booleans. None -> default.
    """
    value = (config or {}).get(key, default)
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes")
    return bool(value)


rpm_packages = {
    "7": [
        "wget",
        "git-core",
        "python-virtualenv",
        "python-nose",
        "ntp",
        "python2-pip",
        "chrony",
    ],
    "all": [
        "wget",
        "git-core",
        "python3-devel",
        "python3-pip",
        "chrony",
        "yum-utils",
        "net-tools",
        "lvm2",
        "podman",
        "rpcbind",
        "net-snmp-utils",
        "net-snmp",
        "kernel-modules-extra",
        "iproute-tc",
        "firewalld",
    ],
}
deb_packages = ["wget", "git-core", "python-virtualenv", "lsb-release", "ntp"]
deb_all_packages = " ".join(deb_packages)


def run(**kw):
    log.info("Running test")
    ceph_nodes = kw.get("ceph_nodes")

    # skip subscription manager if testing beta RHEL
    config = kw.get("config")
    skip_subscription = config.get("skip_subscription", False)
    enable_eus = config.get("enable_eus", False)
    repo = config.get("add-repo", False)
    skip_enabling_rhel_rpms = config.get("skip_enabling_rhel_rpms", False)
    fips_mode = config.get("enable_fips_mode", False)
    firewall = config.get("enable_firewall", False)

    cloud_type = config.get("cloud-type", "openstack")

    # Extract test_data from kw
    test_data = kw.get("test_data", None)

    # Skip the full OS upgrade (pre-baked / scale fleets). Resolved from the
    # suite-YAML test config (config: skip_os_upgrade) or from the run's
    # custom-config (--custom-config skip_os_upgrade=true; the hyphenated
    # spelling is accepted too). CLI custom-config values are plain strings
    # and bool("false") is truthy, so they go through _cfg_flag.
    custom_dict = {}
    if test_data:
        custom_dict = test_data.get("custom_config_dict") or {}
        if not custom_dict and test_data.get("custom-config"):
            custom_dict = parse_custom_config_list(test_data.get("custom-config"))
    skip_os_upgrade = (
        _cfg_flag(config, "skip_os_upgrade")
        or _cfg_flag(custom_dict, "skip_os_upgrade")
        or _cfg_flag(custom_dict, "skip-os-upgrade")
    )

    # Validate podman auth file once before parallel execution
    podman_auth_file = config.get("podman_auth_file")
    if podman_auth_file:
        from utility.registry_auth import validate_podman_auth_file

        try:
            validate_podman_auth_file(podman_auth_file)
            log.info(f"Successfully validated podman auth file: {podman_auth_file}")
        except Exception as e:
            log.error(f"Failed to validate podman auth file: {e}")
            raise

    # Provisioning throttle: a constant inter-spawn interval and a bounded
    # worker pool keep subscription-manager / CDN load reasonable without
    # serializing node setup behind a delay that grows with the fleet size.
    # The historical fixed 20s stagger capped throughput at three nodes a
    # minute -- ~85 minutes of submission delay alone on a 249-node run --
    # and the unbounded pool sized workers by the runner's CPU count.
    # Override via --custom-config: parallel_spawn_interval=<secs>,
    # parallel_max_worker=<n>. The suite-YAML spawn_interval/max_workers
    # keys still work as a fallback.
    spawn_interval = float(
        config.get("parallel_spawn_interval", config.get("spawn_interval", 2.0))
    )
    max_workers = int(config.get("parallel_max_worker", config.get("max_workers", 50)))

    with parallel(max_workers=max_workers, timeout=86400) as p:
        for ceph in ceph_nodes:
            p.spawn(
                install_prereq,
                ceph,
                test_data,
                skip_subscription,
                repo,
                enable_eus,
                skip_enabling_rhel_rpms,
                cloud_type,
                fips_mode,
                firewall,
                config,
                skip_os_upgrade,
            )
            if spawn_interval:
                time.sleep(spawn_interval)

    # TODO: remove this method once the openssl issue resolved in
    # upstream tentacle build, https://tracker.ceph.com/issues/71250
    if (
        config.get("build_type") == "upstream"
        and config.get("upstream_build") == "tentacle"
    ):
        with parallel() as p:
            for ceph in ceph_nodes:
                if not is_client(ceph):
                    continue

                p.spawn(
                    workaround_openssl_issue,
                    ceph,
                )
    return 0


def install_prereq(
    ceph,
    test_data=None,  # Default value for test_data
    skip_subscription=False,
    repo=False,
    enable_eus=False,
    skip_enabling_rhel_rpms=False,
    cloud_type="openstack",
    fips_mode=False,
    firewall=False,
    config=None,
    skip_os_upgrade=False,
):
    """Install the pre-requisites on one node, tagging its log records.

    The per-node work runs on a worker thread of the run() pool; the log
    context prefixes every record this thread emits -- retries, SSH command
    logs, errors -- with the node so concurrent setups are attributable.
    """
    with log_context(node=ceph.shortname):
        _install_prereq(
            ceph,
            test_data,
            skip_subscription,
            repo,
            enable_eus,
            skip_enabling_rhel_rpms,
            cloud_type,
            fips_mode,
            firewall,
            config,
            skip_os_upgrade,
        )


def _is_netem_qdisc_loaded(ceph):
    """Return True when the default-route interface already runs netem.

    The inventory cloud-init sets ``net.core.default_qdisc=netem`` and
    systemd-sysctl applies it before the interfaces are configured, so a
    freshly provisioned node normally has the netem qdisc in place. The
    qdisc reboot is only required for images where the interface came up
    with a different qdisc (seen on some RHEL-8 images).

    Any failure to inspect the qdisc is treated as "not loaded" so that the
    caller falls back to the reboot.
    """
    try:
        # Same default-route device selection used by configure-tc
        out, _ = ceph.exec_command(
            sudo=True,
            cmd=(
                "tc qdisc show dev $(ip route show | "
                "awk '/default/ { print $5 }' | uniq)"
            ),
        )
    except Exception as err:
        log.warning(f"Unable to inspect qdisc on {ceph.hostname}: {err}")
        return False

    return "netem" in out


def _install_prereq(
    ceph,
    test_data=None,  # Default value for test_data
    skip_subscription=False,
    repo=False,
    enable_eus=False,
    skip_enabling_rhel_rpms=False,
    cloud_type="openstack",
    fips_mode=False,
    firewall=False,
    config=None,
    skip_os_upgrade=False,
):
    log.info("Waiting for cloud config to complete on " + ceph.hostname)
    # At fleet scale cloud-init on the late-provisioned nodes can still be
    # running when this module starts; the default 600s command timeout is
    # not always enough and a timeout raises regardless of check_ec.
    ceph.exec_command(
        cmd="while [ ! -f /ceph-qa-ready ]; do sleep 15; done", timeout=1800
    )
    log.info("cloud config to completed on " + ceph.hostname)
    _is_client = len(ceph.role.role_list) == 1 and "client" in ceph.role.role_list

    if cloud_type.lower() == "baremetal":
        # Update certs
        update_ca_cert(
            node=ceph,
            cert_url="https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem",
            out_file="RH-IT-Root-CA.crt",
            check_ec=False,
        )

        # Update CephCI Cert to all nodes. Useful when creating self-signed certificates.
        update_ca_cert(
            node=ceph,
            cert_url="http://magna002.ceph.redhat.com/cephci-jenkins/.cephqe-ca.pem",
            out_file="cephqe-ca.pem",
            check_ec=False,
        )
    distro_info = ceph.distro_info
    distro_ver = distro_info["VERSION_ID"]
    log.info("distro name: {name}".format(name=distro_info["NAME"]))
    log.info("distro id: {id}".format(id=distro_info["ID"]))
    log.info(
        "distro version_id: {version_id}".format(version_id=distro_info["VERSION_ID"])
    )

    # Remove apache-arrow.repo for baremetal and raise MaxSessions in ONE
    # shell invocation: every exec_command is a full SSH round-trip, and at
    # fleet scale thousands of one-liner execs add minutes of pure overhead.
    if cloud_type == "onecloud":
        sshd_cfg = (
            "sudo rm -f /etc/yum.repos.d/apache-arrow.repo && "
            "sed -i '/MaxSessions*/d' /etc/ssh/sshd_config && "
            "echo 'MaxSessions 150' | tee -a /etc/ssh/sshd_config && "
            "systemctl restart sshd"
        )
    else:
        sshd_cfg = (
            "sudo rm -f /etc/yum.repos.d/apache-arrow.repo && "
            "sudo sed -i '/MaxSessions*/d' /etc/ssh/sshd_config && "
            "echo 'MaxSessions 150' | sudo tee -a /etc/ssh/sshd_config && "
            "sudo systemctl restart sshd"
        )
    ceph.exec_command(cmd=sshd_cfg, sudo=True)

    if ceph.pkg_type == "deb":
        ceph.exec_command(
            cmd="sudo apt-get install -y " + deb_all_packages, long_running=True
        )
    else:
        if distro_ver.startswith("7"):
            ceph.exec_command(cmd="sudo systemctl restart NetworkManager.service")

        if not skip_subscription:
            if not setup_subscription_manager(ceph, "cdn"):
                log.info("Trying to subscribe to stage server")
                setup_subscription_manager(ceph, "stage")

            status = subscription_manager_status(ceph)
            if status == "Unknown" or skip_enabling_rhel_rpms:
                log.info("Enabling local RHEL repositories")
                if not setup_local_repos(ceph):
                    raise RepoConfigError("Failed to enable local RHEL repositories")

            elif enable_eus:
                enable_rhel_eus_rpms(ceph, distro_ver)

            else:
                enable_rhel_rpms(ceph, distro_ver)

        if repo:
            setup_addition_repo(ceph, repo)

        # The full OS upgrade is the longest CDN-bound operation per node
        # (minutes, and 50-wide workers all pull from the CDN at once); the
        # flag is resolved in run() from the suite config or the run's
        # custom-config (see there).
        #
        # long_running: a timeout raises even with check_ec=False, and the
        # 600s default is not enough for a full upgrade on every node of a
        # large fleet sharing CDN bandwidth.
        if skip_os_upgrade:
            log.info("Skipping OS upgrade on %s (skip_os_upgrade)", ceph.hostname)
        else:
            ceph.exec_command(
                cmd="sudo yum -y upgrade", long_running=True, check_ec=False
            )

        rpm_all_packages = " ".join(rpm_packages.get("all"))
        if distro_ver.startswith("7"):
            rpm_all_packages = " ".join(rpm_packages.get("7"))

        cmd = f"sudo dnf install --setopt install_weak_deps=False -y {rpm_all_packages}"
        ceph.exec_command(cmd=cmd, long_running=True)

        # Restarting the node for qdisc filter to be loaded. This is required for
        # RHEL-8
        # The inventory cloud-init writes net.core.default_qdisc=netem, which
        # systemd-sysctl applies before the network comes up on a fresh boot,
        # so the netem qdisc is normally already in place and a reboot would
        # only burn 2+ minutes per node. Reboot only when the default-route
        # interface actually came up with a different qdisc.
        if not distro_ver.startswith("7") and not _is_netem_qdisc_loaded(ceph):
            # reboot_node issues the reboot and polls for SSH to come back
            # (10s interval, up to 300s) instead of sleeping a fixed 80s, so
            # nodes that return quickly do not burn the wait and nodes that
            # return late are not reconnected too early.
            if not reboot_node(ceph):
                log.warning(f"{ceph.hostname} did not reconnect after qdisc reboot")

        if skip_enabling_rhel_rpms and skip_subscription:
            # Ansible is required for RHCS 4.x
            if distro_ver.startswith("8") and not _is_client:
                # TODO(vamahaja): Temporary changes. Revert ansible package with latest epel repo.
                ansible_pkg = (
                    "http://download-node-02.eng.bos.redhat.com/nightly/rhel-8/ANSIBLE/latest-ANSIBLE-2-RHEL-8/"
                    "compose/Base/x86_64/os/Packages/ansible-2.9.27-1.el8ae.noarch.rpm"
                )
                ceph.exec_command(
                    sudo=True,
                    cmd=f"yum install -y {ansible_pkg}",
                    check_ec=False,
                )

            if distro_ver.startswith("7") and not _is_client:
                ceph.exec_command(
                    sudo=True,
                    cmd="yum install -y https://dl.fedoraproject.org/pub/epel/epel-release-latest-7.noarch.rpm",
                    check_ec=False,
                )
                ceph.exec_command(sudo=True, cmd="yum install -y ansible-2.9.27-1.el7")

        if _is_client:
            ceph.exec_command(cmd="sudo yum install -y attr gcc", long_running=True)
            ceph.exec_command(cmd="sudo pip install crefi", long_running=True)

        ceph.exec_command(cmd="sudo yum clean all")
        config_ntp(ceph, cloud_type)

    update_iptables(ceph)

    if fips_mode:
        # Enable FIPS mode
        if not enable_fips_mode(ceph):
            raise FIPSConfigError("Failed to enable FIPS mode")
        log.info("Enable FIPS mode config set successfully")

        # Restart node and wait
        reboot_node(ceph)

        # Check for FIPS mode setting
        if not is_fips_mode_enabled(ceph):
            raise FIPSConfigError("FIPS mode not enabled after reboot")
        log.info("FIPS mode is enabled")

    if firewall:
        # Start Firewall
        if not set_service_state(ceph, "firewalld", "start"):
            raise ConfigError("Failed to start Firewall")
        log.info("Firewall start successfully")

        # Check for Firewall
        if get_service_state(ceph, "firewalld").strip() != "active":
            raise ConfigError("Firewall not active")
        log.info("Firewall is active")

    # Login to CDN (+ optional custom-config) registries after any reboot
    # (RHEL-8+ qdisc / FIPS) so docker/podman auth survives restarts and is
    # present on every node before bootstrap / monitoring pulls.
    registry_login(ceph, distro_ver, test_data, cloud_type=cloud_type, config=config)

    # Enable coredump collection
    enable_coredump(ceph)
    # Distribute podman auth file if specified in config
    # Note: File is validated once before parallel execution in run()
    if config:
        podman_auth_file = config.get("podman_auth_file")
        if podman_auth_file:
            from utility.registry_auth import distribute_podman_auth_file

            try:
                distribute_podman_auth_file(ceph, podman_auth_file)
                log.info(
                    f"Successfully distributed podman auth file to {ceph.hostname}"
                )
            except Exception as e:
                log.error(
                    f"Failed to distribute podman auth file to {ceph.hostname}: {e}"
                )


def setup_addition_repo(ceph, repo):
    log.info("Adding addition repo {repo} to {sn}".format(repo=repo, sn=ceph.shortname))
    ceph.exec_command(
        sudo=True,
        cmd="curl -o /etc/yum.repos.d/rh_add_repo.repo {repo}".format(repo=repo),
    )
    ceph.exec_command(sudo=True, cmd="yum update metadata", check_ec=False)


def setup_subscription_manager(ceph, server, timeout=300, interval=60):
    # Get configuration details from `~/.cephci.yaml`
    configs = get_cephci_config()

    # Get credentials and validate
    creds = configs.get(f"{server}_credentials")
    if not creds:
        raise ConfigNotFoundError(f"{server} credentials are not provided")

    # Subscribe to server
    for w in WaitUntil(timeout=timeout, interval=interval):
        try:
            sm(ceph).register(
                username=creds.get("username"),
                password=creds.get("password"),
                serverurl=creds.get("serverurl"),
                baseurl=creds.get("baseurl"),
                force=True,
            )
            log.info(f"Subscribed to {server} server successfully")
            return True
        except SubscriptionManagerError:
            log.info(f"Failed to subscribe to {server} server. Retrying")

    if w.expired:
        log.info(f"Failed to subscribe to {server} server.")

    return False


def subscription_manager_status(ceph):
    expr = ".*Overall Status:(.*).*"
    status = sm(ceph).status()

    match = re.search(expr, status)
    if not match:
        raise SubscriptionManagerError("Unexpected subscription manager status")

    return match.group(0)


def setup_local_repos(ceph):
    # Get configuration details from `~/.cephci.yaml`
    configs = get_cephci_config()

    # Get distro version
    os_version = os_major_version(ceph)

    # Get local repositories
    repos = configs.get("repo")
    if not repos:
        raise ConfigNotFoundError("Repos are not provided")

    # Get local repositories
    local_repos = repos.get("local", {}).get(f"rhel-{os_version}")
    if not local_repos:
        raise ConfigNotFoundError("local repositories are not provided")

    # Add local repositories
    for repo in local_repos:
        Package(ceph).add_repo(repo=repo)

    log.info("Added local RHEL repos successfully")
    return True


def enable_rhel_rpms(ceph, distro_ver):
    """
    Setup cdn repositories for rhel systems
    Args:
        ceph:       cluster instance
        distro_ver: distro version details
    """
    sm_cmd = "subscription-manager"

    # The latest minor version is available in CDN repos
    # N-x versions would be available in EUS or AUS repos depending on EOL
    # EUS when a newer minor version is available else AUS if older.
    # This would help us avoid the need for --enable-rhel-eus-rpms
    repos = {
        "8": ["rhel-8-for-x86_64-appstream-rpms", "rhel-8-for-x86_64-baseos-rpms"],
        "9": ["rhel-9-for-x86_64-appstream-rpms", "rhel-9-for-x86_64-baseos-rpms"],
        "10": ["rhel-10-for-x86_64-appstream-rpms", "rhel-10-for-x86_64-baseos-rpms"],
        "8.10": ["rhel-8-for-x86_64-appstream-rpms", "rhel-8-for-x86_64-baseos-rpms"],
        "9.2": [
            "rhel-9-for-x86_64-appstream-aus-rpms",
            "rhel-9-for-x86_64-baseos-aus-rpms",
        ],
        "9.4": [
            "rhel-9-for-x86_64-appstream-aus-rpms",
            "rhel-9-for-x86_64-baseos-aus-rpms",
        ],
        "9.6": [
            "rhel-9-for-x86_64-appstream-eus-rpms",
            "rhel-9-for-x86_64-baseos-eus-rpms",
        ],
        "9.8": ["rhel-9-for-x86_64-appstream-rpms", "rhel-9-for-x86_64-baseos-rpms"],
        "10.0": [
            "rhel-10-for-x86_64-appstream-eus-rpms",
            "rhel-10-for-x86_64-baseos-eus-rpms",
        ],
        "10.2": ["rhel-10-for-x86_64-appstream-rpms", "rhel-10-for-x86_64-baseos-rpms"],
    }

    rs = repos.get(distro_ver, repos.get(distro_ver.split(".")[0]))
    if not rs:
        log.warning(
            "No RHEL repository configuration found for OS release: %s", distro_ver
        )
        return

    log.info("The provided OS release is %s", distro_ver)
    log.debug("The retrieve repo details are %s", rs)
    # One exec instead of one round-trip per sub-command: subscription-manager
    # takes multiple --enable flags, and each long_running exec on a large
    # fleet is a CDN round-trip through the broker.
    enable_flags = " ".join(f"--enable={repo}" for repo in rs)
    ceph.exec_command(
        sudo=True,
        cmd=f"{sm_cmd} release --set {distro_ver} && {sm_cmd} repos {enable_flags}",
        long_running=True,
    )


def enable_rhel_eus_rpms(ceph, distro_ver):
    """
    Setup cdn repositories for rhel systems
    reference: http://wiki.test.redhat.com/CEPH/SubscriptionManager
    Args:
        distro_ver:     distro version - example: 7.7
        ceph:           ceph object
    """
    sm_cmd = "subscription-manager"

    eus_repos = {"7": ["rhel-7-server-eus-rpms", "rhel-7-server-extras-rpms"]}

    rhel_major_version = distro_ver[0]

    if rhel_major_version == "7":
        # We only support one EUS release for RHEL 7:
        release = "7.7"
    else:
        raise NotImplementedError("cannot set EUS repos for %s", rhel_major_version)

    # Validate the release BEFORE touching the node, then do the whole
    # repo enable + release set + cache clean in one exec.
    enable_flags = " ".join(
        f"--enable={repo}" for repo in eus_repos.get(rhel_major_version) or []
    )
    ceph.exec_command(
        sudo=True,
        cmd=(
            f"{sm_cmd} repos {enable_flags} && "
            f"{sm_cmd} release --set={release} && "
            "yum clean all"
        ),
        long_running=True,
    )


def registry_login(
    ceph, distro_ver, test_data=None, cloud_type="openstack", config=None
):
    """
    Login to CDN (+ optional run-specific) container registries on this node.

    Always attempts CDN hosts (``registry.redhat.io``, ``cp.icr.io``) so auth is
    present before bootstrap / monitoring pulls. Additional hosts come from:
      - --custom-config bootstrap-registry / upgrade-registry / registries
      - container image host (``config['container_image']`` / ceph_docker_registry)
      - hosts embedded in ``*_image`` custom-config overrides (grafana, etc.)

    Credentials are written to both ``~/.docker/config.json`` (podman/docker)
    and ``/etc/ceph/podman-auth.json`` (cephadm orch ``--authfile``). The latter
    is required because bootstrap ``--registry-json`` alone only seeds the
    bootstrap registry, while monitoring images often pull from CDN hosts.

    Credentials are loaded from the host-keyed ``registries:`` section in
    ~/.cephci.yaml. Called after any install_prereq reboot so credentials
    survive qdisc / FIPS restarts.
    """
    _ = cloud_type  # retained for call-site compatibility
    config = config or {}
    container = "podman"
    if distro_ver.startswith("7"):
        container = "docker"

    if container == "docker":
        ceph.exec_command(
            cmd="sudo yum install -y {c}".format(c=container), long_running=True
        )
        ceph.exec_command(cmd="sudo systemctl restart docker", long_running=True)
    else:
        # podman ships in the prerequisite package set (rpm_packages["all"]),
        # so a per-node dnf transaction is CDN-bound waste when the package
        # is already present; rpm -q short-circuits the install (and still
        # self-heals when the image lacks it).
        ceph.exec_command(
            cmd="rpm -q podman || sudo dnf install -y podman", long_running=True
        )

    custom_dict = {}
    if test_data:
        custom_dict = test_data.get("custom_config_dict") or {}
        if not custom_dict and test_data.get("custom-config"):
            custom_dict = parse_custom_config_list(test_data.get("custom-config"))

    # Explicit custom-config hosts (fail hard if credentials missing).
    explicit_hosts = set()
    for key in ("bootstrap-registry", "upgrade-registry"):
        if custom_dict.get(key):
            explicit_hosts.add(custom_dict[key].strip())
    if custom_dict.get("registries"):
        for host in str(custom_dict["registries"]).split(","):
            host = host.strip()
            if host:
                explicit_hosts.add(host)

    # Image hosts inferred from the run (best-effort). Must NOT hard-fail:
    # upstream/quay, ODF-with-podman-auth-file, and public mirrors often have no
    # registries: entry in ~/.cephci.yaml — bootstrap/ODF auth covers those.
    inferred_hosts = set()
    image_ref = config.get("container_image") or ""
    image_host = registry_host_from_image(image_ref) or config.get(
        "ceph_docker_registry"
    )
    if image_host:
        inferred_hosts.add(str(image_host).strip())
    for key, value in custom_dict.items():
        if not key.endswith("_image") or not value:
            continue
        host = registry_host_from_image(str(value))
        if host:
            inferred_hosts.add(host)

    auths = {}

    def _add_best_effort(host, label):
        try:
            reg_args = resolve_registry_login(host)
        except KeyError as err:
            log.warning("Skipping %s registry %s: %s", label, host, err)
            return
        user = reg_args.get("registry-username")
        passwd = reg_args.get("registry-password")
        if not user or not passwd:
            log.warning(
                "Skipping %s registry %s: username/password missing in cephci config",
                label,
                host,
            )
            return
        b64_auth = base64.b64encode(f"{user}:{passwd}".encode("ascii"))
        auths[host] = {"auth": b64_auth.decode("utf-8")}
        log.info("Prepared %s registry auth for %s", label, host)

    # CDN + inferred image hosts: best-effort so missing YAML keys do not abort prereq.
    for host in CDN_REGISTRY_HOSTS:
        _add_best_effort(host, "CDN")
    for host in sorted(inferred_hosts):
        if host in auths:
            continue
        _add_best_effort(host, "image")

    # Explicit hosts from custom-config (required when requested).
    for host in sorted(explicit_hosts):
        if host in auths:
            continue
        try:
            reg_args = resolve_registry_login(host)
        except KeyError as err:
            raise ConfigError(str(err)) from err
        user = reg_args["registry-username"]
        passwd = reg_args["registry-password"]
        b64_auth = base64.b64encode(f"{user}:{passwd}".encode("ascii"))
        auths[host] = {"auth": b64_auth.decode("utf-8")}
        log.info("Prepared auth for registry host %s", host)

    if not auths:
        log.warning(
            "No registry credentials resolved; skipping registry login on %s",
            ceph.hostname,
        )
        return

    auths_dict = {"auths": auths}
    # One exec: root's and the login user's docker config dirs.
    ceph.exec_command(cmd="sudo mkdir -p /root/.docker && mkdir -p ~/.docker")

    if is_unsecured_registry(test_data):
        ceph.exec_command(
            cmd=(
                "echo -e '\\n[[registry]]\\n"
                'location = "registry-proxy.engineering.redhat.com"\\n'
                "insecure = true'"
                " | sudo tee -a /etc/containers/registries.conf"
            )
        )

    auths_file_sudo = ceph.remote_file(
        sudo=True, file_name="/root/.docker/config.json", file_mode="w"
    )
    auths_file = ceph.remote_file(
        file_name="/home/cephuser/.docker/config.json", file_mode="w"
    )
    files = [auths_file_sudo, auths_file]
    for file in files:
        file.write(json.dumps(auths_dict, indent=4))
        file.flush()
        file.close()

    # Cephadm orch pulls use --authfile=/etc/ceph/podman-auth.json (not docker config).
    # Skip when a custom podman-auth-file will be distributed next — that file is
    # the source of truth for multi-registry ODF-style runs.
    if not config.get("podman_auth_file"):
        write_podman_auth_file(ceph, auths)

    log.info(
        "Registry login written on %s for: %s",
        ceph.hostname,
        ", ".join(sorted(auths)),
    )


def update_iptables(node):
    """update ip-tables rules.

    Drop ip-table rule which matches the list of reject entries,
     which ensures no side-effects at Ceph configuration.

     Reference:
     https://docs.ceph.com/en/latest/rados/configuration/network-config-ref/#ip-tables

    Args:
        node: CephNode object
    """
    drop_rules = ["INPUT -j REJECT --reject-with icmp-host-prohibited"]
    try:
        # One exec per rule, no list-rules round-trip first: deleting an
        # absent rule errors, so muzzle it -- a no-op either way.
        for rule in drop_rules:
            node.exec_command(
                cmd=f"$(which iptables) -D {rule} 2>/dev/null",
                sudo=True,
                check_ec=False,
            )
    except Exception as err:
        log.error(f"iptables rpm do not exist... error : {err}")


def workaround_openssl_issue(node) -> None:
    """
    Workaround for the openssl issue in RHEL 9.0
    This is a temporary fix to install openssl-libs package
    for tentacle upstream build.

    NOTE:
        remove this method once the openssl issue resolved in
        upstream tentacle build, https://tracker.ceph.com/issues/71250

    Args:
        node: client node object
    """

    openssl_url = (
        "https://mirror.stream.centos.org/9-stream/BaseOS/"
        "x86_64/os/Packages/openssl-libs-3.5.1-1.el9.x86_64.rpm"
    )
    node.exec_command(cmd=f"wget {openssl_url}", sudo=True, long_running=True)
    node.exec_command(
        cmd="rpm --force -i openssl-libs-3.5.1-1.el9.x86_64.rpm",
        sudo=True,
        long_running=True,
    )
