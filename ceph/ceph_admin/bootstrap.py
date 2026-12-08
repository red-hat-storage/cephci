"""Module that allows QE to interface with cephadm bootstrap CLI."""

import json
import tempfile
from copy import deepcopy
from typing import Dict

from looseversion import LooseVersion

from ceph.ceph_admin.cephadm_ansible import CephadmAnsible
from ceph.utils import (
    get_node_by_id,
    get_public_network,
    get_public_network_ipv6,
    setup_repos,
)
from ceph.waiter import WaitUntil
from cephci.utils.build_info import CephTestManifest
from cli.utilities.utils import enable_fips_mode, is_fips_mode_enabled, reboot_node
from utility.log import Log
from utility.odf_defaults import (
    APPLY_ODF_DEFAULTS_KEY,
    apply_odf_defaults_to_bootstrap_config,
    apply_v2_only_mon_addrs,
    overrides_enabled,
)
from utility.registry_auth import (
    PODMAN_AUTH_PATH,
    merge_auths,
    merge_registry_into_podman_auth,
    read_podman_auth_file,
    registry_login_args_from_podman_auths,
    write_podman_auth_file,
)
from utility.utils import (
    get_rhbuild_major_version,
    ibm_ceph_rpm_version_pin,
    normalize_container_image,
    resolve_registry_host,
    resolve_registry_login,
)

from ..ceph import CommandFailed, ResourceNotFoundError
from ..parallel import parallel_for_nodes
from .common import config_dict_to_string
from .helper import GenerateServiceSpec, create_ceph_config_file, validate_spec_services
from .typing_ import CephAdmProtocol

logger = Log(__name__)

__DEFAULT_CEPH_DIR = "/etc/ceph"
__DEFAULT_CONF_PATH = "/etc/ceph/ceph.conf"
__DEFAULT_KEYRING_PATH = "/etc/ceph/ceph.client.admin.keyring"
__DEFAULT_SSH_PATH = "/etc/ceph/ceph.pub"


def _cephadm_supports_container_auth_json(installer) -> bool:
    """
    Return True if the installed cephadm accepts ``--container-auth-json``.

    Reef/Squid (RH 7.1 / 8.1) cephadm rejects the flag with
    ``unrecognized arguments: --container-auth-json``. Tentacle/9.x+ support it.
    """
    try:
        out, err = installer.exec_command(
            sudo=True,
            cmd="cephadm bootstrap -h",
            check_ec=False,
        )
        help_text = f"{out or ''}{err or ''}"
        return "--container-auth-json" in help_text
    except Exception as exc:
        logger.debug("Could not probe cephadm bootstrap -h: %s", exc)
        return False


def construct_registry(
    cls,
    registry: str,
    json_file: bool = False,
):
    """
    Construct registry credentials for bootstrapping cluster from host-keyed
    ``registries:`` entries in ~/.cephci.yaml.

    Args:
        cls (CephAdmin): class object
        registry (Str): registry hostname (e.g. preprod.icr.io)
        json_file (Bool): registry credentials in JSON file (default:False)

    Example::

        json_file:
            - False : Constructs registry credentials for bootstrap
            - True  : Creates file with registry name attached with it,
                      and saved as /tmp/<registry>.json file.

    Returns:
        constructed string of registry credentials ( Str )
    """
    if not registry:
        raise ValueError(
            "Registry host is required for construct_registry. Pass "
            "--custom-config bootstrap-registry=<host> or use an image with a host."
        )
    reg_args = resolve_registry_login(registry)
    logger.debug("Registry login args for host %r", registry)
    if json_file:
        return _registry_json_cli_string(cls, reg_args)

    return config_dict_to_string(reg_args)


def _registry_json_cli_string(cls, reg_args: dict) -> str:
    """Write a temp registry JSON file and return the ``--registry-json`` CLI fragment."""
    reg = dict((k.lstrip("registry-"), v) for k, v in reg_args.items())
    temp_file = tempfile.NamedTemporaryFile(suffix=".json")
    reg_file = cls.installer.node.remote_file(
        sudo=True, file_name=temp_file.name, file_mode="w"
    )
    reg_file.write(json.dumps(reg, indent=4))
    reg_file.flush()
    return config_dict_to_string({"registry-json": temp_file.name})


def copy_ceph_configuration_files(cls, ceph_conf_args):
    """
    Copy ceph configuration files to ceph default "/etc/ceph" path.

    Args:
        cls (CephAdmin): cephadm instance
        ceph_conf_args (Dict): bootstrap arguments

    Example::

        ceph_conf_args:
            output-dir: "/root/ceph"
            output-keyring : "/root/ceph/ceph.client.admin.keyring"
            output-config : "/root/ceph/ceph.conf"
            output-pub-ssh-key : "/root/ceph/ceph.pub"
            ssh-public-key : "/root/ceph/ceph.pub"

    :Note: we can eliminate this definition when we have support to access
            ceph cli via custom ceph config files.
    """
    ceph_dir = ceph_conf_args.get("output-dir")
    if ceph_dir:
        cls.installer.exec_command(cmd=f"mkdir -p {__DEFAULT_CEPH_DIR}", sudo=True)

    def copy_file(node, src, destination):
        node.exec_command(cmd=f"cp {src} {destination}", sudo=True)

    ceph_files = {
        "output-keyring": __DEFAULT_KEYRING_PATH,
        "output-config": __DEFAULT_CONF_PATH,
        "output-pub-ssh-key": __DEFAULT_SSH_PATH,
        "ssh-public-key": __DEFAULT_SSH_PATH,
    }

    for arg, default_path in ceph_files.items():
        if ceph_conf_args.get(arg):
            copy_file(cls.installer, ceph_conf_args.get(arg), default_path)


def generate_ssl_certificate(cls, dashboard_key, dashboard_crt):
    """
    Construct dashboard key and certificate files for bootstrapping cluster
    with dashboard custom key and certificate files for ssl

    Args:
        cls (CephAdmin): class object
        dashboard_key (Str): path to generate ssl key
        dashboard_crt (Str): path to generate ssl certificate

    Returns:
         constructed string of SSL CLI option (Str)
    """

    # Installing openssl package needed for ssl
    cls.installer.exec_command(
        sudo=True,
        cmd="yum install -y openssl",
    )

    # Generating key and cert using openssl in /home/cephuser
    cls.installer.exec_command(
        sudo=True,
        cmd=f'openssl req -new -nodes -x509 \
            -subj "/O=IT/CN=ceph-mgr-dashboard" -days 3650 \
            -keyout {dashboard_key} \
            -out {dashboard_crt} -extensions v3_ca',
    )
    cert_args = {"dashboard-key": dashboard_key, "dashboard-crt": dashboard_crt}
    return config_dict_to_string(cert_args)


class BootstrapMixin:
    """Add bootstrap support to the child class."""

    def bootstrap(self: CephAdmProtocol, config: Dict):
        """
        Execute cephadm bootstrap with the passed kwargs on the installer node.::

            Bootstrap involves,
              - Creates /etc/ceph directory with permissions
              - CLI creation with bootstrap options with custom/default image
              - Execution of bootstrap command

        Args:
            config (Dict): Key/value pairs passed from the test case.

        Example::

            config:
                command: bootstrap
                base_cmd_args:
                    verbose: true
                args:
                    custom_repo: custom repository path
                    custom_image: <image path> or <boolean>
                    mon-ip: <node_name>
                    mgr-id: <mgr_id>
                    fsid: <id>
                    registry-url: <registry.url.name>
                    registry-json: <registry.url.name>
                    initial-dashboard-user: <admin123>
                    initial-dashboard-password: <admin123>

        custom_image::

            image path: compose path for example alpha build,
                ftp://partners.redhat.com/d960e6f2052ade028fa16dfc24a827f5/rhel-8/Tools/x86_64/os/

            boolean:
                True:   use the latest image from test config
                False:  do not use the latest image from test config,
                        and also indicates usage of default image from cephadm
                        source-code.

            # Install a released version unavailable in CDN
                config:
                  command: bootstrap
                  args:
                    rhcs-version: 5.0
                    release: <ga | z1 | z1-async1>
                    mon-ip: <node-name>
        """
        self.cluster.setup_ssh_keys(config=self.config)

        # Initialize the build manifest object
        manifest_obj = self.config["manifest"]

        # Process the test input
        args = config.get("args")
        custom_repo = args.pop("custom_repo", "")
        custom_image = args.pop("custom_image", True)

        build_type = self.config.get("build_type")
        rhbuild = self.config.get("rhbuild")
        base_url = self.config.get("base_url")
        cloud_type = self.config.get("cloud-type", "openstack")
        ibm_build = self.config.get("ibm_build", False)

        # Support installation of the baseline cluster whose version is not available in
        # CDN. This is primarily used for an upgrade scenario. This support is currently
        # available only for RH network.
        _ceph_version = args.pop("rhcs-version", None)
        _manifest_section = args.pop("release", None)
        _target_platform = args.pop("platform", self.config["platform"])

        # If release section is requested but rhcs-version is not hardcoded in
        # the suite YAML, derive the version dynamically from the job release
        # (self.config["release"] is set by run.py from --rhbuild).
        # This allows upgrade suites to automatically pick up the same-version
        # stable baseline (e.g. 9.2 stable when running against a 9.2 job release)
        # without any hardcoding in the suite YAML.
        if not _ceph_version and _manifest_section:
            _ceph_version = self.config.get("release")
            if not _ceph_version:
                raise ValueError(
                    "release section is set in suite YAML but config['release'] is "
                    "unset — cannot derive baseline version automatically. "
                    "Pass rhcs-version explicitly in the suite YAML."
                )
            logger.info(
                f"rhcs-version not set in suite; deriving baseline version "
                f"{_ceph_version!r} from job release for '{_manifest_section}' section."
            )

        # True when suite YAML pins a baseline via rhcs-version + release (upgrade
        # suites). That pins container_image to the baseline manifest image, which
        # must be passed as --image so registry login matches the pull host.
        baseline_pinned = False
        if _ceph_version and _manifest_section:
            manifest_obj = CephTestManifest(
                product=self.config["product"],
                release=_ceph_version,
                build_type=_manifest_section,
                platform=_target_platform,
            )

            # Guard against invalid downgrade paths.
            # The baseline version (from the manifest section e.g. stable/respin)
            # must be <= the target build version being tested. If the baseline is
            # higher, the upgrade would actually be a downgrade — an unsupported
            # Ceph scenario that produces misleading failures and wastes CI resources.
            # Example of invalid path: baseline 19.2.1-416 (stable) -> target 19.2.1-405 (respin)
            _baseline_ver = manifest_obj.ceph_version
            _target_ver = self.config["manifest"].ceph_version
            if LooseVersion(_baseline_ver) > LooseVersion(_target_ver):
                raise RuntimeError(
                    f"Invalid upgrade path detected — aborting. "
                    f"Baseline '{_manifest_section}' build ({_baseline_ver}) is higher "
                    f"than the target build ({_target_ver}). "
                    f"This is a downgrade, which is not a supported Ceph upgrade "
                    f"scenario. Skipping upgrade suite to avoid misleading failures."
                )
            logger.info(
                f"Upgrade path validated: baseline {_baseline_ver} -> target {_target_ver}."
            )

            self.config["base_url"] = manifest_obj.repository
            self.config["container_image"] = manifest_obj.ceph_image
            rhbuild = f"{manifest_obj.ceph_version}-{manifest_obj.platform}"
            base_url = manifest_obj.repository
            baseline_pinned = True

        self.cluster.rhcs_version = manifest_obj.release

        if build_type == "upstream" or manifest_obj.product == "community":
            self.setup_upstream_repository()
        elif build_type == "cdn" or custom_repo.lower() == "cdn":
            # Keep --image when an upgrade suite pinned a baseline image; otherwise
            # registry login follows the baseline host (e.g. registry.stage.redhat.io)
            # while cephadm pulls the default CDN image and fails auth (RH 3440).
            if not baseline_pinned:
                custom_image = False
            self.cluster.use_cdn = True
            self.set_cdn_tool_repo(_ceph_version, manifest_obj)
        elif build_type == "released" and base_url == manifest_obj.repository:
            if not baseline_pinned:
                custom_image = False
            else:
                logger.info(
                    "Baseline pinned via suite (%s/%s); keeping --image %s",
                    _ceph_version,
                    _manifest_section,
                    self.config.get("container_image"),
                )
            self.cluster.use_cdn = True
            self.set_cdn_tool_repo(manifest_obj)
        elif custom_repo:
            self.set_tool_repo(repo=custom_repo)
        else:
            parallel_for_nodes(
                self.cluster.get_nodes(),
                lambda node: setup_repos(
                    ceph=node,
                    base_url=base_url,
                    platform=manifest_obj.platform,
                    repos=["Tools"],
                    cloud_type=cloud_type,
                    ibm_build=ibm_build,
                ),
                self.config,
            )

        ansible_run = config.get("cephadm-ansible", None)
        if ansible_run:
            cephadm_ansible = CephadmAnsible(cluster=self.cluster)
            cephadm_ansible.execute_playbook(
                playbook=ansible_run["playbook"],
                extra_vars=ansible_run.get("extra-vars"),
                extra_args=ansible_run.get("extra-args"),
            )
        elif base_url != manifest_obj.repository:
            self.install()
        else:
            _os_major = manifest_obj.platform.split("-")[-1]
            _ceph_version = manifest_obj.ceph_version
            if build_type == "upstream" or manifest_obj.product == "community":
                _rpm_version = f"{_ceph_version}*"
            else:
                # IBM Storage Ceph: 2:VR.elNcp (epoch + cp retained for 21.x)
                _rpm_version = ibm_ceph_rpm_version_pin(_ceph_version, _os_major)

            self.install(**{"rpm_version": _rpm_version})

        cmd = "cephadm"
        if config.get("base_cmd_args"):
            cmd += config_dict_to_string(config["base_cmd_args"])

        if custom_image:
            if isinstance(custom_image, str):
                image_ref = normalize_container_image(custom_image)
            else:
                image_ref = normalize_container_image(
                    self.config.get("container_image")
                )
            cmd += f" --image {image_ref}"

        cmd += " bootstrap"

        # Construct registry credentials as string or json.
        # Prefer --custom-config bootstrap-registry=<host>; else image host.
        # Suite registry-json only selects JSON credential form (not the login host).
        # Suites often hardcode registry-json: registry.redhat.io; using that as the
        # login host would break IBM pulls (e.g. preprod.icr.io image + RH auth).
        #
        # Prefer --container-auth-json /etc/ceph/podman-auth.json when present AND
        # the installed cephadm supports the flag (Tentacle/9.x+). Reef/Squid
        # (RH 7.1 / 8.1) reject it: ``unrecognized arguments: --container-auth-json``
        # (RH sanity 137 / 284). In that case fall back to --registry-json and
        # restore the multi-registry authfile after bootstrap (which otherwise
        # seeds only the bootstrap host and breaks CDN monitoring pulls).
        args.pop("registry-url", None)
        registry_json = args.pop("registry-json", None)
        use_podman_auth = self.config.get("podman_auth_file")
        # Snapshot multi-registry auth before bootstrap may overwrite it.
        saved_podman_auths = read_podman_auth_file(self.installer.node)
        supports_container_auth = _cephadm_supports_container_auth_json(self.installer)
        use_container_auth_json = (use_podman_auth or bool(saved_podman_auths)) and (
            supports_container_auth
        )

        if custom_image and isinstance(custom_image, str):
            image_ref = normalize_container_image(custom_image)
        else:
            image_ref = normalize_container_image(self.config.get("container_image"))

        overrides = self.config.get("overrides") or {}
        registry_url = resolve_registry_host(
            overrides=overrides,
            image=image_ref,
            key="bootstrap-registry",
        )

        # When install_prereq wrote /etc/ceph/podman-auth.json (CDN + image host),
        # merge the bootstrap registry in case it was missing — including on the
        # Reef/Squid fallback path so restore keeps the baseline host. Do NOT
        # mutate an explicit podman-auth-file (ODF): that file is the source of truth.
        if registry_url and not use_podman_auth and saved_podman_auths:
            try:
                reg_args = resolve_registry_login(registry_url)
                merge_registry_into_podman_auth(
                    self.installer.node,
                    registry_url,
                    reg_args.get("registry-username"),
                    reg_args.get("registry-password"),
                )
                saved_podman_auths = read_podman_auth_file(self.installer.node)
            except KeyError as err:
                logger.warning(
                    "Could not merge bootstrap registry %s into %s: %s",
                    registry_url,
                    PODMAN_AUTH_PATH,
                    err,
                )
            else:
                # Surface real podman errors (auth vs missing tag) before
                # cephadm swallows them into a one-line Failed command
                # (RH sanity 1170 / stage registry pulls). The pre-pull is
                # diagnostic only: bootstrap performs its own pull, so a
                # possibly transient failure here must not abort it.
                if image_ref and isinstance(image_ref, str):
                    logger.info(
                        "Pre-pulling bootstrap image via %s: %s",
                        PODMAN_AUTH_PATH,
                        image_ref,
                    )
                    try:
                        self.installer.exec_command(
                            sudo=True,
                            cmd=(
                                f"podman pull --authfile={PODMAN_AUTH_PATH} "
                                f"{image_ref}"
                            ),
                            timeout=600,
                            check_ec=True,
                        )
                    except CommandFailed as err:
                        logger.error(
                            "Pre-pull of the bootstrap image %s failed: %s. "
                            "Continuing with bootstrap; cephadm performs its "
                            "own pull and fails definitively there if the "
                            "credentials or the image reference are wrong.",
                            image_ref,
                            err,
                        )

        if use_container_auth_json:
            cmd += f" --container-auth-json {PODMAN_AUTH_PATH}"
            logger.info(
                "Passing --container-auth-json %s to cephadm bootstrap "
                "(podman-auth-file=%s)",
                PODMAN_AUTH_PATH,
                bool(use_podman_auth),
            )
        else:
            if (use_podman_auth or saved_podman_auths) and not supports_container_auth:
                logger.info(
                    "cephadm lacks --container-auth-json; falling back to "
                    "registry-json/url and will restore multi-registry %s "
                    "after bootstrap",
                    PODMAN_AUTH_PATH,
                )
            logger.info(
                "Using registry host %r for bootstrap login "
                "(bootstrap-registry / image host)",
                registry_url,
            )

            if not registry_url:
                logger.warning(
                    "No registry host resolved; "
                    "skipping registry credentials on bootstrap"
                )
            else:
                # Prefer credentials already present in podman-auth (ODF pull-secret
                # / multi-registry file) over ~/.cephci.yaml on the fallback path.
                auths_for_fallback = saved_podman_auths
                if use_podman_auth and not auths_for_fallback:
                    auths_for_fallback = read_podman_auth_file(self.installer.node)

                podman_reg_args = registry_login_args_from_podman_auths(
                    auths_for_fallback, registry_url
                )
                if podman_reg_args:
                    cmd += _registry_json_cli_string(self, podman_reg_args)
                elif use_podman_auth:
                    raise RuntimeError(
                        f"cephadm lacks --container-auth-json and podman-auth-file "
                        f"has no credentials for bootstrap registry "
                        f"{registry_url!r}. Add that host to the pull-secret or "
                        f"use Tentacle/9.x+ cephadm."
                    )
                else:
                    # Public hosts (e.g. quay.io/rhceph-ci digests) need no login.
                    # Missing registries: entry must not abort bootstrap — pull
                    # anonymously (RH BVT 536).
                    try:
                        if registry_json is not None:
                            cmd += construct_registry(
                                self, registry_url, json_file=True
                            )
                        else:
                            cmd += construct_registry(self, registry_url)
                    except KeyError as err:
                        logger.warning(
                            "No credentials for registry %r in ~/.cephci.yaml (%s); "
                            "bootstrapping without registry login "
                            "(anonymous/public pull)",
                            registry_url,
                            err,
                        )

        # Generate dashboard certificate and key if bootstrap cli
        # have this options as dashboard-key and dashboard-crt
        dashboard_key_path = args.pop("dashboard-key", False)
        dashboard_cert_path = args.pop("dashboard-crt", False)

        if dashboard_cert_path and dashboard_key_path:
            cmd += generate_ssl_certificate(
                self, dashboard_key_path, dashboard_cert_path
            )

        # To be generic, the mon-ip contains the global node name. Here, we replace the
        # name with the IP address. The replacement allows us to be inline with the
        # CLI option.

        # Todo: need to switch installer node on any other node name provided
        #       other than installer node
        mon_node = get_node_by_id(
            self.cluster, args.pop("mon-ip", self.installer.node.shortname)
        )
        if not mon_node:
            raise ResourceNotFoundError(f"Unknown {mon_node} node name.")
        # Use IPv6 for mon only when requested and available (OpenStack dual-stack)
        use_ipv6 = getattr(self.cluster, "use_ipv6", False)
        mon_ip = getattr(mon_node, "ipv6_address", None) if use_ipv6 else None
        if mon_ip is None:
            mon_ip = mon_node.ip_address
        cmd += f" --mon-ip {mon_ip}"

        # Bootstrap with Ceph service specification
        specs = args.get("apply-spec")
        if specs:
            args["apply-spec"] = GenerateServiceSpec(
                node=self.installer, cluster=self.cluster, specs=specs
            ).create_spec_file()

        # Opt-in ODF/Rook-like defaults via --custom-config apply-odf-defaults=true
        # Merges into args.config before INI render so mon_osd_*_ratio seeds OSDMap.
        apply_odf_defaults_to_bootstrap_config(
            args, overrides=self.config.get("overrides")
        )

        # Bootstrap with ceph config options like ceph.conf file
        conf = args.get("config")
        if conf:
            args["config"] = create_ceph_config_file(node=self.installer, config=conf)

        cmd += config_dict_to_string(args)

        # Todo: This patch is specific to 5.1 release,
        #   should be removed for next 5.x development builds or release.
        if rhbuild.split("-")[0] in ["5.1", "5.2"]:
            cmd += " --yes-i-know"

        # IBM Storage Ceph 9.1 and greater would require to accept the license
        # There is '--automatically-accept-license' option
        if manifest_obj.product == "ibm" and LooseVersion(
            str(manifest_obj.release)
        ) >= LooseVersion("9.1"):
            if "automatically-accept-license" not in cmd:
                cmd += " --automatically-accept-license"

        try:
            out, err = self.installer.exec_command(
                sudo=True,
                cmd=cmd,
                timeout=600,
                check_ec=True,
            )

            # Silence the alerts to prevent downstream tests erroring when
            # callhome
            if (
                manifest_obj.product == "ibm"
                and LooseVersion(str(manifest_obj.release)) >= LooseVersion("9.1")
                and "call-home" not in cmd
            ):
                self.shell(
                    args=["ceph", "orch", "accept", "call-home-enabled"], timeout=60
                )

            logger.info("Bootstrap output : %s", out)
            logger.error("Bootstrap error: %s", err)
        finally:
            # Reef/Squid bootstrap --registry-json overwrites podman-auth.json with a
            # single host. Merge the pre-bootstrap multi-registry snapshot with the
            # post-bootstrap file (current wins) so CDN hosts return and the baseline
            # host bootstrap just seeded is kept.
            if saved_podman_auths and not use_container_auth_json:

                def _restore_podman_auth(node):
                    try:
                        current = read_podman_auth_file(node)
                        merged = merge_auths(saved_podman_auths, current)
                        write_podman_auth_file(node, merged)
                    except Exception as restore_err:
                        logger.warning(
                            "Failed to restore %s on %s: %s",
                            PODMAN_AUTH_PATH,
                            getattr(node, "hostname", node),
                            restore_err,
                        )

                parallel_for_nodes(
                    self.cluster.get_nodes(ignore="client"),
                    _restore_podman_auth,
                    self.config,
                )

        # --skip-ssh does not write /etc/ceph/ceph.pub. A normal bootstrap
        # distributes that key so later host adds can use it.
        if args.get("skip-ssh"):
            logger.info(
                "skip-ssh bootstrap did not create /etc/ceph/ceph.pub; "
                "not distributing the cephadm public key"
            )
        else:
            # The path to ssh public key mentioned in either output-pub-ssh-key or
            # ssh-public-key options will be considered for distributing the ssh public key,
            # if these are not specified, then the default ssh key path /etc/ceph/ceph.pub
            # will be considered.
            self.distribute_cephadm_gen_pub_key(
                args.get("output-pub-ssh-key") or args.get("ssh-public-key")
            )

        # Copy all the ceph configuration files to default path /etc/ceph
        # if they are already not present in the default path
        copy_ceph_configuration_files(self, args)

        # We are forcing custom images by default
        images_dict: dict[str, str] = deepcopy(manifest_obj.custom_images)

        # Ignore if CDN is provided
        if build_type == "released" or custom_repo.lower() == "cdn":
            images_dict = {}

        # Honor CLI passed arguments as it has the highest precendence
        if not _ceph_version and self.config["overrides"]:
            images_dict = dict()
            for key, value in self.config["overrides"].items():
                if not key.endswith("_image"):
                    continue

                images_dict[key] = normalize_container_image(value)

        ignore_images = ["cephcsi", "nvmeof_cli", "crimson"]
        check_ignored_images = lambda image: image in ignore_images
        for image, value in images_dict.items():
            _image = image.removesuffix("_image")
            if check_ignored_images(_image):
                continue
            value = normalize_container_image(value)
            cmd = "cephadm shell -- ceph config set mgr"
            cmd += f" mgr/cephadm/container_image_{_image} {value}"
            self.installer.exec_command(sudo=True, cmd=cmd)

        # Set public and cluster networks if provided.
        # https://docs.ceph.com/en/latest/rados/configuration/network-config-ref/
        public_nws = self.cluster.get_public_networks()
        cluster_nws = self.cluster.get_cluster_networks()

        # Todo: Temporary fix issue for RHCEPHQE-6072
        # Todo: get network address(es) from node rather than config.
        # Todo: remove this code commit once we have network config from node_obj.
        if config.get("update_public_nw", True):
            public_nws = ",".join(
                [public_nws, get_public_network(self.cluster.get_nodes())]
            )
            # Append IPv6 public networks only when requested and available
            if getattr(self.cluster, "use_ipv6", False):
                ipv6_nws = get_public_network_ipv6(self.cluster.get_nodes())
                if ipv6_nws:
                    public_nws = ",".join([public_nws, ipv6_nws])
            public_nws = ",".join(filter(lambda x: x, list(set(public_nws.split(",")))))

        if public_nws:
            # public network config level has been changed to 'global' instead of 'mon'
            # Refer below bug trackers for respective releases and more context:
            # - 6.1z1: https://bugzilla.redhat.com/show_bug.cgi?id=2156919
            # - 6.1z9: https://bugzilla.redhat.com/show_bug.cgi?id=2314604
            # - 7.1z3: https://bugzilla.redhat.com/show_bug.cgi?id=2314606
            # - 8.0: https://bugzilla.redhat.com/show_bug.cgi?id=2314438
            # - https://access.redhat.com/solutions/7088483
            config_level = (
                "global" if get_rhbuild_major_version(rhbuild) >= 6 else "mon"
            )
            self.shell(
                args=[
                    "ceph",
                    "config",
                    "set",
                    f"{config_level} public_network",
                    public_nws,
                ]
            )
        if cluster_nws:
            self.shell(
                args=["ceph", "config", "set", "global cluster_network", cluster_nws]
            )

        # validate spec file
        if specs:
            validate_spec_services(
                self.installer, specs=specs, rhcs_version=self.cluster.rhcs_version
            )

        # ODF-style v2-only monmap (requires live mon after bootstrap)
        overrides = (self.config or {}).get("overrides") or {}
        if overrides_enabled(overrides, APPLY_ODF_DEFAULTS_KEY):
            logger.info(
                "Applying v2-only mon addrs after bootstrap "
                "(--custom-config apply-odf-defaults=true)"
            )
            failures = apply_v2_only_mon_addrs(self.shell)
            if failures:
                raise CommandFailed(
                    "v2-only mon set-addrs failed: " + "; ".join(failures)
                )

        return out, err

    def register_ssh_key(self, config: Dict = None):
        """Create an orchestrator SSH key and install it on the cluster nodes.

        bootstrap --skip-ssh does not write /etc/ceph/ceph.pub and does not
        store a private key on the mgr. ceph orch host add uses that key
        (CephadmOrchestrator.tkey), so it has to be created and placed in
        authorized_keys before the host add.
        """
        priv = "/etc/ceph/cephadm-ssh"
        pub = f"{priv}.pub"
        logger.info("Generating orchestrator SSH key at %s", priv)
        self.installer.exec_command(
            sudo=True,
            cmd=(
                f"rm -f {priv} {pub} && "
                f"ssh-keygen -t ed25519 -N '' -f {priv} && "
                f"chmod 600 {priv}"
            ),
        )
        self.distribute_cephadm_gen_pub_key(ssh_key_path=pub)
        # cephadm shell uses the cluster config directory as /etc/ceph, so the
        # host key is not visible there. Mount each file in explicitly.
        for host_path, container_path, kind in (
            (priv, "/mnt/cephadm-ssh", "priv-key"),
            (pub, "/mnt/cephadm-ssh.pub", "pub-key"),
        ):
            self.installer.exec_command(
                sudo=True,
                cmd=(
                    f"cephadm shell --mount {host_path}:{container_path} -- "
                    f"ceph cephadm set-{kind} -i {container_path}"
                ),
            )
        logger.info("Orchestrator SSH key is registered and installed on the nodes")

    def register_fips_ssh_key(self, config: Dict = None):
        """Install an ECDSA P-256 orchestrator key before kernel FIPS is enabled.

        After fips=1 the mgr cannot load the OpenSSH key written at bootstrap.
        Hosts then stay Offline and upgrade start stops before the license
        MD5 check. Register this key while FIPS is still off.
        """
        priv = "/etc/ceph/cephadm-ssh"
        pub = f"{priv}.pub"
        logger.info("Generating ECDSA orchestrator SSH key at %s", priv)
        self.installer.exec_command(
            sudo=True,
            cmd=(
                f"rm -f {priv} {pub} && "
                f"ssh-keygen -t ecdsa -b 256 -N '' -f {priv} && "
                f"chmod 600 {priv}"
            ),
        )
        self.distribute_cephadm_gen_pub_key(ssh_key_path=pub)
        # cephadm shell uses the cluster config directory as /etc/ceph, so the
        # host key is not visible there. Mount each file in explicitly.
        for host_path, container_path, kind in (
            (priv, "/mnt/cephadm-ssh", "priv-key"),
            (pub, "/mnt/cephadm-ssh.pub", "pub-key"),
        ):
            self.installer.exec_command(
                sudo=True,
                cmd=(
                    f"cephadm shell --mount {host_path}:{container_path} -- "
                    f"ceph cephadm set-{kind} -i {container_path}"
                ),
            )
        logger.info("ECDSA orchestrator SSH key is registered")

    def enable_kernel_fips(self, config: Dict = None):
        """Set kernel fips=1 on each cluster node and reboot.

        Only the kernel boot argument is set. The crypto policy is left
        unchanged, and dracut is not run.
        """
        nodes = self.cluster.get_nodes(ignore="client")
        installer = self.installer
        ordered = [
            node
            for node in nodes
            if node.ip_address != installer.ip_address
            and node.hostname != installer.hostname
        ]
        ordered.append(installer)
        for node in ordered:
            logger.info("Enabling kernel fips=1 on %s", node.hostname)
            if not enable_fips_mode(node):
                raise CommandFailed(f"Failed to set fips=1 on {node.hostname}")
            if not reboot_node(node):
                raise CommandFailed(f"Node {node.hostname} did not return after reboot")
            if not is_fips_mode_enabled(node):
                raise CommandFailed(f"fips_enabled is not 1 on {node.hostname}")
        self._wait_for_hosts_online()

    def _wait_for_hosts_online(self, timeout: int = 600, interval: int = 20):
        """Poll ceph orch host ls until no host is Offline."""
        cmd = "cephadm shell -- ceph orch host ls --format json"
        for wait in WaitUntil(timeout=timeout, interval=interval):
            try:
                out, _ = self.installer.exec_command(sudo=True, cmd=cmd)
                offline = self._offline_hosts(out)
            except (CommandFailed, json.JSONDecodeError, ValueError) as err:
                logger.info("ceph orch host ls is not ready, retrying: %s", err)
                continue
            if not offline:
                logger.info("All orchestrator hosts are online")
                return
            logger.info("Hosts still offline: %s", ", ".join(offline))
        if wait.expired:
            raise CommandFailed(
                "Hosts stayed offline after fips=1. Upgrade start was not run."
            )

    @staticmethod
    def _offline_hosts(host_ls_out: str):
        text = (host_ls_out or "").strip()
        start = text.find("[")
        if start < 0:
            start = text.find("{")
        if start < 0:
            return ["host ls returned no JSON"]
        payload, _ = json.JSONDecoder().raw_decode(text[start:])
        if isinstance(payload, dict):
            payload = payload.get("hosts", [])
        if not payload:
            return ["no hosts reported"]
        offline = []
        for host in payload:
            status = str(host.get("status") or "")
            if "offline" in status.lower():
                offline.append(host.get("hostname") or status)
        return offline

    def fips_upgrade_start(self, config: Dict = None):
        """Start an upgrade to the IBM 9.2 nightly image.

        The target is independent of the cluster --build. A non-zero exit
        fails the test. On an unfixed mgr this is the license MD5 ValueError.
        """
        manifest = CephTestManifest(
            product="ibm",
            release="9.2",
            build_type="nightly",
            platform="rhel-10",
        )
        image = manifest.ceph_image
        logger.info("Starting upgrade to %s (ceph %s)", image, manifest.ceph_version)
        out, err = self.installer.exec_command(
            sudo=True,
            cmd=(
                "cephadm shell -- ceph orch upgrade start "
                f"--image {image} --automatically-accept-license"
            ),
        )
        logger.info("Upgrade start output: %s %s", out, err)
