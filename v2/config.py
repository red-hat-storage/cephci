"""Configuration loading, validation, and expansion for v2 provisioning.

Implements the schemas defined in docs/provision.md:

- secrets file (default ``~/.config/cephci/secrets.yaml``)
- provider profile (``conf/compute/<name>.yaml``)
- system under test config (any ``--sut`` path, ``sut:`` document)
- expansion of the SUT config into fully resolved ``VMSpec`` objects
"""

import random
import re
import string
from pathlib import Path
from typing import List, Optional

import yaml

from v2.log import Log

from v2.compute import PROVIDERS, Flavor, Storage, VMSpec, parse_quantity
from v2.exceptions import ConfigError

LOG = Log(__name__)

REPO_ROOT = Path(__file__).resolve().parents[1]
CONF_COMPUTE_DIR = REPO_ROOT / "conf" / "compute"
DEFAULT_SECRETS = Path.home() / ".config" / "cephci" / "secrets.yaml"
RUNS_DIR = "runs"

_NAME_SANITIZE_RE = re.compile(r"[^a-z0-9-]")


def load_yaml(path) -> dict:
    """Load a YAML file, returning {} for empty documents."""
    if not Path(path).is_file():
        raise ConfigError(f"Configuration file not found: {path}")
    try:
        with open(path) as fh:
            doc = yaml.safe_load(fh)
    except yaml.YAMLError as exc:
        raise ConfigError(f"Failed to parse YAML file {path}: {exc}") from exc
    return doc or {}


def load_secrets(path: Optional[str] = None) -> dict:
    """Load the secrets file (path or default location)."""
    secrets_path = Path(path) if path else DEFAULT_SECRETS
    secrets = load_yaml(secrets_path)
    compute = secrets.get("compute")
    if not isinstance(compute, dict):
        raise ConfigError(
            f"{secrets_path}: 'compute' section with 'ssh' and 'providers' is required"
        )
    return secrets


def load_profile(name: str) -> dict:
    """Load a provider profile from conf/compute/<name>.yaml."""
    if not name:
        raise ConfigError("profile name is required (--profile)")
    profile_path = CONF_COMPUTE_DIR / f"{name}.yaml"
    profile = load_yaml(profile_path)
    provider = profile.get("provider")
    if provider not in PROVIDERS:
        raise ConfigError(
            f"{profile_path}: 'provider' must be one of {', '.join(PROVIDERS)}"
        )
    return profile


def load_sut(path: str) -> dict:
    """Load a SUT config; accepts a document with or without 'sut:' root."""
    doc = load_yaml(path)
    if not isinstance(doc, dict):
        raise ConfigError(f"{path}: SUT config must be a mapping")
    sections = doc.get("sut") if isinstance(doc.get("sut"), dict) else doc
    if not sections:
        raise ConfigError(f"{path}: no sections found under 'sut:'")
    return sections


def generate_run_id(base_dir: Optional[Path] = None) -> str:
    """Generate a random 8-character lowercase alphanumeric run-id.

    Regenerates on collision with an existing run directory.
    """
    alphabet = string.ascii_lowercase + string.digits
    while True:
        run_id = "".join(random.choices(alphabet, k=8))
        if not base_dir or not (base_dir / run_id).exists():
            return run_id


def sanitize_name(value: str) -> str:
    """Lowercase and replace non DNS-safe characters with hyphens."""
    sanitized = _NAME_SANITIZE_RE.sub("-", str(value).lower())
    return sanitized.strip("-") or "node"


def inject_ssh_pubkey(userdata: str, pubkey: str) -> str:
    """Inject the SSH public key into the cloud-config users section.

    Appends the key to ``ssh-authorized-keys`` of the ``cephuser`` and
    ``root`` users when present. Returns the original document unchanged
    when it is not parseable YAML or has no matching users. The
    ``#cloud-config`` header (required by cloud-init to detect YAML
    userdata) is preserved on the round-trip.
    """
    if not pubkey:
        return userdata
    try:
        doc = yaml.safe_load(userdata) or {}
    except yaml.YAMLError:
        LOG.warning(
            "userData is not parseable YAML; skipping SSH public key injection"
        )
        return userdata

    if not isinstance(doc, dict) or not isinstance(doc.get("users"), list):
        LOG.warning("userData has no 'users' list; skipping SSH key injection")
        return userdata

    changed = False
    for user in doc["users"]:
        if not isinstance(user, dict) or user.get("name") not in ("cephuser", "root"):
            continue
        keys = user.setdefault("ssh-authorized-keys", [])
        if not isinstance(keys, list):
            keys = user["ssh-authorized-keys"] = [keys]
        if pubkey not in keys:
            keys.append(pubkey)
            changed = True

    if not changed:
        return userdata
    dumped = yaml.safe_dump(doc, sort_keys=False, default_flow_style=False)
    if userdata.lstrip().startswith("#cloud-config"):
        dumped = f"#cloud-config\n{dumped}"
    return dumped


def _resolve_image(images: dict, key: Optional[str], context: str) -> str:
    """Resolve an image key through the profile images map."""
    if key is None:
        if "default" not in images:
            raise ConfigError(f"{context}: profile has no images.default fallback")
        return images["default"]
    if key not in images:
        raise ConfigError(
            f"{context}: image '{key}' not found in profile images "
            f"(known: {', '.join(sorted(images))})"
        )
    return images[key]


def _resolve_flavor(
    group: dict, provider: str, profile: dict, context: str
) -> Flavor:
    """Resolve the compute flavor for the active provider."""
    flavor_cfg = ((group.get("compute") or {}).get("flavor") or {}).get(provider)

    if flavor_cfg is None:
        default_name = (profile.get("vm") or {}).get("profile")
        if not default_name:
            raise ConfigError(
                f"{context}: no flavor for provider '{provider}' and no "
                f"vm.profile default in the profile"
            )
        return Flavor(name=default_name)

    if isinstance(flavor_cfg, str):
        return Flavor(name=flavor_cfg)

    if isinstance(flavor_cfg, dict):
        flavor = Flavor(cpu=flavor_cfg.get("cpu"), ram=flavor_cfg.get("ram"))
        if provider == "cloud-ibm":
            raise ConfigError(
                f"{context}: cloud-ibm requires a named instance profile "
                f"(e.g. bx2-2x8); inline cpu/ram is not supported"
            )
        if not (flavor.cpu and flavor.ram):
            raise ConfigError(
                f"{context}: inline flavor requires both cpu and ram"
            )
        return flavor

    raise ConfigError(f"{context}: invalid flavor specification: {flavor_cfg!r}")


def _resolve_networks(
    roles: List[str], profile_networks: dict, zone_key: Optional[str], context: str
) -> List[str]:
    """Resolve network roles to concrete network names.

    Supports per-zone nested maps (``networks.<zone>.<role>``) and flat maps
    (``networks.<role>``) for providers without zones.
    """
    resolved = []
    for role in roles:
        network = None
        zone_entry = profile_networks.get(zone_key) if zone_key else None
        if isinstance(zone_entry, dict):
            network = zone_entry.get(role)
        if network is None:
            flat_entry = profile_networks.get(role)
            if not isinstance(flat_entry, dict):
                network = flat_entry
        if not network:
            raise ConfigError(
                f"{context}: network role '{role}' not found for zone "
                f"'{zone_key}' in the profile"
            )
        resolved.append(str(network))
    return resolved


def expand_sut(
    sections: dict,
    profile: dict,
    run_id: str,
    cli_image: Optional[str] = None,
    ssh_pubkey: Optional[str] = None,
) -> List[VMSpec]:
    """Expand the SUT config into fully resolved VM specs.

    Args:
        sections:   parsed SUT document (the ``sut:`` mapping)
        profile:    parsed provider profile
        run_id:     run identifier used in VM names
        cli_image:  image key from the CLI (SUT config takes precedence)
        ssh_pubkey: public key contents injected into userData

    Raises:
        ConfigError: on any schema or reference violation (fail fast,
            before any resource is created).
    """
    provider = profile["provider"]
    datacenters = profile.get("datacenters") or {}
    zone_keys = list(datacenters.keys())
    images = profile.get("images") or {}
    profile_networks = profile.get("networks") or {}
    default_userdata = (profile.get("vm") or {}).get("userData", {}).get("default")

    specs: List[VMSpec] = []
    seen_names = set()
    spread_offset = 0

    for section_name, entries in sections.items():
        if not isinstance(entries, list):
            raise ConfigError(f"sut.{section_name}: expected a list of groups")

        for entry in entries:
            if not isinstance(entry, dict) or not entry.get("name"):
                raise ConfigError(
                    f"sut.{section_name}: every entry needs a 'name'"
                )

            if "nodes" in entry:
                cluster = sanitize_name(entry["name"])
                cluster_defaults = entry
                node_groups = entry["nodes"]
                if not isinstance(node_groups, list):
                    raise ConfigError(
                        f"sut.{section_name}.{entry['name']}: 'nodes' must be a list"
                    )
            else:
                cluster = None
                cluster_defaults = {}
                node_groups = [entry]

            for group in node_groups:
                context = f"sut.{section_name}.{entry['name']}"
                if not isinstance(group, dict) or not group.get("name"):
                    raise ConfigError(f"{context}: every node group needs a 'name'")
                group_name = sanitize_name(group["name"])
                context = f"{context}.{group['name']}"
                if cluster:
                    context = f"sut.{section_name}[{cluster}].{group['name']}"

                count = int(group.get("count", 1))
                if count < 1:
                    raise ConfigError(f"{context}: count must be >= 1")

                roles = group.get("role") or []
                if isinstance(roles, str):
                    roles = [roles]

                # Placement: node group -> cluster default -> spread
                placement = (group.get("placement") or {}).get(provider)
                if placement is None:
                    placement = (cluster_defaults.get("placement") or {}).get(provider)
                if placement is not None and placement not in datacenters:
                    raise ConfigError(
                        f"{context}: placement '{placement}' not in profile "
                        f"datacenters (known: {', '.join(zone_keys)})"
                    )

                # Image: node group -> cluster default -> CLI -> images.default
                image_key = group.get("image") or cluster_defaults.get("image")
                if image_key is None:
                    image_key = cli_image
                image = _resolve_image(images, image_key, context)

                flavor = _resolve_flavor(group, provider, profile, context)

                # Networks: provider-keyed roles, default [default]
                network_roles = (group.get("networks") or {}).get(provider) or [
                    "default"
                ]
                if isinstance(network_roles, str):
                    network_roles = [network_roles]

                storage_cfg = group.get("storage") or {}
                boot_size = (storage_cfg.get("boot") or {}).get("size")
                data_cfg = storage_cfg.get("data") or {}
                data_count = int(data_cfg.get("count", 0))
                data_size = data_cfg.get("size")
                if data_count < 0:
                    raise ConfigError(f"{context}: data volume count must be >= 0")
                if data_count and not data_size:
                    raise ConfigError(
                        f"{context}: data volume size is required with count"
                    )
                storage = Storage(
                    boot_size=boot_size, data_size=data_size, data_count=data_count
                )
                for quantity in (boot_size, data_size):
                    if quantity:
                        parse_quantity(quantity)  # validate early

                userdata = group.get("userData") or default_userdata or ""
                if ssh_pubkey:
                    userdata = inject_ssh_pubkey(userdata, ssh_pubkey)

                index_width = max(2, len(str(count - 1)))
                for i in range(count):
                    if placement is not None:
                        zone_key = placement
                    elif zone_keys:
                        zone_key = zone_keys[spread_offset % len(zone_keys)]
                    else:
                        zone_key = None
                    spread_offset += 1

                    if cluster:
                        name = f"{run_id}-{cluster}-{group_name}"
                    else:
                        name = f"{run_id}-{group_name}"
                    name = f"{name}-{str(i).zfill(index_width)}"
                    if name in seen_names:
                        raise ConfigError(
                            f"{context}: duplicate VM name '{name}'; node group "
                            f"names must be unique"
                        )
                    seen_names.add(name)

                    networks = _resolve_networks(
                        network_roles, profile_networks, zone_key, context
                    )
                    specs.append(
                        VMSpec(
                            name=name,
                            section=section_name,
                            cluster=cluster,
                            node_group=group_name,
                            roles=list(roles),
                            zone=datacenters.get(zone_key) if zone_key else None,
                            image=image,
                            flavor=flavor,
                            networks=networks,
                            storage=storage,
                            userdata=userdata,
                        )
                    )

    if not specs:
        raise ConfigError("SUT config expanded to zero VMs")
    return specs
