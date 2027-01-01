"""Compute abstraction for cephci v2 provisioning.

Defines the data model exchanged between the orchestrator (v2/provision.py)
and the provider adapters (v2/compute/<provider>.py), plus the driver
registry. The adapters wrap the provider drivers in ``compute/``.
"""

import re
from dataclasses import dataclass, field
from typing import List, Optional, Type

from v2.exceptions import ConfigError

# Canonical provider names (profile `provider:` / secrets / SUT config keys)
PROVIDERS = ("cloud-ibm", "openshift-rh")


@dataclass
class Flavor:
    """Compute sizing for a VM.

    ``name`` is a provider instance profile (IBM VPC profile like ``bx2-2x8``
    or an OCP Virt ``VirtualMachineClusterInstancetype``). ``cpu``/``ram`` is
    the inline sizing alternative supported by OCP Virt only.
    """

    name: Optional[str] = None
    cpu: Optional[int] = None
    ram: Optional[str] = None


@dataclass
class Storage:
    """Disk layout for a VM."""

    boot_size: Optional[str] = None  # e.g. "100Gi"; None = provider default
    data_size: Optional[str] = None  # e.g. "30Gi"
    data_count: int = 0


@dataclass
class VMSpec:
    """Fully resolved request for a single VM."""

    name: str  # final VM name: <run-id>-<cluster>-<node-group>-<index>
    section: str  # SUT section (ceph, clients, scale, ...)
    cluster: Optional[str]  # cluster name when the section uses one
    node_group: str
    roles: List[str] = field(default_factory=list)
    zone: Optional[str] = None  # provider zone name (e.g. eu-de-1); None = N/A
    image: str = ""  # resolved image name (profile images map value)
    flavor: Flavor = field(default_factory=Flavor)
    networks: List[str] = field(default_factory=list)  # first is primary
    storage: Storage = field(default_factory=Storage)
    userdata: str = ""


@dataclass
class VMRecord:
    """A created VM as recorded in the run inventory."""

    name: str
    id: str
    group: str
    cluster: Optional[str] = None
    roles: List[str] = field(default_factory=list)
    zone: Optional[str] = None
    hostname: str = ""
    ip: str = ""
    public_ip: Optional[str] = None
    image: str = ""
    networks: List[str] = field(default_factory=list)
    volumes: List[dict] = field(default_factory=list)


_QUANTITY_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*([kKmMgGtTpPeE])([iI]?)$")
_BARE_RE = re.compile(r"^(\d+(?:\.\d+)?)$")


def parse_quantity(value) -> int:
    """Parse a size quantity into GiB (rounded up).

    Accepts Kubernetes-style strings (``"100Gi"``, ``"500G"``, ``"1Ti"``)
    and plain numbers (interpreted as GiB).
    Binary suffixes are powers of 1024; decimal suffixes are powers of 1000
    converted up to GiB.
    """
    if isinstance(value, bool):
        raise ConfigError(f"Invalid size quantity: {value!r}")
    if isinstance(value, (int, float)):
        gib = float(value)
    else:
        if not isinstance(value, str):
            raise ConfigError(f"Invalid size quantity: {value!r}")
        text = value.strip()
        bare = _BARE_RE.match(text)
        match = _QUANTITY_RE.match(text)
        if bare:
            gib = float(bare.group(1))
        elif match:
            number, suffix, binary = match.groups()
            size = float(number)
            letter = suffix.lower()
            if binary:  # Ki, Mi, Gi, ... — powers of 1024
                power = "kmgtpe".index(letter) + 1
                gib = size / (1024 ** (3 - power))
            elif letter in ("k", "m"):
                raise ConfigError(f"Size quantity too small for a disk: {value!r}")
            else:  # G, T, P, E — decimal, convert to GiB
                gib = size * 1000 ** ("kmgtpe".index(letter) + 1) / (2**30)
        else:
            raise ConfigError(f"Invalid size quantity: {value!r}")

    if gib <= 0:
        raise ConfigError(f"Size quantity must be positive: {value!r}")
    return int(gib) if gib == int(gib) else int(gib) + 1


def get_driver(provider: str) -> Type:
    """Return the driver class for a canonical provider name."""
    if provider == "cloud-ibm":
        from v2.compute.ibm_vpc import IBMVPCDriver

        return IBMVPCDriver
    if provider == "openshift-rh":
        from v2.compute.openshift import OpenShiftDriver

        return OpenShiftDriver
    raise ConfigError(
        f"Unknown provider: {provider!r}. Known providers: {', '.join(PROVIDERS)}"
    )
