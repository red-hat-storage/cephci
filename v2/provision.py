"""CLI entry point and orchestration for v2 provisioning.

Usage::

    python -m v2.provision --profile <name> --sut <file> [options] create
    python -m v2.provision --profile <name> [--run-id <id>] delete

See docs/provision.md for the configuration schemas.
"""

import argparse
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, fields
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

import yaml

from v2.log import Log

from v2.compute import VMRecord, get_driver
from v2.config import (
    RUNS_DIR,
    expand_sut,
    generate_run_id,
    load_profile,
    load_secrets,
    load_sut,
)
from v2.exceptions import ProvisionError

LOG = Log(__name__)

SSH_USER = "cephuser"
MAX_PARALLEL_CREATES = 5


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="provision",
        description="Create or delete the cephci system under test environment",
    )
    parser.add_argument(
        "--profile",
        required=True,
        help="provider profile name (file in conf/compute/, no extension)",
    )
    parser.add_argument(
        "--sut",
        help="path to the SUT config (required for create)",
    )
    parser.add_argument(
        "--secrets",
        help="path to secrets file (default: ~/.config/cephci/secrets.yaml)",
    )
    parser.add_argument(
        "--image",
        help="image key fallback for node groups that do not pin one",
    )
    parser.add_argument(
        "--run-id",
        help="run identifier (default: random 8-character string)",
    )
    parser.add_argument(
        "--output",
        help="inventory output path (default: runs/<run-id>/inventory.yaml)",
    )
    parser.add_argument(
        "--inventory",
        help="inventory file for delete (default: runs/<run-id>/inventory.yaml)",
    )
    parser.add_argument(
        "action",
        choices=["create", "delete"],
        help="operation to perform",
    )
    return parser


def _read_ssh_pubkey(secrets: dict) -> str:
    """Read the SSH public key contents from the secrets file reference."""
    path = ((secrets.get("compute") or {}).get("ssh") or {}).get("public")
    if not path:
        LOG.warning("compute.ssh.public not set in secrets; skipping key injection")
        return ""
    key_path = Path(path).expanduser()
    if not key_path.is_file():
        raise ProvisionError(f"SSH public key not found: {key_path}")
    return key_path.read_text().strip()


def _record_from_dict(node: dict) -> VMRecord:
    """Build a VMRecord from an inventory node entry."""
    known = {f.name for f in fields(VMRecord)}
    return VMRecord(**{k: v for k, v in node.items() if k in known})


def _build_inventory(
    run_id: str,
    provider: str,
    profile_name: str,
    sut_path: str,
    records: List[VMRecord],
    secrets: dict,
    dns_zone: str,
) -> dict:
    inventory = {
        "run-id": run_id,
        "provider": provider,
        "profile": profile_name,
        "sut": sut_path,
        "created-at": datetime.now(timezone.utc).isoformat(),
        "ssh": {
            "user": SSH_USER,
            "private-key": (secrets.get("compute") or {}).get("ssh", {}).get(
                "private"
            ),
        },
        "nodes": [asdict(record) for record in records],
        "dns": [],
    }
    if provider == "cloud-ibm" and dns_zone:
        inventory["dns"] = [
            {"record": record.hostname, "type": "A", "zone": dns_zone}
            for record in records
            if record.hostname
        ]
    return inventory


def cmd_create(args: argparse.Namespace) -> int:
    """Expand the SUT config and create every VM in parallel."""
    if not args.sut:
        raise ProvisionError("--sut is required for create")

    secrets = load_secrets(args.secrets)
    profile = load_profile(args.profile)
    provider = profile["provider"]

    runs_dir = Path(RUNS_DIR)
    run_id = args.run_id or generate_run_id(runs_dir)
    if args.run_id and (runs_dir / run_id / "inventory.yaml").exists():
        raise ProvisionError(
            f"run-id '{run_id}' already has an inventory; use delete first "
            f"or pass a different --run-id"
        )

    sections = load_sut(args.sut)
    ssh_pubkey = _read_ssh_pubkey(secrets)
    specs = expand_sut(
        sections,
        profile,
        run_id=run_id,
        cli_image=args.image,
        ssh_pubkey=ssh_pubkey or None,
    )
    LOG.info(
        f"Run {run_id}: creating {len(specs)} VM(s) on provider '{provider}' "
        f"from profile '{args.profile}'"
    )

    driver_cls = get_driver(provider)
    driver = driver_cls(secrets, profile)

    records: List[VMRecord] = []
    failures: List[str] = []
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_CREATES) as executor:
        futures = {executor.submit(driver.create_vm, spec): spec for spec in specs}
        for future in as_completed(futures):
            spec = futures[future]
            try:
                record = future.result()
                records.append(record)
                LOG.info(f"Created {record.name} ({record.ip})")
            except Exception as exc:  # noqa
                failures.append(spec.name)
                LOG.error(f"Failed to create {spec.name}: {exc}", exc_info=True)

    # Deterministic ordering matching the spec order
    by_name = {r.name: r for r in records}
    ordered = [by_name[s.name] for s in specs if s.name in by_name]

    inventory = _build_inventory(
        run_id,
        provider,
        args.profile,
        args.sut,
        ordered,
        secrets,
        (profile.get("dns") or {}).get("zone") or "",
    )

    output = Path(args.output) if args.output else runs_dir / run_id / "inventory.yaml"
    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "w") as fh:
        yaml.safe_dump(inventory, fh, sort_keys=False)
    LOG.info(f"Inventory written to {output}")

    if failures:
        LOG.error(
            f"Run {run_id}: {len(failures)} of {len(specs)} VM(s) failed: "
            f"{', '.join(failures)}. Created resources remain; delete with "
            f"'--run-id {run_id} delete'."
        )
        return 1

    LOG.info(f"Run {run_id}: environment created successfully")
    return 0


def cmd_delete(args: argparse.Namespace) -> int:
    """Delete a run using its inventory, falling back to name patterns."""
    run_id = args.run_id
    inventory_path: Optional[Path]
    if args.inventory:
        inventory_path = Path(args.inventory)
    elif run_id:
        inventory_path = Path(RUNS_DIR) / run_id / "inventory.yaml"
    else:
        inventory_path = None
    if not run_id and not inventory_path:
        raise ProvisionError("delete requires --run-id or --inventory")

    secrets = load_secrets(args.secrets)
    profile = load_profile(args.profile)
    driver = get_driver(profile["provider"])(secrets, profile)

    if inventory_path and inventory_path.is_file():
        with open(inventory_path) as fh:
            inventory = yaml.safe_load(fh) or {}
        nodes = inventory.get("nodes") or []
        LOG.info(
            f"Deleting {len(nodes)} VM(s) from inventory {inventory_path}"
        )
        failures = []
        for node in reversed(nodes):
            record = _record_from_dict(node)
            try:
                driver.delete_vm(record)
                LOG.info(f"Deleted {record.name}")
            except Exception as exc:  # noqa
                failures.append(record.name)
                LOG.error(f"Failed to delete {record.name}: {exc}", exc_info=True)
        if failures:
            LOG.error(f"Failed to delete: {', '.join(failures)}")
            return 1
        LOG.info(f"Run {inventory.get('run-id', run_id)} deleted")
        return 0

    if not run_id:
        raise ProvisionError(
            f"inventory not found at {inventory_path} and no --run-id given "
            f"for pattern fallback"
        )
    LOG.warning(
        f"Inventory not found at {inventory_path}; falling back to "
        f"name-pattern cleanup for '{run_id}-*'"
    )
    driver.delete_by_pattern(run_id)
    LOG.info(f"Pattern cleanup for run {run_id} completed")
    return 0


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.action == "create":
            return cmd_create(args)
        return cmd_delete(args)
    except ProvisionError as exc:
        LOG.error(exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
