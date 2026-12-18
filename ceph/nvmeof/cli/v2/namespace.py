from ceph.nvmeof.cli.v2.base_cli import BaseCLI

from .common import substitute_keys


def _normalize_auto_visible_args(args: dict) -> dict:
    """Rewrite legacy auto-visible values to CephBool equals form.

    Suite YAML and older callers pass ``auto-visible: yes|no``,
    ``auto_visible: true|false``, or ``auto-visible-true/false`` flags.
    The CLI rejects a separate token after ``--auto_visible``
    (``Duplicate argument 'nsid'`` / ``Unexpected argument 'false'``).
    Emit a key that ``config_dict_to_string`` renders as
    ``--auto-visible=true|false``.
    """
    out = dict(args)
    visible = None
    for key in (
        "auto-visible",
        "auto_visible",
        "auto-visible-true",
        "auto-visible-false",
        "auto_visible-true",
        "auto_visible-false",
        "auto-visible=true",
        "auto-visible=false",
    ):
        if key not in out:
            continue
        value = out.pop(key)
        if key.endswith("=true") or key.endswith("-true"):
            visible = True
        elif key.endswith("=false") or key.endswith("-false"):
            visible = False
        elif isinstance(value, bool):
            visible = value
        else:
            visible = str(value).strip().lower() in ("yes", "true", "1")
    if visible is not None:
        out["auto-visible=true" if visible else "auto-visible=false"] = True
    return out


KEY_MAP = {
    "size": "rbd_image_size",
    # TODO : Fix this once BZ is resolved https://bugzilla.redhat.com/show_bug.cgi?id=2402045
    "auto-resize-enabled-true": "auto-resize-enabled=true",
    "auto-resize-enabled-false": "auto-resize-enabled=false",
}

# Ceph CLI treats --force as a valued bool on several ns commands; bare --force
# consumes the next arg (e.g. --gw_group). Map to --force=true like subsystem.del.
FORCE_KEY_MAP = {
    "force": "force=true",
}


class Namespace:
    """NVMeoF Namespace operations."""

    def __init__(self, base: BaseCLI) -> None:
        self.base = base
        self.name = "ns"

    def add(self, **kwargs):
        """Adds namespace for subsystem."""
        return self.base.run_nvme_cli(self.name, "add", **kwargs)

    @substitute_keys(FORCE_KEY_MAP)
    def add_host(self, **kwargs):
        """Add a host to a namespace."""
        return self.base.run_nvme_cli(self.name, "add_host", **kwargs)

    def change_load_balancing_group(self, **kwargs):
        """Change LB Group Id for namespace under subsystem."""
        return self.base.run_nvme_cli(
            self.name, "change_load_balancing_group", **kwargs
        )

    def change_location(self, **kwargs):
        """Change location for namespace under subsystem."""
        return self.base.run_nvme_cli(self.name, "change_location", **kwargs)

    @substitute_keys(FORCE_KEY_MAP)
    def change_visibility(self, **kwargs):
        """Change visibility for namespace under subsystem.

        Normalizes legacy ``auto-visible`` / ``auto_visible`` yes|no|true|false
        values to ``--auto-visible=true|false`` before the CLI call.
        """
        args = kwargs.get("args")
        if isinstance(args, dict):
            kwargs["args"] = _normalize_auto_visible_args(args)
        return self.base.run_nvme_cli(self.name, "change_visibility", **kwargs)

    @substitute_keys(FORCE_KEY_MAP)
    def delete(self, **kwargs):
        """Delete a namespace from a subsystem."""
        return self.base.run_nvme_cli(self.name, "del", **kwargs)

    def del_host(self, **kwargs):
        """Delete host from a namespace."""
        return self.base.run_nvme_cli(self.name, "del_host", **kwargs)

    def get_io_stats(self, **kwargs):
        """Get IO Stats for namespace."""
        return self.base.run_nvme_cli(self.name, "get_io_stats", **kwargs)

    def get(self, **kwargs):
        """Get namespace details."""
        return self.base.run_nvme_cli(self.name, "get", **kwargs)

    def list(self, **kwargs):
        """Lists namespaces under subsystem."""
        return self.base.run_nvme_cli(self.name, "list", **kwargs)

    def list_hosts(self, **kwargs):
        """List hosts allowed for a namespace."""
        return self.base.run_nvme_cli(self.name, "list_hosts", **kwargs)

    @substitute_keys(KEY_MAP)
    def resize(self, **kwargs):
        """Resize namespace under subsystem."""
        return self.base.run_nvme_cli(self.name, "resize", **kwargs)

    @substitute_keys(FORCE_KEY_MAP)
    def set_qos(self, **kwargs):
        """Set QoS for a namespace."""
        return self.base.run_nvme_cli(self.name, "set_qos", **kwargs)

    @substitute_keys(KEY_MAP)
    def set_auto_resize(self, **kwargs):
        """Set auto-resize for a namespace."""
        return self.base.run_nvme_cli(self.name, "set_auto_resize", **kwargs)

    def refresh_size(self, **kwargs):
        """Refresh size for a namespace."""
        return self.base.run_nvme_cli(self.name, "refresh_size", **kwargs)
