import json

from ceph.rbd.utils import check_data_integrity, random_string
from utility.log import Log

log = Log(__name__)


def compare_image_size_primary_secondary(rbd_primary, rbd_secondary, image_spec_list):
    """
    Compare image sizes using rbd du on both primary and secondary cluster.
    Args:
        rbd_primary: Rbd object for primary cluster
        rbd_secondary: Rbd object for secondary cluster
        image_spec_list: list of images in spec format '<pool_name>/<image_list>'
    """
    for spec in list(json.loads(image_spec_list)):
        if "namespace" in spec.keys() and spec["namespace"] != "":
            image_spec = spec["pool"] + "/" + spec["namespace"] + "/" + spec["image"]
        else:
            image_spec = spec["pool"] + "/" + spec["image"]
        image_name = spec["image"]
        image_config = {"image-spec": image_spec}

        primary_image_size = _rbd_du_used_size_for_image(
            rbd_primary.image_usage(**image_config, format="json")[0],
            image_name,
            image_spec,
            "primary",
        )
        secondary_image_size = _rbd_du_used_size_for_image(
            rbd_secondary.image_usage(**image_config, format="json")[0],
            image_name,
            image_spec,
            "secondary",
        )

        if primary_image_size != secondary_image_size:
            raise Exception(
                "Image size for " + image_spec + " does not match on both clusters"
            )


def _rbd_du_used_size_for_image(rbd_du_out, image_name, image_spec, site_label):
    """
    Pick used_size for the base image from ``rbd du --format json``.

    ``rbd du`` may list the image plus snap entries (name contains ``@``).
    Logging/comparing every entry overwrote the real size with a later snap
    size of 0 and produced contradictory log lines.
    """
    try:
        images = json.loads(rbd_du_out)["images"]
    except Exception as exc:
        raise Exception(
            f"Invalid rbd du JSON for {image_spec} on {site_label}: {exc}; "
            f"raw={rbd_du_out}"
        ) from exc

    chosen = None
    fallback = None
    for entry in images:
        name = entry.get("name") or ""
        if "@" in name:
            continue
        # Exact basename match, or path ending with /<image>
        if name == image_name or name.endswith("/" + image_name) or name == image_spec:
            chosen = entry
            break
        if fallback is None:
            fallback = entry
    if chosen is None:
        chosen = fallback

    if chosen is None:
        raise Exception(
            f"No base-image entry in rbd du for {image_spec} on {site_label}; "
            f"entries={images}"
        )

    used = chosen.get("used_size")
    log.info(
        "Image size for %s at %s is: %s (du name=%s)",
        image_spec,
        site_label,
        used,
        chosen.get("name"),
    )
    return used


def check_mirror_consistency(
    rbd_primary, rbd_secondary, client_primary, client_secondary, image_spec_list
):
    """
    Verifies MD5sum hash matches for all images on both clusters.
    Args:
       rbd_primary: Rbd object for primary cluster
       rbd_secondary: Rbd object for secondary cluster
       client_primary: client object of primary cluster
       client_secondary: client object of secondary cluster
       image_spec_list: list of image in spec format <pool_name>/<image_name>
    """
    for spec in list(json.loads(image_spec_list)):
        if "namespace" in spec.keys() and spec["namespace"] != "":
            image_spec = spec["pool"] + "/" + spec["namespace"] + "/" + spec["image"]
        else:
            image_spec = spec["pool"] + "/" + spec["image"]

        data_integrity_spec = {
            "first": {
                "image_spec": image_spec,
                "rbd": rbd_primary,
                "client": client_primary,
                "file_path": "/tmp/" + random_string(len=3),
            },
            "second": {
                "image_spec": image_spec,
                "rbd": rbd_secondary,
                "client": client_secondary,
                "file_path": "/tmp/" + random_string(len=3),
            },
        }
        rc = check_data_integrity(**data_integrity_spec)
        if rc:
            raise Exception("Data consistency check failed for " + spec["image"])
        else:
            log.info("Data is consistent between the Primary and secondary clusters")
