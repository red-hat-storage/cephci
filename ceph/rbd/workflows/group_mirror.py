import json
import time

from ceph.rbd.workflows.rbd_mirror import wait_for_status
from utility.log import Log

log = Log(__name__)


def verify_group_mirroring_state(rbd, mirror_state, **group_kw):
    """
    Verifies whether group mirroring state matched with the expected state passed as argument
    Returns: True if state matches and False otherwise
    Args:
       rbd: Rbd object
       mirror_state: Mirroring state of the group against which verification has to be made
       **group_kw: Group spec <pool_name>/<group_name>
    """
    if mirror_state == "Disabled":
        group_mirror_status, err = rbd.mirror.group.status(**group_kw)
        known_messages = [
            "mirroring disabled",
            "mirroring not enabled on the group",
        ]
        if err and any(msg in err for msg in known_messages):
            return True
        return False
    if mirror_state == "Enabled":
        group_info, err = rbd.group.info(**group_kw, format="json")
        if err:
            log.error("Error in group info: " + err)
            return False
        if json.loads(group_info)["mirroring"]["state"] == "enabled":
            return True
        return False


def verify_group_image_list(rbd, **kw):
    """
    Verifies image list of the group contains particular image or not
    Returns: True if image is found in group image list and False otherwise
    Args:
        rbd: RBD object
        **kw: Image spec <pool_name>/<image_name>
    """
    group_image_list, err = rbd.group.image.list(**kw, format="json")
    if err:
        log.error("Error in group image list: " + err)
        return False
    for spec in list(json.loads(group_image_list)):
        image_spec = spec["pool"] + "/" + spec["image"]
        if image_spec == kw["image-spec"]:
            return True
    return False


def enable_group_mirroring_and_verify_state(rbd, **group_kw):
    """
    Enable Group Mirroring and verify if the mirroring state shows enabled
    Args:
      rbd: RBD object
      **group_kw: Group spec <pool_name>/<group_name>
    """
    mirror_group_enable_status, err = rbd.mirror.group.enable(**group_kw)
    if err:
        raise Exception("Error in group mirror enable: " + err)
    if (
        "Mirroring enabled" in mirror_group_enable_status
        and verify_group_mirroring_state(rbd, "Enabled", **group_kw)
    ):
        log.info("Mirroring is enabled on group")
    else:
        raise Exception("Enable group mirroring Failed")


def disable_group_mirroring_and_verify_state(rbd, **group_kw):
    """
    Disable Group Mirroring and verify if the mirroring state shows Disabled
    Args:
      rbd: RBD object
      **group_kw: Group spec <pool_name>/<group_name>
    """
    group_mirroring_disable_status, err = rbd.mirror.group.disable(**group_kw)
    if err:
        raise Exception("Error in group mirror disable: " + err)
    if (
        "Mirroring disabled" in group_mirroring_disable_status
        and verify_group_mirroring_state(rbd, "Disabled", **group_kw)
    ):
        log.info("Mirroring is disabled on group")
    else:
        raise Exception("Disable group mirroring Failed")


def add_group_image_and_verify(rbd, **kw):
    """
    Add image to the group and verify if added
    Args:
      rbd: RBD object
      **kw: Group spec <pool_name>/<group_name>
    """
    group_image_add_status, err = rbd.group.image.add(**kw)
    if err:
        raise Exception(
            "Error in group image add for group: " + kw["group-spec"] + " err: " + err
        )
    if (
        "cannot add image to mirror enabled group" in group_image_add_status
        and not verify_group_image_list(rbd, **kw)
    ):
        raise Exception("cannot add image to mirror enabled group")
    elif (
        "cannot add mirror enabled image to group" in group_image_add_status
        and not verify_group_image_list(rbd, **kw)
    ):
        raise Exception("cannot add mirror enabled image to group")


def remove_group_image_and_verify(rbd, **kw):
    """
    Remove image from the group and verify if removed
    Args:
      rbd: RBD object
      **kw: Group spec <pool_name>/<group_name>
    """
    group_image_remove_status, err = rbd.group.image.rm(**kw)
    if err:
        raise Exception("Error in group image remove: " + err)
    if (
        "cannot remove image from mirror enabled group" in group_image_remove_status
        and not verify_group_image_list(rbd, **kw)
    ):
        raise Exception("cannot remove image from mirror enabled group")


def create_group_add_images(rbd, **kw):
    """
    Create groups, images and add images to group
    Args:
      rbd: RBD object
      **kw:
      no_of_group: int value, number of groups to be created
      no_of_images_in_each_group: int value, number of images to be created and added to each group
      size_of_image: Size of each image created
      pool_spec: pool spec (with or without namespace)
    """
    res = {}
    cnt = 0
    for i in range(0, kw["no_of_group"]):
        group_spec = f"{kw['pool_spec']}/group{i+1}"
        group_create, err = rbd.group.create(**{"group-spec": group_spec})
        if err:
            raise Exception("Error in group creation: " + err)

        # Create Image and add to the group
        group_image = []
        for i in range(0, kw["no_of_images_in_each_group"]):
            cnt = cnt + 1
            image_spec = f"{kw['pool_spec']}/image{cnt+1}"
            image_create, err = rbd.create(
                **{
                    "image-spec": image_spec,
                    "size": kw["size_of_image"],
                }
            )
            if err:
                raise Exception("Error in image creation: " + err)

            # Add Image to group
            add_group_image_and_verify(
                rbd, **{"group-spec": group_spec, "image-spec": image_spec}
            )
            log.info(
                "Successfully verified image "
                + image_spec
                + " is added to the group "
                + group_spec
            )
            group_image.append(image_spec)
        res[group_spec] = group_image
    return res


def group_mirror_status_verify(
    primary_cluster,
    secondary_cluster,
    rbd_primary,
    rbd_secondary,
    primary_state,
    secondary_state,
    *,
    global_id=False,
    **group_kw,
):
    """
    Verify Group mirror Status is matching the expected state passed as argument and Also
    Verifies global ids of both clusters matches
    Args:
        primary_cluster: Primary cluster object
        secondary_cluster: Secondary cluster object
        rbd_primary: rbd object of primary cluster
        rbd_secondary: rbd object of secondary cluster
        primary_state: mirroring state on primary group. for e.g 'up+stopped'
        secondary_state: mirroring state on secondary group for e.g 'up+replaying'
        global_id: True if global ids of both clusters need to be verified
        **group_kw: Group spec <pool_name>/<group_name>
    """
    if "group-spec" in group_kw.keys():
        groupspec = group_kw["group-spec"]
    elif "namespace" in group_kw.keys():
        groupspec = (
            group_kw["pool"] + "/" + group_kw["namespace"] + "/" + group_kw["group"]
        )
    else:
        groupspec = group_kw["pool"] + "/" + group_kw["group"]
    wait_for_status(
        rbd=rbd_primary,
        cluster_name=primary_cluster.name,
        groupspec=groupspec,
        state_pattern=primary_state,
    )
    wait_for_status(
        rbd=rbd_secondary,
        cluster_name=secondary_cluster.name,
        groupspec=groupspec,
        state_pattern=secondary_state,
    )
    if global_id is True:
        group_mirror_status, err = rbd_primary.mirror.group.status(
            **group_kw, format="json"
        )
        if err:
            raise Exception(
                "Error in group mirror status for group: " + groupspec + " err: " + err
            )
        log.info("Primary cluster group mirror status: " + str(group_mirror_status))
        primary_global_id = json.loads(group_mirror_status)["global_id"]

        group_mirror_status, err = rbd_secondary.mirror.group.status(
            **group_kw, format="json"
        )
        if err:
            raise Exception(
                "Error in group mirror status for group: " + groupspec + " err: " + err
            )
        log.info("Secondary cluster group mirror status: " + str(group_mirror_status))
        secondary_global_id = json.loads(group_mirror_status)["global_id"]
        if primary_global_id == secondary_global_id:
            log.info("Global ids of both the clusters matched")
        else:
            raise Exception("Global ids of both the clusters are not same")


def get_peer_image_global_ids(rbd, image_names, **group_kw):
    """
    Return peer-site image name to global_id mapping from group mirror status.
    Args:
        rbd: RBD object
        image_names: Image names to include (e.g. image_1, image_2)
        **group_kw: Group spec or pool/group/namespace status spec
    Returns:
        dict: image name -> global_id for matching peer images
    """
    out, err = rbd.mirror.group.status(**group_kw, format="json")
    if err:
        raise Exception("Getting group mirror status failed : " + str(err))
    ids = {}
    for peer in json.loads(out).get("peer_sites", []):
        for img in peer.get("images", []):
            if img.get("name") in image_names and img.get("global_id"):
                ids[img["name"]] = img["global_id"]
    return ids


def mirror_group_snapshot_add_and_wait_sync(
    rbd_primary,
    rbd_secondary,
    max_wait_sec=600,
    poll_interval=5,
    **group_kw,
):
    """
    Create a mirror group snapshot on the primary and wait until it is copied
    on the secondary. Required after block I/O when group mirroring uses snapshot mode.
    Args:
        rbd_primary: RBD object for the primary cluster
        rbd_secondary: RBD object for the secondary cluster
        max_wait_sec: Maximum time to wait for snapshot copy
        poll_interval: Seconds between copy-status polls
        **group_kw: Group spec, e.g. group-spec or pool/group/namespace
    """
    out, err = rbd_primary.mirror.group.snapshot.add(**group_kw)
    if err:
        raise Exception("Failed to add mirror group snapshot: " + str(err))
    snapshot_id = out.strip().split(":")[1].strip()
    log.info("Created mirror group snapshot id=%s", snapshot_id)

    time.sleep(10)
    start = time.time()
    while True:
        snap_kw = dict(group_kw)
        snap_kw.setdefault("format", "json")
        copied = get_mirror_group_snap_copied_status(
            rbd_secondary, snapshot_id, **snap_kw
        )
        log.info(
            "Mirror group snapshot %s copied status on secondary: %s",
            snapshot_id,
            copied,
        )
        if copied:
            break
        if time.time() - start > max_wait_sec:
            raise Exception(
                "Mirror group snapshot "
                + snapshot_id
                + " not copied to secondary within "
                + str(max_wait_sec)
                + "s"
            )
        time.sleep(poll_interval)

    wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **group_kw)
    time.sleep(30)


def verify_peer_image_global_ids_unchanged(
    rbd, baseline_ids, after_event="", **group_kw
):
    """
    Verify peer image global_ids are unchanged after adding images to a group.
    Args:
        rbd: RBD object
        baseline_ids: name -> global_id captured before the change
        after_event: Description of the change (for logging and errors)
        **group_kw: Group spec or pool/group/namespace status spec
    """
    current_ids = get_peer_image_global_ids(rbd, list(baseline_ids.keys()), **group_kw)
    for name, old_id in baseline_ids.items():
        if current_ids.get(name) != old_id:
            raise Exception("Image " + name + " global_id changed after " + after_event)
    if after_event:
        log.info(
            "Verified existing images global_ids unchanged after %s",
            after_event,
        )


def group_images_replay_idle(group_mirror_status, expected_count, from_peer=True):
    """
    Return True when every image in the status payload reports replay_state idle.
    Args:
        group_mirror_status: Parsed rbd mirror group status JSON
        expected_count: Number of images that must be present and idle
        from_peer: When True, inspect peer_sites images (primary view of secondary).
                   When False, inspect local images (secondary replay state).
    """
    if from_peer:
        peer_sites = group_mirror_status.get("peer_sites", [])
        images = peer_sites[0].get("images", []) if peer_sites else []
    else:
        images = group_mirror_status.get("images", [])

    if len(images) < expected_count:
        return False

    idle_count = 0
    for image in images:
        description = image.get("description", "")
        desc_tail = description.split(", ")[-1] if description else ""
        if "PREPARE_REPLAY" in desc_tail:
            return False
        try:
            replay_state = json.loads(desc_tail)["replay_state"]
        except (json.JSONDecodeError, KeyError, TypeError):
            return False
        if replay_state == "idle":
            idle_count += 1

    return idle_count >= expected_count


def wait_for_idle(rbd, rbd_secondary=None, **group_kw):
    """
    Wait for group mirroring replay state to be idle for all images in the group.
    On the primary, peer-site image replay must be idle. When rbd_secondary is
    provided, local image replay on the secondary must also be idle.
    Args:
        rbd: Rbd object (typically primary)
        rbd_secondary: Optional Rbd object for the secondary cluster
        **group_kw: Group spec <pool_name>/<group_name>
    """
    list_kw = dict(group_kw)
    list_kw.setdefault("format", "json")
    group_image_list, err = rbd.group.image.list(**list_kw)
    if err:
        raise Exception("Getting group image list failed: " + str(err))
    expected_count = len(json.loads(group_image_list))

    retry = 0
    stalled_image = None
    while retry < 60:
        time.sleep(10)
        group_mirror_status, err = rbd.mirror.group.status(**group_kw, format="json")
        if err:
            raise Exception("Getting group mirror status failed: " + str(err))
        group_mirror_status = json.loads(
            str(group_mirror_status).strip("'<>() ").replace("'", '"')
        )
        if not group_images_replay_idle(
            group_mirror_status, expected_count, from_peer=True
        ):
            retry += 1
            time.sleep(5)
            continue

        if rbd_secondary:
            secondary_status, err = rbd_secondary.mirror.group.status(
                **group_kw, format="json"
            )
            if err:
                raise Exception("Getting secondary group mirror status failed: " + err)
            secondary_status = json.loads(
                str(secondary_status).strip("'<>() ").replace("'", '"')
            )
            if not group_images_replay_idle(
                secondary_status, expected_count, from_peer=False
            ):
                retry += 1
                time.sleep(5)
                continue

        break
    else:
        peer_images = group_mirror_status.get("peer_sites", [{}])[0].get("images", [])
        if peer_images:
            stalled_image = peer_images[-1]
        raise Exception(
            "Replay state is not idle for all group images even after 600 seconds; "
            "last image status: " + str(stalled_image)
        )


def verify_group_snapshot_schedule(rbd, pool, group, interval="1m", **kw):
    """
    Verify the group snapshot schedule is active by confirming that a new
    mirror snapshot is created within 2x the schedule interval.

    Strategy: poll ``rbd group snap list`` for new mirror snapshot IDs.
    This avoids the unreliable comparison of ``rbd mirror group status``
    "snapshots", which is a fixed-size retention window. New snapshots
    replace old ones, so the visible list may not change even when the
    scheduler fires correctly.

    Args:
        rbd: rbd object
        pool: pool name
        group: group name
        interval: schedule interval, e.g. "1m"
        kw: optional args (namespace, etc.)
    Returns:
        0 if a new scheduled snapshot is detected within the timeout
        1 if the check fails
    """
    try:
        namespace = kw.get("namespace", "")
        status_spec = {"pool": pool, "group": group, "format": "json"}
        if namespace:
            status_spec.update({"namespace": namespace})
            group_spec = pool + "/" + namespace + "/" + group
        else:
            group_spec = pool + "/" + group

        verify_group_snapshot_ls(rbd, group_spec, interval, **status_spec)

        # Capture the set of mirror snapshot IDs currently on the primary.
        def _mirror_snap_ids(rbd_obj, spec):
            out, err = rbd_obj.group.snap.list(**spec)
            if err:
                return None, err
            snaps = json.loads(out) if out else []
            return {
                s.get("id")
                for s in snaps
                if s.get("id") and s.get("namespace", {}).get("type") == "mirror"
            }, None

        ids_before, err = _mirror_snap_ids(rbd, status_spec)
        if err:
            log.error("Error fetching group snap list for %s: %s", group_spec, err)
            return 1
        log.info("Mirror snapshot IDs before schedule check: %s", ids_before)

        interval_int = int(interval[:-1])
        max_wait = interval_int * 120  # 2x interval in seconds
        poll_sec = 15
        elapsed = 0
        log.info(
            "Polling every %ss for up to %ss for a new mirror snapshot on %s",
            poll_sec,
            max_wait,
            group_spec,
        )
        while elapsed < max_wait:
            time.sleep(poll_sec)
            elapsed += poll_sec
            ids_after, err = _mirror_snap_ids(rbd, status_spec)
            if err:
                log.error("Error fetching group snap list for %s: %s", group_spec, err)
                continue
            log.info(
                "Mirror snapshot IDs after %ss schedule check: %s",
                elapsed,
                ids_after,
            )
            new_ids = ids_after - ids_before
            if new_ids:
                log.info(
                    "Snapshot schedule verification successful for group %s "
                    "(new snapshot IDs: %s, elapsed: %ss)",
                    group_spec,
                    new_ids,
                    elapsed,
                )
                return 0

        log.error(
            "Snapshot schedule verification failed for group %s - "
            "no new mirror snapshot appeared within %ss",
            group_spec,
            max_wait,
        )
        return 1
    except Exception as e:
        log.error(
            "Snapshot verification failed for group %s with error %s", group_spec, e
        )
        return 1


def verify_group_snapshot_ls(rbd, group_spec, interval, **status_spec):
    """
    This will verify the group snapshot list in the scheduler when the group
    snapshot based mirroring is enabled
    Args:
        rbd: rbd object
        group_spec: group spec
        interval: this is interval and specified in min
        status_spec: pool, namespace and group details
    Returns:
        0 if snapshot schedule is verified successfully
        1 if fails
    """
    ls_spec = dict(status_spec)
    ls_spec.setdefault("format", "json")
    out, err = rbd.mirror.group.snapshot.schedule.ls(**ls_spec)
    if err:
        log.error(
            "Error while fetching snapshot schedule list for group  %s, %s",
            group_spec,
            err,
        )
        return 1
    if not out or not str(out).strip():
        log.error(
            "Empty snapshot schedule list for group %s at interval %s",
            group_spec,
            interval,
        )
        return 1
    out = str(out).strip("'<>() ").replace("'", '"')
    schedule_list = json.loads(out)
    schedule_present = [
        schedule for schedule in schedule_list if schedule["interval"] == interval
    ]
    if not schedule_present:
        log.error(
            "Snapshot schedule not listed for group %s at interval %s",
            group_spec,
            interval,
        )
        return 1


def get_snap_state_by_snap_id(rbd, snapshot_id, **status_spec):
    """
    This function will return snapshot_state(creating/created) for a given snapshot id
    Args:
        rbd: rbd object
        snapshot_id: Snapshot job id
        status_spec: pool, namespace and group details
    Returns:
        Snapshot state (str), when successful
        raise Exception, if fails
    """
    out, err = rbd.group.snap.list(**status_spec)
    if err:
        raise Exception(
            "Error while fetching snapshot list for group  %s, %s",
            status_spec["group"],
            err,
        )
    snapshot_list = json.loads(out)
    for snap in snapshot_list:
        if snap["namespace"]["type"] == "mirror" and snap["id"] == snapshot_id:
            snapshot_state = snap["state"]
            break
    return snapshot_state


def get_mirror_group_snap_copied_status(rbd, snapshot_id, **status_spec):
    """
    This function will return True if the mirror group snapshot identified
    by snapshot_id is fully copied on the secondary.

    Args:
        rbd: rbd object
        snapshot_id: Snapshot job id
        status_spec: pool, namespace and group details
    Returns:
        True if copied, False if not copied
        raise Exception, if fails
    """
    out, err = rbd.group.snap.list(**status_spec)
    if err:
        raise Exception(
            f"Error while fetching snapshot list for the group spec={status_spec}: {err}"
        )

    snapshot_list = json.loads(out)
    log.info(f"Snapshot list: {snapshot_list}")

    for snap in snapshot_list:
        log.info(f"Checking snapshot: {snap}")
        if str(snap.get("id")) != str(snapshot_id):
            continue

        ns = snap.get("namespace", {})
        if ns.get("type") != "mirror":
            raise Exception(f"Snapshot {snapshot_id} is not a mirror snapshot")

        state = snap.get("state")
        log.info(f"Snapshot {snapshot_id} state={state}")

        # For Ceph 8.x state 'complete' means copied
        if state == "complete":
            log.info(
                f"Ceph 8.x group mirror snap {snapshot_id}: state=complete treated as copied"
            )
            return True

        # For Ceph 9.x state 'created' then check 'complete'
        # field under namespace for snapshot copy status
        if state == "created":
            if snap["namespace"]["complete"]:
                log.info(
                    f"Ceph 9.x group mirror snap {snapshot_id}: namespace complete=True treated as copied"
                )
                return True

        # Any other state
        log.info(f"Mirror snap {snapshot_id}: state={state} treated as not copied")
        return False

    raise Exception(f"Snapshot id {snapshot_id} not found in group snapshot list")


def get_mirror_group_snap_id(rbd, **status_spec):
    """
    This will get first mirror group snapshot id from group snap list CLI
    Args:
        rbd: rbd object
        status_spec: pool, namespace and group details
    Returns:
        snapshot id, if successfull
    """
    out, err = rbd.group.snap.list(**status_spec)
    if err:
        raise Exception(
            "Error while fetching snapshot list for group  %s, %s",
            status_spec["group"],
            err,
        )
    snapshot_list = json.loads(out)
    for snap in snapshot_list:
        if snap["namespace"]["type"] == "mirror":
            snapshot_id = snap["id"]
            break
    return snapshot_id


def wait_till_image_sync_percent(rbd, wait_sync_percent, **group_kw):
    """
    Wait till image reach sync_percent
    Args:
        rbd: Rbd object
        wait_sync_percent: Percentage of image sync till which this function has to wait
        **group_kw: Group spec <pool_name>/<group_name>
    """
    retry = 0
    while retry < 60:
        group_mirror_status, err = rbd.mirror.group.status(**group_kw, format="json")
        group_mirror_status = str(group_mirror_status).strip("'<>() ").replace("'", '"')
        group_mirror_status = json.loads(group_mirror_status)
        cnt = 0
        if len(group_mirror_status["peer_sites"][0]["images"]) != 0:
            sync_started = False
            for image in group_mirror_status["peer_sites"][0]["images"]:
                if "PREPARE_REPLAY" in image["description"].split(", ")[-1]:
                    continue
                replay_state = json.loads(image["description"].split(", ")[-1])[
                    "replay_state"
                ]
                if replay_state == "idle":
                    if sync_started is True:
                        cnt = cnt + 1
                    else:
                        continue
                if replay_state == "syncing":
                    sync_started = True
                    syncing_percent = json.loads(image["description"].split(", ")[-1])[
                        "syncing_percent"
                    ]
                    if int(syncing_percent) >= wait_sync_percent:
                        cnt = cnt + 1
                    else:
                        break

            if cnt == len(group_mirror_status["peer_sites"][0]["images"]):
                break
            else:
                time.sleep(5)
                retry = retry + 1
        else:
            time.sleep(5)
            retry = retry + 1
    if retry == 60:
        raise Exception(
            "Sync percentage is not acheived to be "
            + wait_sync_percent
            + " even after 300 seconds"
        )

# ---------------------------------------------------------------------------
# IBM CEPH 10.0+ attach/detach helpers (additive; existing helpers unchanged)
# ---------------------------------------------------------------------------
def normalize_group_image_spec(spec):
    """
    Normalize a group image list JSON entry to pool[/namespace]/image.
    Args:
        spec: dict with pool, optional namespace, and image
    Returns:
        str: normalized image spec
    """
    namespace = spec.get("namespace") or ""
    if namespace:
        return f"{spec['pool']}/{namespace}/{spec['image']}"
    return f"{spec['pool']}/{spec['image']}"


def get_group_image_spec_set(rbd, **group_kw):
    """
    Return the set of normalized image specs currently in the group.
    Args:
        rbd: RBD object
        **group_kw: group-spec or pool/group/namespace
    Returns:
        set[str]: normalized image specs
    """
    list_kw = dict(group_kw)
    list_kw.setdefault("format", "json")
    group_image_list, err = rbd.group.image.list(**list_kw)
    if err:
        raise Exception("Error in group image list: " + err)
    return {
        normalize_group_image_spec(spec)
        for spec in json.loads(group_image_list or "[]")
    }


def is_cli_ebusy(err_or_exc):
    """
    Return True when CLI output/exception indicates EBUSY.
    Args:
        err_or_exc: stderr string or Exception
    """
    text = str(err_or_exc).lower()
    busy_tokens = ("ebusy", "device or resource busy", "resource busy")
    return any(token in text for token in busy_tokens)


def assert_cli_ebusy(err_or_exc, context_msg=""):
    """
    Raise unless err_or_exc looks like EBUSY.
    Args:
        err_or_exc: stderr string or Exception
        context_msg: step context for failure reporting
    """
    if is_cli_ebusy(err_or_exc):
        log.info("%s observed EBUSY as expected: %s", context_msg, err_or_exc)
        return
    prefix = f"{context_msg}: " if context_msg else ""
    raise Exception(
        f"{prefix}expected EBUSY/Device or resource busy ; got: {err_or_exc}"
    )


def expect_busy_or_fail(operation, context_msg):
    """
    Run operation that must fail with EBUSY.
    Args:
        operation: zero-arg callable that raises or returns (out, err)
        context_msg: step context for failure reporting
    """
    try:
        result = operation()
    except Exception as e:
        assert_cli_ebusy(e, context_msg)
        return
    if isinstance(result, tuple) and len(result) >= 2:
        out, err = result[0], result[1]
        if err:
            assert_cli_ebusy(err, context_msg)
            return
        combined = f"{out or ''} {err or ''}"
        if is_cli_ebusy(combined):
            log.info("%s observed EBUSY as expected: %s", context_msg, combined)
            return
    raise Exception(
        f"{context_msg}: expected EBUSY failure ; operation succeeded: {result}"
    )


def enable_image_mirroring_and_wait(
    rbd, image_spec, mode="snapshot", state="up+stopped", timeout=120, poll_interval=5
):
    """
    Enable snapshot/journal image mirroring and wait for expected status.
    Args:
        rbd: RBD object
        image_spec: pool[/namespace]/image
        mode: mirroring mode (default snapshot)
        state: expected mirror image status state
        timeout: seconds to wait for state
        poll_interval: seconds between polls
    """
    out, err = rbd.mirror.image.enable(**{"image-spec": image_spec, "mode": mode})
    if err:
        raise Exception(f"Failed enabling {mode} mirroring on {image_spec}: {err}")
    log.info("Enabled %s mirroring on %s: %s", mode, image_spec, out)

    elapsed = 0
    last_state = None
    while elapsed <= timeout:
        status_out, status_err = rbd.mirror.image.status(
            **{"image-spec": image_spec, "format": "json"}
        )
        if status_err:
            raise Exception(
                f"Failed to get mirror image status for {image_spec}: {status_err}"
            )
        last_state = json.loads(status_out).get("state")
        if last_state == state or (state and state in str(last_state)):
            log.info(
                "Image %s reached expected mirror state %s", image_spec, last_state
            )
            return last_state
        time.sleep(poll_interval)
        elapsed += poll_interval
    raise Exception(
        f"Image {image_spec}: expected mirror state {state} ; got: {last_state}"
    )


def assert_image_mirroring_enabled(rbd, image_spec):
    """
    Assert image mirroring is enabled via mirror image status.
    Args:
        rbd: RBD object
        image_spec: pool[/namespace]/image
    """
    status_out, status_err = rbd.mirror.image.status(
        **{"image-spec": image_spec, "format": "json"}
    )
    if status_err:
        raise Exception(
            f"Expected mirroring enabled on {image_spec} ; status err: {status_err}"
        )
    state = json.loads(status_out).get("state", "")
    if "unknown" in str(state).lower() or not state:
        raise Exception(
            f"Expected mirroring enabled on {image_spec} ; got state: {state}"
        )
    log.info("Verified image mirroring enabled for %s state=%s", image_spec, state)
    return state


def assert_image_mirroring_disabled(rbd, image_spec):
    """
    Assert image mirroring is disabled.
    Args:
        rbd: RBD object
        image_spec: pool[/namespace]/image
    """
    status_out, status_err = rbd.mirror.image.status(
        **{"image-spec": image_spec, "format": "json"}
    )
    disabled_tokens = (
        "mirroring not enabled",
        "mirroring is not enabled",
        "is not mirrored",
        "not a mirrored image",
    )
    if status_err and any(tok in status_err.lower() for tok in disabled_tokens):
        log.info("Verified image mirroring disabled for %s", image_spec)
        return
    if status_err:
        raise Exception(
            f"Unexpected mirror image status error for {image_spec}: {status_err}"
        )
    state = json.loads(status_out or "{}").get("state", "")
    raise Exception(
        f"Expected mirroring disabled on {image_spec} ; got state: {state}"
    )


def wait_until_image_mirror_disable_allowed(
    rbd, image_spec, timeout=600, poll_interval=10
):
    """
    Retry rbd mirror image disable until dependencies clear or timeout.
    Args:
        rbd: RBD object
        image_spec: pool[/namespace]/image
        timeout: max seconds to retry
        poll_interval: seconds between attempts
    """
    elapsed = 0
    last_err = None
    while elapsed <= timeout:
        out, err = rbd.mirror.image.disable(**{"image-spec": image_spec})
        if not err:
            log.info("Successfully disabled mirroring on %s: %s", image_spec, out)
            return out
        last_err = err
        if is_cli_ebusy(err):
            log.info(
                "mirror image disable on %s still EBUSY after %ss: %s",
                image_spec,
                elapsed,
                err,
            )
            time.sleep(poll_interval)
            elapsed += poll_interval
            continue
        raise Exception(
            f"mirror image disable failed for {image_spec} with unexpected error: {err}"
        )
    raise Exception(
        f"mirror image disable still EBUSY for {image_spec} after {timeout}s ; "
        f"last err: {last_err}"
    )


def compare_group_image_lists(rbd_a, rbd_b, **group_kw):
    """
    Compare group membership sets on two clusters.
    Returns:
        tuple(set, set): (set_a, set_b)
    """
    set_a = get_group_image_spec_set(rbd_a, **group_kw)
    set_b = get_group_image_spec_set(rbd_b, **group_kw)
    return set_a, set_b


def wait_for_group_membership(
    rbd_primary,
    rbd_secondary,
    expected_image_specs,
    timeout=600,
    poll_interval=10,
    **group_kw,
):
    """
    Poll both sites until group membership matches expected_image_specs.
    Args:
        rbd_primary: primary RBD object
        rbd_secondary: secondary RBD object
        expected_image_specs: iterable of normalized image specs
        timeout: max seconds to wait
        poll_interval: seconds between polls
        **group_kw: group-spec or pool/group/namespace
    """
    expected = set(expected_image_specs)
    elapsed = 0
    primary_set = set()
    secondary_set = set()
    while elapsed <= timeout:
        primary_set = get_group_image_spec_set(rbd_primary, **group_kw)
        secondary_set = get_group_image_spec_set(rbd_secondary, **group_kw)
        if primary_set == expected and secondary_set == expected:
            log.info(
                "Group membership converged on both sites to %s", sorted(expected)
            )
            return primary_set
        log.info(
            "Waiting for membership converge expected=%s primary=%s secondary=%s",
            sorted(expected),
            sorted(primary_set),
            sorted(secondary_set),
        )
        time.sleep(poll_interval)
        elapsed += poll_interval
    raise Exception(
        "wait_for_group_membership: membership did not converge within "
        f"{timeout}s ; expected={sorted(expected)} primary={sorted(primary_set)} "
        f"secondary={sorted(secondary_set)}"
    )


def assert_no_duplicate_replayer_symptoms(rbd, image_name, **group_kw):
    """
    Soft-check mirror group status for duplicate image/replayer entries.
    Args:
        rbd: RBD object
        image_name: bare image name (not full spec)
        **group_kw: group-spec or pool/group/namespace
    """
    out, err = rbd.mirror.group.status(**group_kw, format="json")
    if err:
        raise Exception(f"Getting group mirror status failed: {err}")
    status = json.loads(out)
    seen = []
    for peer in status.get("peer_sites", []):
        for img in peer.get("images", []):
            if img.get("name") == image_name:
                seen.append(("peer", img.get("global_id"), img))
    for img in status.get("images", []):
        if img.get("name") == image_name:
            seen.append(("local", img.get("global_id"), img))

    names_peer = [s for s in seen if s[0] == "peer"]
    if len(names_peer) > 1:
        raise Exception(
            f"Duplicate peer image entries for {image_name} in group status: {names_peer}"
        )
    global_ids = {s[1] for s in names_peer if s[1]}
    if len(global_ids) > 1:
        raise Exception(
            f"Multiple global_ids for {image_name} in group status: {global_ids}"
        )
    log.info(
        "No duplicate replayer symptoms for image %s (entries=%s)",
        image_name,
        seen,
    )


def attach_group_image_and_verify(rbd, **kw):
    """
    Attach (add) an image to a mirror-enabled group and verify membership.

    Use this for IBM CEPH 10.0+ attach flows instead of modifying the legacy
    add_group_image_and_verify helper.
    Args:
        rbd: RBD object
        **kw: group-spec and image-spec
    """
    out, err = rbd.group.image.add(**kw)
    if err:
        raise Exception(
            "Error attaching image to group: "
            + kw.get("group-spec", "")
            + " image: "
            + kw.get("image-spec", "")
            + " err: "
            + err
        )
    combined = f"{out or ''} {err or ''}"
    legacy_forbid = (
        "cannot add image to mirror enabled group",
        "cannot add mirror enabled image to group",
    )
    if any(msg in combined for msg in legacy_forbid):
        raise Exception(
            "attach rejected with legacy forbid string: " + combined
        )
    if kw.get("image-spec") not in get_group_image_spec_set(rbd, **kw):
        raise Exception(
            "Image "
            + kw.get("image-spec", "")
            + " not present in group "
            + kw.get("group-spec", "")
            + " after attach"
        )
    log.info(
        "Successfully attached image %s to group %s",
        kw.get("image-spec"),
        kw.get("group-spec"),
    )


def detach_group_image_and_verify(rbd, **kw):
    """
    Detach (remove) an image from a mirror-enabled group and verify absence.

    Use this for IBM CEPH 10.0+ detach flows instead of modifying the legacy
    remove_group_image_and_verify helper.
    Args:
        rbd: RBD object
        **kw: group-spec and image-spec
    """
    out, err = rbd.group.image.rm(**kw)
    if err:
        raise Exception("Error detaching image from group: " + err)
    combined = f"{out or ''} {err or ''}"
    if "cannot remove image from mirror enabled group" in combined:
        raise Exception(
            "detach rejected with legacy forbid string: " + combined
        )
    if kw.get("image-spec") in get_group_image_spec_set(rbd, **kw):
        raise Exception(
            "Image "
            + kw.get("image-spec", "")
            + " still present in group "
            + kw.get("group-spec", "")
            + " after detach"
        )
    log.info(
        "Successfully detached image %s from group %s",
        kw.get("image-spec"),
        kw.get("group-spec"),
    )
