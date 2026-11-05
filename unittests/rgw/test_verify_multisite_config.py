"""Unit tests for discovery-mode multisite verification."""

import sys
from unittest.mock import MagicMock

for _mod in (
    "cephci.utils.build_info",
    "kubernetes",
    "kubernetes.client",
    "kubernetes.config",
    "openshift",
    "IPython",
):
    sys.modules.setdefault(_mod, MagicMock())

from tests.rgw import verify_multisite_config as vmc  # noqa: E402


def _zone(name, zone_id, *, archive=False, sync_from_all=True, sync_from=None):
    entry = {
        "name": name,
        "id": zone_id,
        "endpoints": [f"http://{name}:80"],
        "sync_from_all": sync_from_all,
        "sync_from": list(sync_from or []),
    }
    if archive:
        entry["tier_type"] = "archive"
    return entry


def _observed_two_realms():
    """One leftover realm (no local RGW) and one served two-zone realm."""
    active_zones = [
        _zone("primary", "z1"),
        _zone("secondary", "z2"),
    ]
    leftover_zones = [_zone("default", "zd")]
    realms = [
        {
            "name": "leftover",
            "realm": {"name": "leftover", "id": "rl", "current_period": "pl"},
            "period": {
                "id": "pl",
                "realm_id": "rl",
                "master_zonegroup": "g-left",
                "master_zone": "zd",
                "period_map": {
                    "zonegroups": [
                        {
                            "name": "g-left",
                            "id": "g-left",
                            "master_zone": "zd",
                            "zones": leftover_zones,
                        }
                    ]
                },
            },
            "zonegroups": [
                {
                    "live": {
                        "name": "g-left",
                        "id": "g-left",
                        "realm_id": "rl",
                        "master_zone": "zd",
                        "is_master": True,
                        "zones": leftover_zones,
                    }
                }
            ],
            "local_zones": {},
        }
    ]
    realms.append(
        {
            "name": "active",
            "realm": {"name": "active", "id": "ra", "current_period": "pa"},
            "period": {
                "id": "pa",
                "realm_id": "ra",
                "master_zonegroup": "shared",
                "master_zone": "z1",
                "period_map": {
                    "zonegroups": [
                        {
                            "name": "shared",
                            "id": "shared",
                            "master_zone": "z1",
                            "zones": active_zones,
                        }
                    ]
                },
            },
            "zonegroups": [
                {
                    "live": {
                        "name": "shared",
                        "id": "shared",
                        "realm_id": "ra",
                        "master_zone": "z1",
                        "is_master": True,
                        "zones": active_zones,
                    }
                }
            ],
            "local_zones": {
                "primary": {
                    "zone": {
                        "name": "primary",
                        "id": "z1",
                        "system_key": {"access_key": "ak"},
                        "endpoints": ["http://primary:80"],
                    },
                    "sync_status": (
                        "realm  ra (active)\n"
                        "zonegroup  shared (shared)\n"
                        "zone  z1 (primary)\n"
                        "metadata sync no sync (zone is master)\n"
                        "source: secondary (secondary)\n"
                    ),
                }
            },
        }
    )
    daemon_config = {
        "shared.pri": {
            "status": "running",
            "rgw_realm": "active",
            "rgw_zonegroup": "shared",
            "rgw_zone": "primary",
        }
    }
    return {
        "health": "health: HEALTH_OK",
        "daemon_config": daemon_config,
        "realms": realms,
    }


def test_discovery_options_default_min_zones_is_one():
    opts = vmc._discovery_options({})
    assert opts["min_zones"] == 1
    assert opts["require_archive_sync_from"] is False
    assert opts["allow_archive_master"] is False


def test_validate_discovered_skips_unserved_realms():
    observed = _observed_two_realms()
    errors = vmc.validate_discovered(observed, vmc._discovery_options({}))
    messages = [str(e) for e in errors]
    assert not any("leftover" in msg for msg in messages)
    assert errors == []


def test_validate_discovered_min_zones_one_allows_single_zone_realm():
    zone = _zone("east-1", "z1")
    observed = {
        "health": "health: HEALTH_OK",
        "daemon_config": {
            "rgw.realm2": {
                "status": "running",
                "rgw_realm": "us",
                "rgw_zonegroup": "east",
                "rgw_zone": "east-1",
            }
        },
        "realms": [
            {
                "name": "us",
                "realm": {"name": "us", "id": "ru", "current_period": "pu"},
                "period": {
                    "id": "pu",
                    "realm_id": "ru",
                    "master_zonegroup": "east",
                    "master_zone": "z1",
                    "period_map": {
                        "zonegroups": [
                            {
                                "name": "east",
                                "id": "east",
                                "master_zone": "z1",
                                "zones": [zone],
                            }
                        ]
                    },
                },
                "zonegroups": [
                    {
                        "live": {
                            "name": "east",
                            "id": "east",
                            "realm_id": "ru",
                            "master_zone": "z1",
                            "is_master": True,
                            "zones": [zone],
                        }
                    }
                ],
                "local_zones": {
                    "east-1": {
                        "zone": {
                            "name": "east-1",
                            "id": "z1",
                            "system_key": {"access_key": "ak"},
                            "endpoints": ["http://east-1:80"],
                        },
                        "sync_status": (
                            "realm  ru (us)\n"
                            "zonegroup  east (east)\n"
                            "zone  z1 (east-1)\n"
                            "metadata sync no sync (zone is master)\n"
                        ),
                    }
                },
            }
        ],
    }
    assert vmc.validate_discovered(observed, vmc._discovery_options({})) == []
    errors = vmc.validate_discovered(observed, vmc._discovery_options({"min_zones": 2}))
    assert any("at least 2" in str(e) for e in errors)


def test_archive_empty_sync_from_warns_by_default():
    errors = []
    archive = _zone("archive", "za", archive=True, sync_from_all=False, sync_from=[])
    vmc._check_zone_sync_sources(
        errors, "archive", archive, "z1", vmc._discovery_options({})
    )
    assert errors == []


def test_archive_empty_sync_from_fails_when_required():
    errors = []
    archive = _zone("archive", "za", archive=True, sync_from_all=False, sync_from=[])
    vmc._check_zone_sync_sources(
        errors,
        "archive",
        archive,
        "z1",
        vmc._discovery_options({"require_archive_sync_from": True}),
    )
    assert any("sync_from is empty" in str(e) for e in errors)


def test_non_archive_empty_sync_from_still_fails():
    errors = []
    zone = _zone("secondary", "z2", sync_from_all=False, sync_from=[])
    vmc._check_zone_sync_sources(errors, "secondary", zone, "z1", {})
    assert any("sync_from is empty" in str(e) for e in errors)


def test_archive_master_rejected_unless_allowed():
    errors = []
    archive = _zone("archive", "za", archive=True)
    vmc._check_zone_sync_sources(errors, "archive", archive, "za", {})
    assert any("master zone" in str(e) for e in errors)

    errors = []
    vmc._check_zone_sync_sources(
        errors,
        "archive",
        archive,
        "za",
        vmc._discovery_options({"allow_archive_master": True}),
    )
    assert errors == []


def test_discovered_site_snapshot_omits_unserved_realms():
    observed = _observed_two_realms()
    snap = vmc.discovered_site_snapshot("ceph-pri", observed)
    assert "active" in snap["realms"]
    assert "leftover" not in snap["realms"]
