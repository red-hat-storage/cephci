"""Unit tests for FsUtils CephFS client backend filtering."""

from tests.cephfs.cephfs_utilsV1 import FsUtils


def test_default_backends_are_fuse_and_kernel():
    assert FsUtils.get_client_backends() == ["fuse", "kernel"]
    assert FsUtils.get_client_backends(None, None) == ["fuse", "kernel"]
    assert FsUtils.is_client_backend_allowed("fuse")
    assert FsUtils.is_client_backend_allowed("kernel")


def test_custom_config_fuse_only():
    test_data = {"custom-config": ["cephfs_client_backends=fuse"]}
    assert FsUtils.get_client_backends(test_data) == ["fuse"]
    assert FsUtils.is_client_backend_allowed("fuse", test_data)
    assert not FsUtils.is_client_backend_allowed("kernel", test_data)


def test_config_overrides_custom_config():
    test_data = {"custom-config": ["cephfs_client_backends=fuse"]}
    config = {"client_backends": ["fuse", "kernel"]}
    assert FsUtils.get_client_backends(test_data, config) == ["fuse", "kernel"]


def test_config_string_list():
    config = {"client_backends": "fuse"}
    assert FsUtils.get_client_backends(None, config) == ["fuse"]
