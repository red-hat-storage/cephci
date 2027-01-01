"""Unit tests for the v2 OpenShiftDriver adapter configuration.

Covers the separation between secrets (authentication) and profile (lab
topology), and the kubeconfig support in get_k8s_clients.
"""

import base64
import os
import tempfile

import pytest

from v2.compute.exceptions import NodeError
from v2.compute.openshift import OpenShiftDriver, get_k8s_clients
from v2.exceptions import ConfigError

PROFILE = {
    "provider": "openshift-rh",
    "namespace": "cephci",
    "storage-class": "ocs-rbd",
    "access-modes": ["ReadWriteMany"],
    "root-disk-size": "100Gi",
    "network-cidr": "10.10.0.0/16",
}

TOKEN_SECRETS = {
    "compute": {
        "providers": {
            "openshift-rh": {
                "token": "tok",
                "server": "https://api.example.com:6443",
            }
        }
    }
}


def make_driver(secrets=None, profile=None):
    return OpenShiftDriver(secrets or TOKEN_SECRETS, profile or PROFILE)


class TestAuthFromSecrets:
    def test_token_and_server(self):
        driver = make_driver()
        assert driver.cred["token"] == "tok"
        assert driver.cred["server"] == "https://api.example.com:6443"

    def test_kubeconfig_replaces_token_and_server(self):
        secrets = {
            "compute": {
                "providers": {
                    "openshift-rh": {
                        "kubeconfig": "/tmp/kubeconfig",
                        "context": "lab",
                    }
                }
            }
        }
        driver = make_driver(secrets=secrets)
        assert driver.cred["kubeconfig"] == "/tmp/kubeconfig"
        assert driver.cred["context"] == "lab"
        assert "token" not in driver.cred or not driver.cred["token"]

    def test_missing_auth_rejected(self):
        secrets = {"compute": {"providers": {"openshift-rh": {}}}}
        with pytest.raises(ConfigError, match="kubeconfig or token\\+server"):
            make_driver(secrets=secrets)

    def test_missing_provider_section_rejected(self):
        with pytest.raises(ConfigError, match="missing openshift-rh"):
            make_driver(secrets={"compute": {}})

    def test_ca_keys_passed_through(self):
        secrets = {
            "compute": {
                "providers": {
                    "openshift-rh": {
                        "token": "tok",
                        "server": "https://api.example.com:6443",
                        "ssl-ca-cert": "/path/ca.crt",
                    }
                }
            }
        }
        driver = make_driver(secrets=secrets)
        assert driver.cred["ssl_ca_cert"] == "/path/ca.crt"


class TestTopologyFromProfile:
    def test_namespace_and_storage_class(self):
        driver = make_driver()
        assert driver.cred["namespace"] == "cephci"
        assert driver.cred["storage_class"] == "ocs-rbd"

    def test_driver_settings(self):
        driver = make_driver()
        assert driver.cred["access_modes"] == ["ReadWriteMany"]
        assert driver.cred["root_disk_size"] == "100Gi"
        assert driver.cred["network_cidr"] == "10.10.0.0/16"

    def test_insecure_skip_tls_verify_from_profile(self):
        profile = dict(PROFILE, **{"insecure-skip-tls-verify": True})
        driver = make_driver(profile=profile)
        assert driver.cred["insecure_skip_tls_verify"] is True

    def test_insecure_skip_tls_verify_default_absent(self):
        driver = make_driver()
        assert "insecure_skip_tls_verify" not in driver.cred

    def test_missing_topology_rejected(self):
        with pytest.raises(ConfigError, match="namespace"):
            make_driver(profile={"provider": "openshift-rh"})

    def test_topology_not_read_from_secrets(self):
        secrets = {
            "compute": {
                "providers": {
                    "openshift-rh": {
                        "token": "tok",
                        "server": "https://api.example.com:6443",
                        "namespace": "from-secrets",
                        "storage-class": "from-secrets",
                    }
                }
            }
        }
        driver = make_driver(secrets=secrets)
        assert driver.cred["namespace"] == "cephci"
        assert driver.cred["storage_class"] == "ocs-rbd"


KUBECONFIG_TEMPLATE = """
apiVersion: v1
kind: Config
clusters:
- name: lab
  cluster:
    server: https://api.lab.example.com:6443
    certificate-authority-data: {ca}
contexts:
- name: lab-ctx
  context: {{cluster: lab, user: lab-user}}
current-context: lab-ctx
users:
- name: lab-user
  user:
    token: fake-token
"""


def write_kubeconfig():
    ca = base64.b64encode(
        b"-----BEGIN CERTIFICATE-----\nfake\n-----END CERTIFICATE-----\n"
    ).decode()
    fh = tempfile.NamedTemporaryFile(
        "w", suffix=".kubeconfig", delete=False
    )
    fh.write(KUBECONFIG_TEMPLATE.format(ca=ca))
    fh.close()
    return fh.name


class TestGetK8sClientsKubeconfig:
    def test_kubeconfig_with_current_context(self):
        path = write_kubeconfig()
        try:
            custom, core = get_k8s_clients({"kubeconfig": path})
            cfg = custom.api_client.configuration
            assert cfg.host == "https://api.lab.example.com:6443"
            assert cfg.api_key.get("BearerToken") == "Bearer fake-token"
            assert cfg.verify_ssl
            assert core is not None
        finally:
            os.unlink(path)

    def test_kubeconfig_with_explicit_context(self):
        path = write_kubeconfig()
        try:
            custom, _ = get_k8s_clients(
                {"kubeconfig": path, "context": "lab-ctx"}
            )
            assert (
                custom.api_client.configuration.host
                == "https://api.lab.example.com:6443"
            )
        finally:
            os.unlink(path)

    def test_missing_kubeconfig_rejected(self):
        with pytest.raises(NodeError):
            get_k8s_clients({"kubeconfig": "/nonexistent/kubeconfig"})

    def test_empty_cred_rejected(self):
        with pytest.raises(NodeError):
            get_k8s_clients({})

    def test_token_auth_unchanged(self):
        custom, _ = get_k8s_clients(
            {"token": "t", "server": "https://api.example.com:6443/"}
        )
        cfg = custom.api_client.configuration
        assert cfg.host == "https://api.example.com:6443"
        assert cfg.api_key["authorization"] == "t"
        assert cfg.api_key_prefix["authorization"] == "Bearer"
        assert cfg.verify_ssl

    def test_insecure_skip_tls_verify_overrides_kubeconfig(self):
        path = write_kubeconfig()
        try:
            custom, _ = get_k8s_clients(
                {"kubeconfig": path, "insecure_skip_tls_verify": True}
            )
            assert custom.api_client.configuration.verify_ssl is False
        finally:
            os.unlink(path)

    def test_insecure_skip_tls_verify_overrides_token_auth(self):
        custom, _ = get_k8s_clients(
            {
                "token": "t",
                "server": "https://api.example.com:6443",
                "insecure_skip_tls_verify": True,
            }
        )
        assert custom.api_client.configuration.verify_ssl is False
