"""Exceptions for the cephci v2 provisioning module."""


class ProvisionError(Exception):
    """Base exception for v2 provisioning failures."""


class ConfigError(ProvisionError):
    """Raised when configuration (secrets/profile/SUT) is invalid."""
