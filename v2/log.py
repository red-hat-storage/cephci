"""Logging support for the v2 provisioning module.

Logging model
-------------

- All output goes through the shared ``cephci`` logger hierarchy
  (``logging.getLogger("cephci.<module>")``), so records from concurrent
  threads and modules interleave consistently.
- Records are always written to a log file; records at ``ERROR`` level or
  above are additionally captured in a sibling ``.err`` file.
- Console (stderr) output is enabled by default and can be turned off via
  ``configure(console=False)``.
- The standard :mod:`logging` handlers are thread-safe, and ``configure()``
  is guarded by a lock, so it is safe to create ``Log`` instances from
  multiple threads.
- The design targets a **single process with worker threads** (v2 creates
  VMs through a ``ThreadPoolExecutor``). It is *not* multiprocessing-safe:
  the ``_configured`` flag and handler state are per-process, a forked
  child inherits the parent's file descriptors, and a spawned child would
  open duplicate handlers on the same files. If worker processes are ever
  needed, route records from children via
  :class:`logging.handlers.QueueHandler` to a :class:`logging.handlers.QueueListener`
  in the main process — do not call ``configure()`` in a child.

Configuration happens once, either explicitly by calling :func:`configure`
from the application entry point, or implicitly with defaults the first
time a ``Log`` instance is created.
"""

from __future__ import annotations

import logging
import sys
import threading
from pathlib import Path

LOG_FORMAT = (
    "%(asctime)s - %(threadName)s - %(name)s - %(module)s:%(lineno)d - "
    "%(levelname)s - %(message)s"
)

LOGGER_NAME = "cephci"

_config_lock = threading.RLock()
_configured = False


def configure(
    log_file: str | Path = "cephci.log",
    *,
    err_file: str | Path | None = None,
    console: bool = True,
    level: int = logging.INFO,
) -> logging.Logger:
    """
    Configure the shared ``cephci`` logger.

    Replaces any existing handlers on the ``cephci`` logger, so it is safe
    to call again (for example from tests) and thread-safe.

    Args:
        log_file: Path of the log file that captures all records.
        err_file: Path of the error file that captures ``ERROR`` level and
            above. Defaults to ``log_file`` with an ``.err`` suffix.
        console: Whether to mirror records to the console (stderr).
        level: Minimum level for the logger and the console/file handlers.

    Returns:
        The configured ``cephci`` logger.
    """
    global _configured

    if err_file is None:
        err_file = Path(log_file).with_suffix(".err")

    with _config_lock:
        logger = logging.getLogger(LOGGER_NAME)
        logger.setLevel(level)
        # Only we control this logger's handlers; do not leak records to the
        # root logger (and from there, into third-party library handlers).
        logger.propagate = False

        for handler in list(logger.handlers):
            handler.close()
            logger.removeHandler(handler)

        formatter = logging.Formatter(LOG_FORMAT)

        file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

        err_handler = logging.FileHandler(err_file)
        err_handler.setLevel(logging.ERROR)
        err_handler.setFormatter(formatter)
        logger.addHandler(err_handler)

        if console:
            console_handler = logging.StreamHandler(sys.stderr)
            console_handler.setFormatter(formatter)
            logger.addHandler(console_handler)

        _configured = True
        return logger


def _ensure_configured() -> None:
    """Configure logging with defaults if the application has not done so."""
    if _configured:
        return
    with _config_lock:
        if not _configured:
            configure()


class Log:
    """Minimal logger facade for v2 modules.

    Delegates attribute access to a ``cephci.<name>`` child logger, which
    inherits the handlers configured on the shared ``cephci`` logger. All
    standard logging methods and attributes (``info``, ``debug``,
    ``warning``, ``error``, ``exception``, ``critical``, ``setLevel``, ...)
    are available on the facade.
    """

    def __init__(self, name: str | None = None) -> None:
        """
        Initializes the logging mechanism.

        Args:
            name (str): Logger name (module name or other identifier).
        """
        _ensure_configured()
        self._logger = logging.getLogger(
            f"{LOGGER_NAME}.{name}" if name else LOGGER_NAME
        )

    @property
    def logger(self) -> logging.Logger:
        """Return the underlying logger."""
        return self._logger

    def __getattr__(self, attr: str):
        """Delegate logging methods and attributes to the underlying logger."""
        if attr.startswith("_"):
            raise AttributeError(attr)
        return getattr(self._logger, attr)
