import logging
import logging.handlers
import os
import re
import threading
import traceback
from contextlib import contextmanager
from copy import deepcopy
from typing import Dict

from .config import TestMetaData

LOG_FORMAT = (
    "%(asctime)s - %(name)s - %(module)s:%(lineno)d - %(levelname)s - %(message)s"
)

magna_server = "http://magna002.ceph.redhat.com"
magna_url = f"{magna_server}/cephci-jenkins/"


class LoggerInitializationException(Exception):
    """Exception raised for logger initialization errors."""

    pass


# ---------------------------------------------------------------------------
# Thread-local log context
#
# Concurrent per-node work (parallel pools running install_prereq, VM
# provisioning, ...) emits through the shared "cephci" logger, and a log
# line carried no indication of which node it belonged to. Fields set in a
# thread's log context are stamped onto every record that thread emits --
# and onto the records of any worker thread the context is propagated to
# via ceph.parallel.spawn -- as a "[key=value ...]" message prefix.
# ---------------------------------------------------------------------------

_log_context = threading.local()


def get_log_context() -> Dict[str, str]:
    """Return a copy of the current thread's log context fields."""
    return dict(getattr(_log_context, "fields", None) or {})


def set_log_context(**fields) -> None:
    """Merge the given fields into the current thread's log context."""
    current = dict(getattr(_log_context, "fields", None) or {})
    current.update(fields)
    _log_context.fields = current


def clear_log_context() -> None:
    """Remove all log context fields from the current thread."""
    _log_context.fields = None


@contextmanager
def log_context(**fields):
    """
    Stamp log records emitted inside the block with the given fields.

    Records emitted within the block are prefixed with the fields, e.g.
    ``with log_context(node="node1")`` logs ``[node=node1] ...``. The
    previous context is restored on exit, including on exceptions.

    Args:
        fields: Context fields to merge into the thread's log context.
    """
    previous = getattr(_log_context, "fields", None)
    set_log_context(**fields)
    try:
        yield
    finally:
        _log_context.fields = previous


def _format_context_tag(fields: Dict[str, str]) -> str:
    """Return the "[key=value ...]" prefix for the given context fields."""
    return "[{}]".format(" ".join(f"{k}={v}" for k, v in sorted(fields.items())))


_base_record_factory = logging.getLogRecordFactory()


def _contextual_record_factory(
    name, level, fn, lno, msg, args, exc_info, func=None, sinfo=None, **kwargs
):
    """Create a log record, prefixed with the thread's log context fields.

    Installed as the process-wide record factory so records from any logger
    -- cephci's handlers as well as third-party libraries emitting to the
    root handlers -- carry the concurrency context of their thread.

    Structured messages (dict/list/tuple) are not prefixed here: the
    f-string interpolation would stringify them before SensitiveLogFilter
    can redact them by key. The tag is stashed on the record instead, and
    the filter prepends it once the redacted message is rendered.
    """
    record = _base_record_factory(
        name, level, fn, lno, msg, args, exc_info, func=func, sinfo=sinfo, **kwargs
    )
    fields = getattr(_log_context, "fields", None)
    if fields:
        tag = _format_context_tag(fields)
        if isinstance(record.msg, str):
            record.msg = f"{tag} {record.msg}"
        else:
            record.context_tag = tag
    return record


logging.setLogRecordFactory(_contextual_record_factory)


class Log(logging.Logger):
    """CephCI Logger object to help streamline logging."""

    def __init__(self, name=None) -> None:
        """
        Initializes the logging mechanism.
        Args:
            name (str): Logger name (module name or other identifier).
        """
        super().__init__(name)
        logging.basicConfig(format=LOG_FORMAT, level=logging.INFO)
        # basicConfig installs an unfiltered handler on the root logger, and
        # "cephci" records propagate to it: the console would print messages
        # and tracebacks without redaction. Redact on the root handlers too.
        for handler in logging.getLogger().handlers:
            if not any(isinstance(f, SensitiveLogFilter) for f in handler.filters):
                handler.addFilter(SensitiveLogFilter())
        # self._logger = logging.getLogger(name)
        self._logger = logging.getLogger("cephci")

        # Set logger name
        if name:
            self.name = f"cephci.{name}"

        # Additional attributes
        self._log_level = self.getEffectiveLevel()
        self._log_dir = None
        self.log_format = LOG_FORMAT
        self._log_errors = []
        self.info = self._logger.info
        self.debug = self._logger.debug
        self.warning = self._logger.warning
        self.error = self._logger.error
        self.exception = self._logger.exception

    @property
    def rp_logger(self):
        return self.config.get("rp_logger")

    @property
    def log_dir(self) -> str:
        """Return the absolute path to the logging folder."""
        return self._log_dir

    @property
    def log_level(self) -> int:
        """Return the logging level."""
        return self._log_level

    @property
    def logger(self) -> logging.Logger:
        """Return the logger."""
        return self._logger

    @property
    def config(self) -> Dict:
        """Return the CephCI run configuration."""
        return TestMetaData()

    @property
    def run_id(self) -> str:
        """Return the unique identifier of the execution run."""
        return self.config.get("run_id")

    @property
    def metadata(self) -> Dict:
        """Return the metadata of the execution run."""
        return dict(
            {
                "test_run_id": self.run_id,
                "testing_tool": "cephci",
                "rhcs": self.config.get("rhcs"),
                "test_build": self.config.get("rhbuild", "released"),
                "rp_logger": self.config.get("rp_logger", None),
            }
        )

    def log_error(self, message: str) -> None:
        """Logs an error and appends it to the internal error tracker.

        Args:
            message (str): The error message to log and track.
        """
        self._log_errors.append(message)
        self.error(message)

    def configure_logger(self, test_name, run_dir, disable_console_log, **kwargs):
        """Configures a new FileHandler for the root logger.

        Args:
            test_name: name of the test being executed. used for naming the logfile
            run_dir: directory where logs are being placed
        Returns:
            URL where the log file can be viewed or None if the run_dir does not exist
        """
        if not os.path.isdir(run_dir):
            self._logger.error(
                f"Run directory '{run_dir}' does not exist, logs will not output to file."
            )
            return None

        self.close_and_remove_filehandlers()
        pass_filter = SensitiveLogFilter(name="cephci_filter")

        log_format = logging.Formatter(self.log_format)
        full_log_name = f"{test_name}.log"
        test_logfile = os.path.join(run_dir, full_log_name)
        self._logger.info(f"Test logfile: {test_logfile}")

        if disable_console_log:
            self._logger.propagate = False

        _handler = logging.FileHandler(test_logfile)
        _handler = logging.handlers.RotatingFileHandler(
            test_logfile,
            maxBytes=10 * 1024 * 1024,  # Set the maximum log file size to 10 MB
            backupCount=20,  # Keep up to 20 old log files which will be 200 MB per test case
        )
        _handler.setFormatter(log_format)
        _handler.addFilter(pass_filter)
        self._logger.addHandler(_handler)

        # error file handler
        err_logfile = os.path.join(run_dir, f"{test_name}.err")
        _err_handler = logging.FileHandler(err_logfile)
        _err_handler.setFormatter(log_format)
        _err_handler.setLevel(logging.ERROR)
        _err_handler.addFilter(pass_filter)
        self._logger.addHandler(_err_handler)

        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_handler.setFormatter(log_format)
        console_handler.addFilter(pass_filter)
        if not any(isinstance(h, logging.StreamHandler) for h in self._logger.handlers):
            self._logger.addHandler(console_handler)

        url_base = (
            magna_url + run_dir.split("/")[-1]
            if "/ceph/cephci-jenkins" in run_dir
            else run_dir
        )
        log_url = f"{url_base}/{full_log_name}"
        self._logger.debug("Completed log configuration")

        return log_url

    def close_and_remove_filehandlers(self):
        """Close FileHandlers and then remove them from the logger's handlers list."""
        handlers = self._logger.handlers[:]
        for handler in handlers:
            if isinstance(handler, logging.FileHandler):
                handler.close()
                self._logger.removeHandler(handler)


class SensitiveLogFilter(logging.Filter):
    """Filter known sensitive data from being logged."""

    excluded_words = [
        "access-key",
        "access_key",
        "api-key",
        "api_key",
        "keyring",
        "osp_cred",
        "passwd",
        "password",
        "private_key_password",
        "secret-key",
        "secret_key",
        "token",
    ]

    def redact_list(self, data):
        """Redact values in the iterator."""
        for i, v in enumerate(data):
            if isinstance(v, list):
                self.redact_list(data[i])
            elif isinstance(v, dict):
                self.redact_dict(data[i])
            elif isinstance(v, tuple):
                data[i] = self.redact(v)
            elif isinstance(v, (str, bytearray, bytes)):
                data[i] = self.redact_str(v)

    def redact_dict(self, data):
        """Redact values based on keys"""
        for _key in data.keys():
            if _key in self.excluded_words:
                data[_key] = "<masked>"
            elif isinstance(data[_key], dict):
                self.redact_dict(data[_key])
            elif isinstance(data[_key], list):
                self.redact_list(data[_key])
            elif isinstance(data[_key], tuple):
                data[_key] = self.redact(data[_key])
            elif isinstance(data[_key], (str, bytearray, bytes)):
                data[_key] = self.redact_str(data[_key])

    def redact_str(self, data):
        """Redact strings containing sensitive keys.

        Covers both keyword-adjacent forms (``password: value`` /
        ``password=value``) and Python dict-repr forms
        (``'password': 'value'``) that appear when f-strings stringify a
        config dict before the filter runs.
        """
        _words = "|".join(re.escape(w) for w in self.excluded_words)
        # Dict / JSON-style: 'password': 'secret' or "token": "secret"
        # (f-strings stringify configs before the filter; this catches dict repr).
        rtn = re.sub(
            rf"""(['"]?)({_words})\1\s*:\s*(['"])([^'"]*)\3""",
            r"\1\2\1: \3<masked>\3",
            data,
            flags=re.IGNORECASE,
        )
        # Keyword-adjacent (optional :/=): "password: value", "password=value",
        # and legacy space-separated "password something" / "passwd x".
        rtn = re.sub(
            rf'({_words})\s*[:=]?\s*(["\']?)([^\s"\']+)(\2)(\s|$)',
            r"\1 <masked>\5",
            rtn,
            flags=re.IGNORECASE,
        )
        return rtn

    def redact(self, msg):
        """Return the redacted message if sensitive data found.

        The method replaces strings that are captured after known words. If
        the method encounters a dict, the keys of the dict are scanned for
        excluded fields.
        """
        data = deepcopy(msg)

        if isinstance(data, dict):
            self.redact_dict(data)
            return data

        if isinstance(data, list):
            self.redact_list(data)
            return data

        if isinstance(data, tuple):
            return tuple(self.redact(arg) for arg in data)

        if isinstance(data, (str, bytearray, bytes)):
            data = data if isinstance(data, str) else str(data, "utf-8")
            return self.redact_str(data)

        # Basic types that require no processing
        return data

    def _redact_value(self, value, key=None):
        """Return a redacted copy of a structured value.

        Mirrors the redact_dict/redact_list semantics without the deepcopy:
        log arguments may carry objects that cannot be deep-copied, so the
        containers are rebuilt instead.
        """
        if key is not None and key in self.excluded_words:
            return "<masked>"
        if isinstance(value, dict):
            return {k: self._redact_value(v, key=k) for k, v in value.items()}
        if isinstance(value, list):
            return [self._redact_value(v) for v in value]
        if isinstance(value, tuple):
            return tuple(self._redact_value(v) for v in value)
        if isinstance(value, (str, bytearray, bytes)):
            data = value if isinstance(value, str) else str(value, "utf-8")
            return self.redact_str(data)
        return value

    def filter(self, record):
        """Modifies the log record.

        When password or passwd is found in the message, then the next word is
        masked. This is the assumption we are following based on

        - logging of passwords when registering the server
        - logging of password using as authentication.

        Structured messages and arguments (dict, list, tuple) are redacted
        by key BEFORE anything renders them: the record factory's context
        tag, getMessage() and the formatter all stringify such values, and
        the text regex cannot mask a value hidden inside a repr'd dict.

        The record's %-formatting is rendered eagerly so the redaction sees
        the final text: masking the format string alone would drop its
        placeholders, break the interpolation, and leak the raw arguments
        through logging's own error report. Tracebacks
        and stack traces are rendered by the formatter at emit time --
        after this filter -- so they are pre-rendered and redacted here;
        assigning ``exc_text`` makes the formatter reuse the redacted text
        instead of regenerating it.
        """
        # 1. key-based redaction while the structure is still a structure
        if isinstance(record.msg, (dict, list, tuple)):
            record.msg = self._redact_value(record.msg)
        if record.args:
            record.args = self._redact_value(record.args)

        # 2. render and apply the text regex, so patterns spanning the
        #    format string and its arguments are caught as well
        if isinstance(record.msg, str):
            try:
                message = record.getMessage()
            except Exception:  # noqa - malformed interpolation; args redacted above
                message = None
            if message is not None:
                record.msg = self.redact_str(message)
                record.args = ()
        elif not record.args:
            # structured message: render it (already masked) so the
            # formatter and the context tag below see plain text
            record.msg = str(record.msg)

        # 3. a context tag that could not be embedded in a structured
        #    message without stringifying it before redaction
        tag = getattr(record, "context_tag", None)
        if tag:
            record.context_tag = None
            if not isinstance(record.msg, str):
                record.msg = str(record.msg)
            record.msg = f"{tag} {record.msg}"

        if record.exc_info and record.exc_info[0] is not None:
            if not record.exc_text:
                record.exc_text = self.redact_str(
                    "".join(traceback.format_exception(*record.exc_info))
                )
        elif record.exc_text:
            record.exc_text = self.redact_str(record.exc_text)

        if record.stack_info:
            record.stack_info = self.redact_str(record.stack_info)

        return True
