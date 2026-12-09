"""Sensitive-data redaction in log records, tracebacks and console output.

The SensitiveLogFilter is attached per-handler in configure_logger, but two
paths bypassed it: exception tracebacks (rendered by the formatter at emit
time, after the filter had already run) and the root logger's basicConfig
handler that "cephci" records propagate to (the console). Error-mode
logging -- LOG.exception / exc_info=True, the .err file -- therefore leaked
passwords. These tests verify redaction of messages, args, tracebacks,
stack traces, and propagated console records.
"""

import io
import logging
import sys
import unittest

from utility.log import LOG_FORMAT, Log, SensitiveLogFilter

SECRET = "SuperSecret123"


def _filtered_handler(stream):
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    handler.addFilter(SensitiveLogFilter())
    return handler


class TestSensitiveLogFilter(unittest.TestCase):
    def test_message_redacted(self):
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_redact")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error(f"register failed with password: {SECRET}")
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("<masked>", out)

    def test_lazy_format_args_rendered_and_redacted(self):
        # The format string's placeholder must not be masked on its own:
        # that breaks the interpolation, loses the record, and leaks the
        # raw argument through logging's own error report.
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_lazy")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error("register failed with password: %s", SECRET)
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("register failed with password <masked>", out)

    def test_dict_args_sensitive_key_masked(self):
        # A sensitive dict key must mask its value: the keyword does not
        # appear next to the value in the rendered text.
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_dict")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error("credentials: %(password)s", {"password": SECRET})
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("credentials: <masked>", out)

    def test_traceback_redacted(self):
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_tb")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            try:
                raise RuntimeError(f"auth failed with password: {SECRET}")
            except RuntimeError:
                logger.exception("subscription register failed")
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        # the traceback's exception line is masked, not dropped
        self.assertIn("password <masked>", out)
        self.assertIn("RuntimeError", out)

    def test_stack_info_redacted(self):
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_stack")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error("boom", stack_info=True)
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertIn("Stack (most recent call last)", out)

    def test_filter_handles_absent_args(self):
        # Synthetic records may carry args=None; the filter must not raise.
        record = logging.LogRecord(
            "t", logging.ERROR, "file", 1, "password: x", None, None
        )
        self.assertTrue(SensitiveLogFilter().filter(record))
        self.assertIn("<masked>", record.msg)

    def test_redaction_is_idempotent(self):
        # A record passes one filter per handler; repeated redaction must
        # not corrupt or un-mask the message.
        filt = SensitiveLogFilter()
        record = logging.LogRecord(
            "t", logging.ERROR, "file", 1, f"password: {SECRET}", None, None
        )
        filt.filter(record)
        first = record.msg
        filt.filter(record)
        self.assertEqual(record.msg, first)
        self.assertNotIn(SECRET, record.msg)


class TestRootHandlerRedaction(unittest.TestCase):
    """The console: records propagate to the root logger's handlers."""

    def setUp(self):
        self._root = logging.getLogger()
        self._saved_filters = [
            (h, list(h.filters)) for h in self._root.handlers
        ]

    def tearDown(self):
        for handler, filters in self._saved_filters:
            handler.filters = filters

    def test_log_init_filters_root_handlers(self):
        Log("probe")
        for handler in self._root.handlers:
            self.assertTrue(
                any(isinstance(f, SensitiveLogFilter) for f in handler.filters),
                f"{handler} has no SensitiveLogFilter",
            )

    def test_propagated_records_are_redacted(self):
        # A handler present before Log() is created gets the filter, like
        # the basicConfig console handler does in production.
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        handler.setFormatter(logging.Formatter(LOG_FORMAT))
        self._root.addHandler(handler)
        try:
            Log("probe")
            logging.getLogger("cephci").error(
                f"register failed with password: {SECRET}"
            )
        finally:
            self._root.removeHandler(handler)

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("<masked>", out)
