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
import unittest

from utility.log import LOG_FORMAT, Log, SensitiveLogFilter, log_context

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

    def test_dict_arg_redacted_before_render(self):
        # A dict passed through %s is stringified by the rendering; the
        # key-based mask must happen before that, where the text regex
        # cannot see through the repr'd dict ("password': 'x'" does not
        # match the keyword-adjacent pattern).
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_dict_render")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error("cfg %s", {"password": SECRET, "token": "abc"})
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("<masked>", out)

    def test_nested_structured_arg_redacted(self):
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_nested_dict")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error("cfg %s", {"auth": {"token": SECRET}})
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("<masked>", out)

    def test_dict_message_redacted(self):
        # A structured message is stringified by the formatter; it must be
        # redacted by key before that happens.
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_dict_msg")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error({"password": SECRET})
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("<masked>", out)

    def test_context_tag_does_not_break_dict_redaction(self):
        # The record factory must not stringify a structured message to
        # prefix the thread's context tag: that would render the dict
        # before the key-based redaction runs.
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_tag_dict")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            with log_context(node="node1"):
                logger.error("cfg %s", {"password": SECRET})
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("[node=node1]", out)
        self.assertIn("<masked>", out)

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

    def test_osp_cred_subtree_masked(self):
        # run.py injects the full osp-cred YAML under config["osp_cred"];
        # the whole subtree must be masked on structured dumps.
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_osp_cred")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error(
                "cfg %s",
                {
                    "osp_cred": {
                        "globals": {
                            "openstack-credentials": {
                                "username": "ci-user",
                                "password": SECRET,
                            }
                        }
                    }
                },
            )
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertNotIn("ci-user", out)
        self.assertIn("'osp_cred': '<masked>'", out)

    def test_secret_key_and_api_key_masked(self):
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_cloud_keys")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error(
                "cfg %s",
                {"secret_key": SECRET, "api_key": "eyJhbGciOi", "api-key": "onecloud"},
            )
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertNotIn("eyJhbGciOi", out)
        self.assertNotIn("onecloud", out)
        self.assertIn("<masked>", out)

    def test_dict_repr_in_fstring_redacted(self):
        # f-strings stringify before the filter; dict-repr redaction must
        # still mask 'password': 'value' forms.
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_dict_repr")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error(f"config: {{'password': '{SECRET}', 'token': 'abc'}}")
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("<masked>", out)

    def test_space_separated_secret_still_masked(self):
        # Legacy contract from unittests/utility/test_log.py: the word after
        # password/passwd/token is masked even without ':' or '='.
        stream = io.StringIO()
        logger = logging.getLogger("cephci.test_space_sep")
        logger.propagate = False
        logger.addHandler(_filtered_handler(stream))
        try:
            logger.error("This has password %s.", SECRET)
            logger.error("passwd %s", "x")
            logger.error("Has token %s", "secret")
        finally:
            logger.removeHandler(logger.handlers[0])

        out = stream.getvalue()
        self.assertNotIn(SECRET, out)
        self.assertIn("password <masked>", out)
        self.assertIn("passwd <masked>", out)
        self.assertIn("token <masked>", out)


class TestRootHandlerRedaction(unittest.TestCase):
    """The console: records propagate to the root logger's handlers."""

    def setUp(self):
        self._root = logging.getLogger()
        self._saved_filters = [(h, list(h.filters)) for h in self._root.handlers]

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
