from unittest import mock

import requests

from utility.ibm_vm_cleanup import (
    _console_url_for_build,
    collect_jenkins_protected_vm_names,
)


class _FakeResponse:
    """Minimal stand-in for ``requests.Response``."""

    def __init__(self, status_code=200, json_data=None, lines=None):
        self.status_code = status_code
        self._json = json_data or {}
        self._lines = lines or []

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError("status {s}".format(s=self.status_code))

    def iter_lines(self, decode_unicode=True):
        return iter(self._lines)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class TestConsoleUrlForBuild:
    def test_rebases_jenkins_root_url_onto_caller_origin(self):
        assert (
            _console_url_for_build(
                "https://jenkins.example.com", "https://149.81.216.83/job/foo/42/"
            )
            == "https://jenkins.example.com/job/foo/42/consoleText"
        )

    def test_keeps_path_when_origins_match(self):
        assert (
            _console_url_for_build(
                "https://jenkins.example.com/",
                "https://jenkins.example.com/job/foo/42/",
            )
            == "https://jenkins.example.com/job/foo/42/consoleText"
        )

    def test_handles_port_and_nested_folders(self):
        assert (
            _console_url_for_build(
                "http://jenkins.example.com:8080",
                "https://localhost/job/squid-rados-regression-ci/31/",
            )
            == "http://jenkins.example.com:8080/job/squid-rados-regression-ci/31/consoleText"
        )

    def test_handles_relative_build_url(self):
        assert (
            _console_url_for_build("https://jenkins.example.com", "job/foo/42/")
            == "https://jenkins.example.com/job/foo/42/consoleText"
        )


class TestCollectJenkinsProtectedVmNames:
    @mock.patch("utility.ibm_vm_cleanup.requests.get")
    def test_console_fetch_uses_caller_origin_not_jenkins_root_url(self, mock_get):
        """
        Build URLs from the executors API carry Jenkins's configured root URL
        (here a raw IP whose certificate cannot be verified). The consoleText
        fetch must be rebased onto the caller-provided jenkins_url instead.
        """
        api_response = _FakeResponse(
            json_data={
                "computer": [
                    {
                        "executors": [
                            {
                                "currentExecutable": {
                                    "url": (
                                        "https://149.81.216.83/job/"
                                        "squid-rados-regression-ci/31/"
                                    )
                                }
                            }
                        ],
                        "oneOffExecutors": [],
                    }
                ]
            }
        )
        console_response = _FakeResponse(
            lines=[
                "+ python run.py --instances-name squid-rados-31",
                "Starting to create VM with name squid-rados-31-node1",
            ]
        )
        mock_get.side_effect = [api_response, console_response]

        vm_names, prefixes = collect_jenkins_protected_vm_names(
            "https://jenkins.qe.ceph.au.lab", None
        )

        console_call = mock_get.call_args_list[1]
        assert console_call.args[0] == (
            "https://jenkins.qe.ceph.au.lab/job/squid-rados-regression-ci/31/consoleText"
        )
        assert vm_names == {"squid-rados-31-node1"}
        assert prefixes == {"squid-rados-31"}

    @mock.patch("utility.ibm_vm_cleanup.requests.get")
    def test_finished_build_404_is_skipped(self, mock_get):
        api_response = _FakeResponse(
            json_data={
                "computer": [
                    {
                        "executors": [
                            {
                                "currentExecutable": {
                                    "url": "https://149.81.216.83/job/baz/2/"
                                }
                            }
                        ],
                        "oneOffExecutors": [],
                    },
                    {
                        "executors": [],
                        "oneOffExecutors": [
                            {
                                "currentExecutable": {
                                    "url": "https://149.81.216.83/job/foo/1/"
                                }
                            }
                        ],
                    },
                ]
            }
        )
        running = _FakeResponse(lines=["Starting to create VM with name bar-node1"])
        finished = _FakeResponse(status_code=404)
        mock_get.side_effect = [api_response, running, finished]

        vm_names, _ = collect_jenkins_protected_vm_names(
            "https://jenkins.example.com", None
        )

        assert vm_names == {"bar-node1"}

    @mock.patch("utility.ibm_vm_cleanup.requests.get")
    def test_verify_disabled_is_passed_to_all_requests(self, mock_get):
        api_response = _FakeResponse(
            json_data={
                "computer": [
                    {
                        "executors": [
                            {
                                "currentExecutable": {
                                    "url": "https://149.81.216.83/job/foo/42/"
                                }
                            }
                        ],
                        "oneOffExecutors": [],
                    }
                ]
            }
        )
        console_response = _FakeResponse(lines=[])
        mock_get.side_effect = [api_response, console_response]

        collect_jenkins_protected_vm_names(
            "https://jenkins.example.com", None, verify=False
        )

        for call in mock_get.call_args_list:
            assert call.kwargs["verify"] is False

    @mock.patch("utility.ibm_vm_cleanup.requests.get")
    def test_verify_enabled_by_default(self, mock_get):
        api_response = _FakeResponse(json_data={"computer": []})
        mock_get.side_effect = [api_response]

        collect_jenkins_protected_vm_names("https://jenkins.example.com", None)

        assert mock_get.call_args.kwargs["verify"] is True
