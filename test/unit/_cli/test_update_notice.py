######################################################################
#
# File: test/unit/_cli/test_update_notice.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
import http.client
import importlib
import io
import json
import logging
import os
import sys
import time
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import platformdirs
import pytest

from b2._internal._cli import update_notice
from b2._internal.version import VERSION

NOTICE = (
    f'A newer version of b2 is available ({VERSION} -> 999.0). '
    "Run 'pip install --upgrade b2' to update.\n"
)


class Terminal(io.StringIO):
    def isatty(self):
        return True


@pytest.fixture
def terminal_invocation(monkeypatch, tmp_path, cli_version, console_tool_class, mock_signal):
    registry = importlib.import_module(f'b2._internal.{cli_version}.registry')
    # A real version command needs an account-info object but no credentials or service.
    monkeypatch.setattr(console_tool_class, '_initialize_b2_api', Mock())
    monkeypatch.setattr(logging, 'shutdown', lambda: None)
    monkeypatch.setattr(platformdirs, 'user_cache_dir', lambda **kwargs: str(tmp_path))
    for name in (
        'B2_NO_UPDATE_CHECK',
        'CI',
        'CONTINUOUS_INTEGRATION',
        'GITHUB_ACTIONS',
        'GITLAB_CI',
        'JENKINS_URL',
        'BUILD_BUILDID',
        'TF_BUILD',
        'BUILDKITE',
        'CIRCLECI',
        'TRAVIS',
        'TEAMCITY_VERSION',
    ):
        monkeypatch.delenv(name, raising=False)

    connection_type = Mock()
    connection_type.return_value.getresponse.return_value = response = Mock(status=200)
    response.read.return_value = json.dumps({'info': {'version': '999.0'}}).encode()
    monkeypatch.setattr(http.client, 'HTTPSConnection', connection_type)
    monkeypatch.setattr(update_notice.ssl, 'create_default_context', Mock())

    def run(*args, redirected=None):
        stdin, stdout, stderr = [
            io.StringIO() if redirected == name else Terminal()
            for name in ('stdin', 'stdout', 'stderr')
        ]

        def exit_cli(code):
            raise SystemExit(code)

        with monkeypatch.context() as context:
            context.setattr(sys, 'stdin', stdin)
            context.setattr(sys, 'stdout', stdout)
            context.setattr(sys, 'stderr', stderr)
            context.setattr(sys, 'argv', [cli_version, 'version', *args])
            context.setattr(os, '_exit', exit_cli)
            with pytest.raises(SystemExit) as exit_status:
                registry.main()
        return exit_status.value.code, stdout.getvalue(), stderr.getvalue()

    return run, connection_type


@pytest.fixture
def invocation(terminal_invocation, monkeypatch):
    # Response and cache tests control the worker schedule and clock. The
    # unresponsive-server test uses the real thread and deadline.
    def immediate_worker(*, target, args, daemon):
        return SimpleNamespace(start=lambda: target(*args))

    monkeypatch.setattr(update_notice, 'threading', SimpleNamespace(Thread=immediate_worker))
    monkeypatch.setattr(
        update_notice, 'time', SimpleNamespace(time=time.time, monotonic=lambda: 0.0)
    )
    return terminal_invocation


def test_interactive_cli_notifies_once_within_cache_window(invocation):
    run, connection_type = invocation
    code, stdout, stderr = run()
    assert code == 0
    assert VERSION in stdout
    assert stderr == NOTICE
    connection_type.assert_called_once()
    request = connection_type.return_value.request
    request.assert_called_once_with(
        'GET',
        '/pypi/b2/json',
        headers={'Accept': 'application/json', 'User-Agent': 'b2'},
    )
    assert connection_type.call_args.args == ('pypi.org',)

    assert run() == (0, stdout, '')
    connection_type.assert_called_once()


@pytest.mark.parametrize('env_var', ['CI', 'GITHUB_ACTIONS', 'GITLAB_CI', 'B2_NO_UPDATE_CHECK'])
def test_update_notice_disabled_by_environment(invocation, monkeypatch, env_var):
    run, connection_type = invocation
    monkeypatch.setenv(env_var, '')
    code, stdout, stderr = run()
    assert code == 0
    assert VERSION in stdout
    assert stderr == ''
    connection_type.assert_not_called()


@pytest.mark.parametrize('stream', ['stdin', 'stdout', 'stderr'])
def test_update_notice_requires_a_terminal(invocation, stream):
    run, connection_type = invocation
    code, stdout, stderr = run(redirected=stream)
    assert code == 0
    assert VERSION in stdout
    assert stderr == ''
    connection_type.assert_not_called()


def test_quiet_command_does_not_check_for_updates(invocation):
    run, connection_type = invocation
    assert run('--quiet') == (0, '', '')
    connection_type.assert_not_called()


def test_network_failure_preserves_exit_status_and_output(invocation):
    run, connection_type = invocation
    connection_type.return_value.request.side_effect = TimeoutError
    baseline = run(redirected='stderr')
    assert run() == baseline
    assert run() == baseline
    connection_type.return_value.request.assert_called_once()


@pytest.mark.parametrize('payload', [b'invalid JSON', b'{"info":{"version":"9\\nforged output"}}'])
def test_invalid_response_cannot_write_to_stderr(invocation, payload):
    run, connection_type = invocation
    response = connection_type.return_value.getresponse.return_value
    response.read.return_value = payload
    assert run() == run(redirected='stderr')
    connection_type.return_value.request.assert_called_once()
    response.read.assert_called_once()


def test_check_resumes_after_cache_expires(invocation, monkeypatch):
    run, connection_type = invocation
    clock = update_notice.time
    monkeypatch.setattr(clock, 'time', lambda: 100_000)

    assert run()[2] == NOTICE
    clock.time = lambda: 100_000 + 24 * 60 * 60
    assert run()[2] == ''
    clock.time = lambda: 100_000 + 24 * 60 * 60 + 1
    assert run()[2] == NOTICE
    assert connection_type.call_count == 2


def test_current_version_has_no_notice(invocation):
    run, connection_type = invocation
    response = connection_type.return_value.getresponse.return_value
    response.read.return_value = json.dumps({'info': {'version': VERSION}}).encode()
    assert run() == run(redirected='stderr')
    connection_type.return_value.request.assert_called_once()


def test_unresponsive_server_does_not_hold_cli_open(terminal_invocation):
    run, connection_type = terminal_invocation
    started, release, finished = Event(), Event(), Event()

    def stall(*args, **kwargs):
        started.set()
        release.wait(timeout=5)
        finished.set()
        raise TimeoutError

    connection_type.return_value.request.side_effect = stall
    try:
        assert run() == run(redirected='stderr')
        assert started.is_set()
        assert not finished.is_set()
    finally:
        release.set()
        if started.is_set():
            assert finished.wait(timeout=2)


def test_response_received_after_deadline_is_ignored(invocation, monkeypatch):
    run, connection_type = invocation
    clock = SimpleNamespace(time=time.time, monotonic=lambda: 0.0)
    monkeypatch.setattr(update_notice, 'time', clock)
    response = connection_type.return_value.getresponse.return_value

    def late_success(*args):
        clock.monotonic = lambda: 2.0
        return response.read.return_value

    response.read.side_effect = late_success
    assert run() == run(redirected='stderr')
    response.read.assert_called_once()


def test_interrupting_the_optional_wait_is_silent(monkeypatch):
    notice = update_notice.UpdateNotice(VERSION)
    monkeypatch.setattr(notice.result, 'get', Mock(side_effect=KeyboardInterrupt))
    stderr = io.StringIO()
    try:
        notice.write_to(stderr)
    except KeyboardInterrupt:
        pytest.fail('The optional wait propagated KeyboardInterrupt')
    assert stderr.getvalue() == ''
