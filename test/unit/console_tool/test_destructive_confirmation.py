######################################################################
#
# File: test/unit/console_tool/test_destructive_confirmation.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
"""Exercise confirmation through the CLI and assert durable simulator state."""

import os
import subprocess
import sys
from contextlib import ExitStack
from unittest import mock

import pytest

CASES = [
    'rm',
    pytest.param('rm-id', marks=pytest.mark.apiver(from_ver=4)),
    'sync-delete',
    'sync-keep-days',
    'bucket-delete',
    'delete-bucket',
    'key-delete',
    'delete-key',
    'cancel-id',
    'cancel-bucket',
    'cancel-large-file',
    'cancel-all-unfinished-large-files',
    'replication-delete',
    'replication-delete-alias',
    'notification-delete',
    'notification-delete-alias',
    'delete-file-version',
    'file-unhide',
    'file-unhide-id',
]


@pytest.fixture(params=CASES)
def destructive_operation(request, b2_cli, api_bucket, tmp_path, apiver_int):
    """Return arguments and a reader of the resource the command would delete."""
    case = request.param
    api = b2_cli.b2_api
    bucket_name = api_bucket.name
    bucket_uri = f'b2://{bucket_name}'

    def file_versions():
        return tuple(
            (version.id_, version.file_name, version.action)
            for version, _ in api_bucket.ls(recursive=True, latest_only=False)
        )

    if case in ('bucket-delete', 'delete-bucket'):
        command = ['bucket', 'delete'] if case == 'bucket-delete' else ['delete-bucket']
        return [*command, bucket_name], lambda: tuple(b.id_ for b in api.list_buckets())
    if case in ('key-delete', 'delete-key'):
        key = api.create_key(['listBuckets'], 'disposable')
        command = ['key', 'delete'] if case == 'key-delete' else ['delete-key']
        return [*command, key.id_], lambda: tuple(k.id_ for k in api.list_keys())
    if case.startswith('cancel'):
        large_file = api.services.large_file.start_large_file(
            api_bucket.id_, 'unfinished', 'text/plain', {}
        )
        other = api.services.large_file.start_large_file(
            api_bucket.id_, 'another-unfinished', 'text/plain', {}
        )
        if case == 'cancel-id':
            command = ['file', 'large', 'unfinished', 'cancel', f'b2id://{large_file.file_id}']
        elif case == 'cancel-bucket':
            command = ['file', 'large', 'unfinished', 'cancel', bucket_uri]
        elif case == 'cancel-large-file':
            command = [case, large_file.file_id]
        else:
            command = [case, bucket_name]
        assert large_file.file_id != other.file_id
        return command, lambda: tuple(f.file_id for f in api_bucket.list_unfinished_large_files())
    if case.startswith('replication'):
        api.create_bucket('destination-bucket', 'allPrivate')
        b2_cli.run(['replication', 'setup', '--name', 'rule', bucket_name, 'destination-bucket'])
        command = (
            ['replication', 'delete'] if case == 'replication-delete' else ['replication-delete']
        )
        return [
            *command,
            bucket_name,
            'rule',
        ], lambda: api_bucket.get_fresh_state().replication.as_dict()
    if case.startswith('notification'):
        api_bucket.set_notification_rules(
            [
                {
                    'name': 'rule',
                    'eventTypes': ['b2:ObjectCreated:*'],
                    'isEnabled': True,
                    'objectNamePrefix': '',
                    'targetConfiguration': {
                        'targetType': 'webhook',
                        'url': 'https://example.com/webhook',
                    },
                }
            ]
        )
        command = (
            ['bucket', 'notification-rule', 'delete']
            if case == 'notification-delete'
            else ['notification-rules', 'delete']
        )
        return [*command, bucket_uri, 'rule'], api_bucket.get_notification_rules

    file = api_bucket.upload_bytes(b'original data', 'original.txt')
    if case.startswith('sync'):
        # Simulator timestamps start in 1970. Both versions are older than one day.
        if case == 'sync-keep-days':
            api_bucket.hide_file('original.txt')
            option = '--keep-days=1'
        else:
            option = '--delete'
        source = tmp_path / 'source'
        source.mkdir()
        (source / 'new.txt').write_text('new data')
        return ['sync', option, '--no-progress', str(source), bucket_uri], file_versions
    if case.startswith('file-unhide'):
        marker = api_bucket.hide_file(file.file_name)
        uri = f'b2id://{marker.id_}' if case == 'file-unhide-id' else f'{bucket_uri}/original.txt'
        return ['file', 'unhide', uri], file_versions
    if case == 'delete-file-version':
        return [case, file.file_name, file.id_], file_versions
    if case == 'rm-id':
        return ['rm', f'b2id://{file.id_}', '--no-progress'], file_versions
    command = ['rm', '--recursive', '--no-progress', bucket_uri]
    if apiver_int == 3:
        command = ['rm', '--recursive', '--no-progress', bucket_name]
    return command, file_versions


def invoke(b2_cli, argv):
    """Keep stderr (including alias warnings) for assertions; never accept a prompt."""
    with mock.patch('builtins.input', side_effect=AssertionError('confirmation must not prompt')):
        return b2_cli.run(argv, expected_status=0, expected_stderr=None)


@pytest.mark.parametrize('enabled', ['1', 'true', 'YES', 'on', ' enabled '])
def test_confirmation_refuses_without_changing_data(
    b2_cli, destructive_operation, monkeypatch, enabled
):
    argv, read_state = destructive_operation
    before = read_state()
    assert before
    monkeypatch.setenv('B2_REQUIRE_CONFIRMATION', enabled)
    with ExitStack() as stack:
        stack.enter_context(
            mock.patch('builtins.input', side_effect=AssertionError('confirmation must not prompt'))
        )
        mutations = [
            stack.enter_context(
                mock.patch.object(b2_cli.raw_api, method, wraps=getattr(b2_cli.raw_api, method))
            )
            for method in (
                'delete_file_version',
                'delete_bucket',
                'delete_key',
                'cancel_large_file',
                'update_bucket',
                'set_bucket_notification_rules',
                'upload_file',
                'hide_file',
                'start_large_file',
            )
        ]
        status, stdout, stderr = b2_cli.run(argv, expected_status=1, expected_stderr=None)
        for mutation in mutations:
            mutation.assert_not_called()
    assert read_state() == before, 'refused operation changed the resource'
    assert status == 1
    assert stdout == ''
    assert '--yes' in stderr
    assert 'B2_REQUIRE_CONFIRMATION' in stderr
    if argv[0] in ('rm', 'sync'):
        assert '--dry-run' in stderr


@pytest.mark.parametrize('environment', [None, '', '0', 'false', 'FALSE', 'no', 'off', ' false '])
def test_confirmation_disabled_preserves_behavior(
    b2_cli, destructive_operation, monkeypatch, environment
):
    argv, read_state = destructive_operation
    if environment is None:
        monkeypatch.delenv('B2_REQUIRE_CONFIRMATION', raising=False)
    else:
        monkeypatch.setenv('B2_REQUIRE_CONFIRMATION', environment)
    before = read_state()
    invoke(b2_cli, argv)
    assert read_state() != before


@pytest.mark.parametrize('environment', [None, '1'])
def test_confirmation_yes_runs_normally(b2_cli, destructive_operation, monkeypatch, environment):
    argv, read_state = destructive_operation
    if environment is None:
        monkeypatch.delenv('B2_REQUIRE_CONFIRMATION', raising=False)
    else:
        monkeypatch.setenv('B2_REQUIRE_CONFIRMATION', environment)
    before = read_state()
    invoke(b2_cli, [*argv, '--yes'])
    assert read_state() != before


@pytest.mark.parametrize(
    'destructive_operation',
    [
        'rm',
        pytest.param('rm-id', marks=pytest.mark.apiver(from_ver=4)),
        'sync-delete',
        'sync-keep-days',
    ],
    indirect=True,
)
def test_confirmation_dry_run_needs_no_yes(b2_cli, destructive_operation, monkeypatch):
    argv, read_state = destructive_operation
    monkeypatch.setenv('B2_REQUIRE_CONFIRMATION', '1')
    before = read_state()
    invoke(b2_cli, [*argv, '--dry-run'])
    assert read_state() == before


def test_confirmation_does_not_gate_normal_sync(b2_cli, api_bucket, tmp_path, monkeypatch):
    monkeypatch.setenv('B2_REQUIRE_CONFIRMATION', '1')
    (tmp_path / 'new.txt').write_text('new data')
    invoke(b2_cli, ['sync', '--no-progress', str(tmp_path), f'b2://{api_bucket.name}'])
    assert [v.file_name for v, _ in api_bucket.ls()] == ['new.txt']


@pytest.mark.parametrize(
    'argv', [['rm', '--recursive', 'b2://example-bucket/'], ['key', 'delete', 'example-key-id']]
)
def test_confirmation_without_terminal(cli_version, tmp_path, monkeypatch, argv):
    monkeypatch.setenv('B2_REQUIRE_CONFIRMATION', '1')
    monkeypatch.setenv('B2_ACCOUNT_INFO', str(tmp_path / 'account.sqlite'))
    monkeypatch.delenv('B2_APPLICATION_KEY_ID', raising=False)
    monkeypatch.delenv('B2_APPLICATION_KEY', raising=False)
    result = subprocess.run(
        [sys.executable, '-m', f'b2._internal.{cli_version}', *argv],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=10,
        env=os.environ.copy(),
    )
    assert result.returncode == 1
    assert result.stdout == ''
    assert 'B2_REQUIRE_CONFIRMATION' in result.stderr
    assert '--yes' in result.stderr


def test_confirmation_protects_local_sync_destination(b2_cli, api_bucket, tmp_path, monkeypatch):
    api_bucket.upload_bytes(b'new data', 'new.txt')
    original = tmp_path / 'original.txt'
    original.write_bytes(b'original data')
    argv = ['sync', '--delete', '--no-progress', f'b2://{api_bucket.name}', str(tmp_path)]
    monkeypatch.setenv('B2_REQUIRE_CONFIRMATION', '1')
    b2_cli.run(argv, expected_status=1, expected_stderr=None)
    assert original.read_bytes() == b'original data'
    assert sorted(p.name for p in tmp_path.iterdir()) == ['original.txt']
    invoke(b2_cli, [*argv, '--yes'])
    assert not original.exists()
    assert (tmp_path / 'new.txt').read_bytes() == b'new data'
