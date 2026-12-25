######################################################################
#
# File: test/unit/console_tool/test_error_suggestions.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
from io import StringIO
from unittest import mock

import pytest
from b2sdk.v3.exception import (
    AccessDenied,
    DuplicateBucketName,
    FileNotPresent,
    SSECKeyError,
    Unauthorized,
)

from b2._internal.console_tool import B2, BucketListBase


@pytest.mark.parametrize(
    'argv, suggestion', [(['bukcet', 'list'], 'bucket'), (['bucket', 'lits'], 'list')]
)
def test_unknown_command_suggests_closest_name(b2_cli, cli_version, capsys, argv, suggestion):
    with pytest.raises(SystemExit) as exc:
        b2_cli.console_tool_class(StringIO(), StringIO()).run_command([cli_version, *argv])
    out = capsys.readouterr()
    assert exc.value.code == 2
    assert 'invalid choice' in out.err
    assert f'Did you mean {suggestion!r}?' in out.err
    assert out.out  # Existing help on stdout is preserved.


def test_unknown_command_without_match_keeps_help(b2_cli, cli_version, capsys):
    with pytest.raises(SystemExit) as exc:
        b2_cli.console_tool_class(StringIO(), StringIO()).run_command([cli_version, 'zzzzzzzz'])
    out = capsys.readouterr()
    assert exc.value.code == 2
    assert out.out and 'invalid choice' in out.err
    assert 'Did you mean' not in out.err


@pytest.mark.parametrize(
    'error, suggested',
    [
        (Unauthorized('not authorized', 'unauthorized'), 'account get'),
        (AccessDenied(), 'account get'),
        (DuplicateBucketName('existing'), 'bucket list'),
        (FileNotPresent(file_id_or_name='missing'), 'ls'),
    ],
)
def test_sdk_errors_suggest_parseable_command(b2_cli, cli_version, error, suggested):
    b2_cli.authorize()
    stdout, stderr = StringIO(), StringIO()
    with mock.patch.object(BucketListBase, '_run', side_effect=error):
        status = b2_cli.console_tool_class(stdout, stderr).run_command(
            [cli_version, 'bucket', 'list']
        )
    assert status == 1
    assert stdout.getvalue() == ''
    assert stderr.getvalue().splitlines() == [f'ERROR: {error}', f'Try: {cli_version} {suggested}']
    parser = B2.create_parser(name=cli_version, b2_binary_name=cli_version)
    parser.parse_args(suggested.split())


def test_missing_list_buckets_capability_suggests_account_get(b2_cli, cli_version):
    b2_cli.authorize()
    b2_cli.run(['key', 'create', 'restricted', 'listKeys'], expected_stdout='appKeyId0 appKey0\n')
    stdout, stderr = StringIO(), StringIO()
    status = b2_cli.console_tool_class(stdout, stderr).run_command(
        [cli_version, 'account', 'authorize', 'appKeyId0', 'appKey0']
    )
    assert status == 1
    assert stdout.getvalue() == ''
    assert stderr.getvalue().splitlines() == [
        'ERROR: application key has no listBuckets capability, which is required for the b2 command-line tool',
        f'Try: {cli_version} account get',
    ]


def test_other_access_errors_do_not_suggest_account_get(b2_cli, cli_version):
    b2_cli.authorize()
    stdout, stderr = StringIO(), StringIO()
    error = SSECKeyError()
    with mock.patch.object(BucketListBase, '_run', side_effect=error):
        status = b2_cli.console_tool_class(stdout, stderr).run_command(
            [cli_version, 'bucket', 'list']
        )
    assert status == 1
    assert stdout.getvalue() == ''
    assert stderr.getvalue() == f'ERROR: {error}\n'
