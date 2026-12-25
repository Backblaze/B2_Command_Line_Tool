######################################################################
#
# File: test/unit/console_tool/test_authorize_account.py
#
# Copyright 2023 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
import io
from unittest import mock

import pytest
from b2sdk.v3 import ALL_CAPABILITIES

from b2._internal._cli.const import (
    B2_APPLICATION_KEY_ENV_VAR,
    B2_APPLICATION_KEY_ID_ENV_VAR,
    B2_ENVIRONMENT_ENV_VAR,
)


@pytest.fixture
def b2_cli_is_authorized_afterwards(b2_cli):
    assert b2_cli.account_info.get_account_auth_token() is None
    yield b2_cli
    assert b2_cli.account_info.get_account_auth_token() is not None


def test_authorize_with_bad_key(b2_cli):
    expected_stdout = ''
    expected_stderr = """
    ERROR: unable to authorize account: Invalid authorization token. Server said: secret key is wrong (unauthorized)
    """

    b2_cli._run_command(
        ['account', 'authorize', b2_cli.account_id, 'bad-app-key'],
        expected_stdout,
        expected_stderr,
        1,
    )
    assert b2_cli.account_info.get_account_auth_token() is None


def test_authorize_with_deleted_allowed_bucket(b2_cli):
    allowed = {
        'buckets': [{'id': 'bucket_0', 'name': None}],
        'capabilities': ['listBuckets'],
        'namePrefix': None,
    }
    with (
        mock.patch.object(b2_cli.b2_api, 'authorize_account'),
        mock.patch.object(b2_cli.account_info, 'get_allowed', return_value=allowed),
        mock.patch.object(b2_cli.account_info, 'clear', wraps=b2_cli.account_info.clear) as clear,
    ):
        b2_cli._run_command(
            ['account', 'authorize', b2_cli.account_id, b2_cli.master_key],
            expected_stdout='',
            expected_stderr="ERROR: application key is restricted to bucket id 'bucket_0', which no longer exists\n",
            expected_status=1,
        )
        clear.assert_called_once()
    assert b2_cli.account_info.get_account_auth_token() is None


@pytest.mark.parametrize(
    'command',
    [
        ['authorize-account'],
        ['authorize_account'],
        ['account', 'authorize'],
    ],
)
def test_authorize_with_good_key(b2_cli, b2_cli_is_authorized_afterwards, command):
    assert b2_cli.account_info.get_account_auth_token() is None

    expected_stderr = (
        ''
        if len(command) == 2
        else 'WARNING: `authorize-account` command is deprecated. Use `account authorize` instead.\n'
    )

    b2_cli._run_command([*command, b2_cli.account_id, b2_cli.master_key], None, expected_stderr, 0)

    assert b2_cli.account_info.get_account_auth_token() is not None


def test_authorize_using_env_variables(b2_cli):
    assert b2_cli.account_info.get_account_auth_token() is None

    with mock.patch.dict(
        'os.environ',
        {
            B2_APPLICATION_KEY_ID_ENV_VAR: b2_cli.account_id,
            B2_APPLICATION_KEY_ENV_VAR: b2_cli.master_key,
        },
    ):
        b2_cli._run_command(['account', 'authorize'], None, '', 0)

    # test deprecated command
    with mock.patch.dict(
        'os.environ',
        {
            B2_APPLICATION_KEY_ID_ENV_VAR: b2_cli.account_id,
            B2_APPLICATION_KEY_ENV_VAR: b2_cli.master_key,
        },
    ):
        b2_cli._run_command(
            ['authorize-account'],
            None,
            'WARNING: `authorize-account` command is deprecated. Use `account authorize` instead.\n',
            0,
        )

    assert b2_cli.account_info.get_account_auth_token() is not None


@pytest.mark.parametrize(
    'flags,realm_url',
    [
        ([], 'http://production.example.com'),
        (['--debug-logs'], 'http://production.example.com'),
        (['--environment', 'http://custom.example.com'], 'http://custom.example.com'),
        (['--environment', 'production'], 'http://production.example.com'),
        (['--dev'], 'http://api.backblazeb2.xyz:8180'),
        (['--staging'], 'https://api.backblaze.net'),
    ],
)
def test_authorize_towards_realm(
    b2_cli, b2_cli_is_authorized_afterwards, flags, realm_url, cwd_path, b2_cli_log_fix
):
    expected_stderr = f'Using {realm_url}\n' if any(f != '--debug-logs' for f in flags) else ''

    b2_cli._run_command(
        ['account', 'authorize', *flags, b2_cli.account_id, b2_cli.master_key],
        None,
        expected_stderr,
        0,
    )
    log_path = cwd_path / 'b2_cli.log'
    if '--debug-logs' in flags:
        assert f'Using {realm_url}\n' in log_path.read_text()
    else:
        assert not log_path.exists()


def test_authorize_towards_custom_realm_using_env(b2_cli, b2_cli_is_authorized_afterwards):
    expected_stderr = """
    Using http://custom2.example.com
    """

    with mock.patch.dict(
        'os.environ',
        {
            B2_ENVIRONMENT_ENV_VAR: 'http://custom2.example.com',
        },
    ):
        b2_cli._run_command(
            ['account', 'authorize', b2_cli.account_id, b2_cli.master_key],
            None,
            expected_stderr,
            0,
        )


def test_authorize_account_prints_account_info(b2_cli):
    expected_json = {
        'accountAuthToken': 'auth_token_0',
        'accountFilePath': None,
        'accountId': 'account-0',
        'allowed': {
            'buckets': None,
            'capabilities': sorted(ALL_CAPABILITIES),
            'namePrefix': None,
        },
        'apiUrl': 'http://api.example.com',
        'applicationKey': 'masterKey-0',
        'applicationKeyId': 'account-0',
        'downloadUrl': 'http://download.example.com',
        'isMasterKey': True,
        's3endpoint': 'http://s3.api.example.com',
    }

    b2_cli._run_command(
        ['account', 'authorize', b2_cli.account_id, b2_cli.master_key],
        expected_stderr='',
        expected_status=0,
        expected_json_in_stdout=expected_json,
    )


@pytest.mark.parametrize('missing', ['id', 'key'])
@pytest.mark.parametrize('no_input', [False, True])
def test_authorize_missing_credential_at_eof(b2_cli, monkeypatch, missing, no_input):
    monkeypatch.delenv(B2_APPLICATION_KEY_ID_ENV_VAR, raising=False)
    monkeypatch.delenv(B2_APPLICATION_KEY_ENV_VAR, raising=False)
    if missing == 'id':
        monkeypatch.setenv(B2_APPLICATION_KEY_ENV_VAR, b2_cli.master_key)
    else:
        monkeypatch.setenv(B2_APPLICATION_KEY_ID_ENV_VAR, b2_cli.account_id)

    with (
        mock.patch('builtins.input', side_effect=EOFError) as input_mock,
        mock.patch('getpass.getpass', side_effect=EOFError) as getpass_mock,
    ):
        b2_cli._run_command(
            ['account', 'authorize', *(['--no-input'] if no_input else [])],
            '',
            'ERROR: provide B2_APPLICATION_KEY_ID and B2_APPLICATION_KEY environment variables.\n',
            1,
        )
        if no_input:
            input_mock.assert_not_called()
            getpass_mock.assert_not_called()
        elif missing == 'id':
            input_mock.assert_called_once()
            getpass_mock.assert_not_called()
        else:
            input_mock.assert_not_called()
            getpass_mock.assert_called_once()


@pytest.mark.parametrize('no_input', [False, True])
def test_authorize_with_complete_environment_does_not_prompt(b2_cli, monkeypatch, no_input):
    monkeypatch.setenv(B2_APPLICATION_KEY_ID_ENV_VAR, b2_cli.account_id)
    monkeypatch.setenv(B2_APPLICATION_KEY_ENV_VAR, b2_cli.master_key)
    with (
        mock.patch('builtins.input', side_effect=AssertionError('unexpected prompt')),
        mock.patch('getpass.getpass', side_effect=AssertionError('unexpected prompt')),
    ):
        b2_cli._run_command(
            ['account', 'authorize', *(['--no-input'] if no_input else [])], None, '', 0
        )
    assert b2_cli.account_info.get_account_auth_token() is not None


def test_authorize_prompts_for_credentials(b2_cli, monkeypatch):
    monkeypatch.delenv(B2_APPLICATION_KEY_ID_ENV_VAR, raising=False)
    monkeypatch.delenv(B2_APPLICATION_KEY_ENV_VAR, raising=False)
    with (
        mock.patch('builtins.input', return_value=b2_cli.account_id) as input_mock,
        mock.patch('getpass.getpass', return_value=b2_cli.master_key) as getpass_mock,
    ):
        b2_cli._run_command(['account', 'authorize'], None, '', 0)
    input_mock.assert_called_once()
    getpass_mock.assert_called_once()
    assert b2_cli.account_info.get_account_auth_token() is not None


def test_authorize_piped_credentials(b2_cli, monkeypatch):
    monkeypatch.delenv(B2_APPLICATION_KEY_ID_ENV_VAR, raising=False)
    monkeypatch.delenv(B2_APPLICATION_KEY_ENV_VAR, raising=False)
    monkeypatch.setattr('sys.stdin', io.StringIO(f'{b2_cli.account_id}\n{b2_cli.master_key}\n'))
    with mock.patch('getpass.os.open', side_effect=OSError):
        b2_cli._run_command(['account', 'authorize'], None, '', 0)
    assert b2_cli.account_info.get_account_auth_token() is not None
