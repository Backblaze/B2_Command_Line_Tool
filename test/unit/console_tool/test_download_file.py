######################################################################
#
# File: test/unit/console_tool/test_download_file.py
#
# Copyright 2023 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
import os
import pathlib
import subprocess

import pytest

from b2._internal import console_tool
from test.helpers import skip_on_windows
from test.unit.console_tool.test_command_regressions import run_no_traceback


@skip_on_windows(reason='symlink creation requires privileges on Windows')
@pytest.mark.parametrize('redirect', ['parent', 'nested-parent', 'dangling-file'])
def test_directory_download_rejects_symlink_escape(b2_cli, api_bucket, tmp_path, redirect):
    destination = tmp_path / 'downloads'
    destination.mkdir()
    outside = tmp_path / 'outside'
    outside.mkdir()
    sentinel = outside / 'existing.txt'
    sentinel.write_text('unchanged')
    if redirect == 'dangling-file':
        remote_name = 'probe.txt'
        (destination / remote_name).symlink_to(outside / 'probe.txt')
    else:
        parent = destination
        if redirect == 'nested-parent':
            parent = destination / 'nested'
            parent.mkdir()
        (parent / 'link').symlink_to(outside, target_is_directory=True)
        remote_name = ('nested/' if redirect == 'nested-parent' else '') + 'link/probe.txt'
    uploaded = api_bucket.upload_bytes(b'payload', remote_name)
    status, _, stderr = run_no_traceback(
        b2_cli, ['file', 'download', f'b2id://{uploaded.id_}', str(destination)]
    )
    assert status == 1
    assert 'outside download directory' in stderr
    assert sorted(path.name for path in outside.iterdir()) == ['existing.txt']
    assert sentinel.read_text() == 'unchanged'


def test_directory_download_allows_contained_nested_path(b2_cli, api_bucket, tmp_path):
    destination = tmp_path / 'downloads'
    (destination / 'nested').mkdir(parents=True)
    uploaded = api_bucket.upload_bytes(b'payload', 'nested/probe.txt')
    b2_cli.run(['file', 'download', '--quiet', f'b2id://{uploaded.id_}', str(destination)])
    assert (destination / 'nested' / 'probe.txt').read_bytes() == b'payload'


@skip_on_windows(reason='symlink creation requires privileges on Windows')
@pytest.mark.parametrize('selected_root_is_link', [False, True])
def test_directory_download_allows_contained_symlinks(
    b2_cli, api_bucket, tmp_path, selected_root_is_link
):
    real_directory = tmp_path / 'real'
    (real_directory / 'nested').mkdir(parents=True)
    link = tmp_path / 'link' if selected_root_is_link else real_directory / 'link'
    link.symlink_to(
        real_directory if selected_root_is_link else real_directory / 'nested',
        target_is_directory=True,
    )
    destination = link if selected_root_is_link else real_directory
    remote_name = 'nested/probe.txt' if selected_root_is_link else 'link/probe.txt'
    uploaded = api_bucket.upload_bytes(b'payload', remote_name)
    b2_cli.run(['file', 'download', '--quiet', f'b2id://{uploaded.id_}', str(destination)])
    assert (real_directory / 'nested' / 'probe.txt').read_bytes() == b'payload'


@pytest.mark.skipif(os.name != 'nt', reason='Windows directory junction')
def test_directory_download_rejects_junction_escape(b2_cli, api_bucket, tmp_path):
    destination = tmp_path / 'downloads'
    destination.mkdir()
    outside = tmp_path / 'outside'
    outside.mkdir()
    subprocess.run(
        ['cmd', '/c', 'mklink', '/J', str(destination / 'link'), str(outside)],
        capture_output=True,
        check=True,
    )
    uploaded = api_bucket.upload_bytes(b'payload', 'link/probe.txt')
    status, _, stderr = run_no_traceback(
        b2_cli, ['file', 'download', f'b2id://{uploaded.id_}', str(destination)]
    )
    assert status == 1
    assert 'outside download directory' in stderr
    assert list(outside.iterdir()) == []


EXPECTED_STDOUT_DOWNLOAD = """
File name:           file1.txt
File id:             9999
Output file path:    {output_path}
File size:           11
Content type:        b2/x-auto
Content sha1:        2aae6c35c94fcfb415dbe95f408b9ce91ee846ed
Encryption:          mode=SSE-B2, algorithm=AES256
Retention:           none
Legal hold:          <unset>
INFO src_last_modified_millis: 1500111222000
Checksum matches
Download finished
"""


@skip_on_windows(reason='POSIX permission bits and umask required')
@pytest.mark.parametrize(
    'umask, expected_mode',
    [
        (0o022, 0o644),  # a normal umask keeps the usual readable download
        (0o002, 0o664),  # a group-writable umask is honored (it was always 0644 before)
        (0o077, 0o600),  # a private umask keeps the collision file private (the old bug)
        (0o200, 0o666),  # an owner-write-stripping umask must not break the reopen/download
    ],
)
def test_collision_download_respects_umask(b2_cli, uploaded_file, tmp_path, umask, expected_mode):
    destination = tmp_path / 'downloads'
    destination.mkdir()
    existing = destination / uploaded_file['fileName']
    existing.write_text('original')

    previous_umask = os.umask(umask)
    try:
        b2_cli.run(['file', 'download', '--quiet', 'b2id://9999', str(destination)])
    finally:
        os.umask(previous_umask)

    output = next(path for path in destination.iterdir() if path != existing)
    # The download must succeed (it reopens the file to write, so it must stay
    # owner-writable even under an owner-write-stripping umask) ...
    assert existing.read_text() == 'original'
    assert output.read_text() == uploaded_file['content']
    # ... and get the umask-filtered 0666 an ordinary download gets, never a fixed 0644.
    assert output.stat().st_mode & 0o777 == expected_mode


@skip_on_windows(reason='POSIX permission bits and symlinks required')
def test_collision_download_never_touches_process_umask(
    b2_cli, uploaded_file, tmp_path, monkeypatch
):
    """Reading the umask means setting it, which races with other threads creating files."""
    destination = tmp_path / 'downloads'
    destination.mkdir()
    (destination / uploaded_file['fileName']).write_text('original')

    def forbidden_umask(*args, **kwargs):
        raise AssertionError('os.umask must not be called: it is process-global and racy')

    monkeypatch.setattr(os, 'umask', forbidden_umask)

    b2_cli.run(['file', 'download', '--quiet', 'b2id://9999', str(destination)])


@skip_on_windows(reason='POSIX permission bits and symlinks required')
def test_collision_download_does_not_follow_planted_symlink(
    b2_cli, uploaded_file, tmp_path, monkeypatch
):
    """A symlink already at the candidate name must be skipped, never chmod'ed or written."""
    destination = tmp_path / 'downloads'
    destination.mkdir()
    (destination / uploaded_file['fileName']).write_text('original')

    victim = tmp_path / 'victim'
    victim.write_text('secret')
    victim.chmod(0o600)
    stem, suffix = os.path.splitext(uploaded_file['fileName'])
    (destination / f'{stem}deadbeef{suffix}').symlink_to(victim)

    tokens = iter(['deadbeef'])
    monkeypatch.setattr(
        console_tool.secrets, 'token_hex', lambda n: next(tokens, None) or 'cafef00d'
    )
    previous_umask = os.umask(0o022)
    try:
        b2_cli.run(['file', 'download', '--quiet', 'b2id://9999', str(destination)])
    finally:
        os.umask(previous_umask)

    assert victim.read_text() == 'secret'
    assert victim.stat().st_mode & 0o777 == 0o600
    output = destination / f'{stem}cafef00d{suffix}'
    assert output.read_text() == uploaded_file['content']
    assert not output.is_symlink()


def test_collision_download_gives_up_when_every_candidate_name_is_taken(
    b2_cli, uploaded_file, tmp_path, monkeypatch
):
    destination = tmp_path / 'downloads'
    destination.mkdir()
    (destination / uploaded_file['fileName']).write_text('original')
    stem, suffix = os.path.splitext(uploaded_file['fileName'])
    (destination / f'{stem}aaaaaaaa{suffix}').write_text('taken')
    monkeypatch.setattr(console_tool.secrets, 'token_hex', lambda n: 'aaaaaaaa')

    b2_cli.run(
        ['file', 'download', '--quiet', 'b2id://9999', str(destination)],
        expected_stderr=f'ERROR: Unable to create a unique download file name in {destination}\n',
        expected_status=1,
    )


@pytest.mark.parametrize('command', ['uri', 'id', 'name'])
@pytest.mark.parametrize('flag', [None, '--no-progress', '--quiet'])
def test_stdout_download_is_only_binary_content(
    b2_cli, bucket, local_file, command, flag, capfdbinary
):
    content = b'\x00\xffbinary\r\ncontent\x00'
    local_file.write_bytes(content)
    b2_cli.run(['file', 'upload', '--quiet', bucket, str(local_file), 'binary.dat'])
    if command == 'uri':
        argv = ['file', 'download', f'b2://{bucket}/binary.dat']
        warning = ''
    elif command == 'id':
        argv = ['download-file-by-id', '9999']
        warning = (
            'WARNING: `download-file-by-id` command is deprecated. Use `file download` instead.\n'
        )
    else:
        argv = ['download-file-by-name', bucket, 'binary.dat']
        warning = (
            'WARNING: `download-file-by-name` command is deprecated. Use `file download` instead.\n'
        )
    capfdbinary.readouterr()
    b2_cli.run([*argv, '-', *([flag] if flag else [])], expected_stdout='', expected_stderr=warning)
    assert capfdbinary.readouterr().out == content


@pytest.mark.parametrize(
    'flag,expected_stdout',
    [
        ('--no-progress', EXPECTED_STDOUT_DOWNLOAD),
        ('-q', ''),
        ('--quiet', ''),
    ],
)
def test_download_file_by_uri__flag_support(b2_cli, uploaded_file, tmp_path, flag, expected_stdout):
    output_path = tmp_path / 'output.txt'

    b2_cli.run(
        ['file', 'download', flag, 'b2id://9999', str(output_path)],
        expected_stdout=expected_stdout.format(output_path=pathlib.Path(output_path).resolve()),
    )
    assert output_path.read_text() == uploaded_file['content']

    b2_cli.run(
        ['download-file', flag, 'b2id://9999', str(output_path)],
        expected_stderr='WARNING: `download-file` command is deprecated. Use `file download` instead.\n',
        expected_stdout=expected_stdout.format(output_path=pathlib.Path(output_path).resolve()),
    )
    assert output_path.read_text() == uploaded_file['content']


@pytest.mark.parametrize(
    'b2_uri',
    [
        'b2://my-bucket/file1.txt',
        'b2id://9999',
    ],
)
def test_download_file_by_uri__b2_uri_support(b2_cli, uploaded_file, tmp_path, b2_uri):
    output_path = tmp_path / 'output.txt'

    b2_cli.run(
        ['file', 'download', b2_uri, str(output_path)],
        expected_stdout=EXPECTED_STDOUT_DOWNLOAD.format(
            output_path=pathlib.Path(output_path).resolve()
        ),
    )
    assert output_path.read_text() == uploaded_file['content']


@pytest.mark.parametrize(
    'flag,expected_stdout',
    [
        ('--no-progress', EXPECTED_STDOUT_DOWNLOAD),
        ('-q', ''),
        ('--quiet', ''),
    ],
)
def test_download_file_by_name(b2_cli, local_file, uploaded_file, tmp_path, flag, expected_stdout):
    output_path = tmp_path / 'output.txt'

    b2_cli.run(
        [
            'download-file-by-name',
            flag,
            uploaded_file['bucket'],
            uploaded_file['fileName'],
            str(output_path),
        ],
        expected_stdout=expected_stdout.format(output_path=pathlib.Path(output_path).resolve()),
        expected_stderr='WARNING: `download-file-by-name` command is deprecated. Use `file download` instead.\n',
    )
    assert output_path.read_text() == uploaded_file['content']


@pytest.mark.parametrize(
    'flag,expected_stdout',
    [
        ('--no-progress', EXPECTED_STDOUT_DOWNLOAD),
        ('-q', ''),
        ('--quiet', ''),
    ],
)
def test_download_file_by_id(b2_cli, uploaded_file, tmp_path, flag, expected_stdout):
    output_path = tmp_path / 'output.txt'

    b2_cli.run(
        ['download-file-by-id', flag, '9999', str(output_path)],
        expected_stdout=expected_stdout.format(output_path=pathlib.Path(output_path).resolve()),
        expected_stderr='WARNING: `download-file-by-id` command is deprecated. Use `file download` instead.\n',
    )
    assert output_path.read_text() == uploaded_file['content']


@skip_on_windows(reason='os.mkfifo is not supported on Windows')
def test_download_file_by_name__named_pipe(
    b2_cli, local_file, uploaded_file, tmp_path, bg_executor
):
    output_path = tmp_path / 'output.txt'
    os.mkfifo(output_path)

    output_string = None

    def reader():
        nonlocal output_string
        output_string = output_path.read_text()

    reader_future = bg_executor.submit(reader)

    b2_cli.run(
        [
            'download-file-by-name',
            '--no-progress',
            uploaded_file['bucket'],
            uploaded_file['fileName'],
            str(output_path),
        ],
        expected_stdout=EXPECTED_STDOUT_DOWNLOAD.format(
            output_path=pathlib.Path(output_path).resolve()
        ),
        expected_stderr='WARNING: `download-file-by-name` command is deprecated. Use `file download` instead.\n',
    )
    reader_future.result(timeout=1)
    assert output_string == uploaded_file['content']


@pytest.fixture
def uploaded_stdout_txt(b2_cli, bucket, local_file, tmp_path):
    local_file.write_text('non-mocked /dev/stdout test ignore me')
    b2_cli.run(['file', 'upload', bucket, str(local_file), 'stdout.txt'])
    return {
        'bucket': bucket,
        'fileName': 'stdout.txt',
        'content': local_file.read_text(),
    }


def test_download_file_by_name__to_stdout_by_alias(
    b2_cli, bucket, uploaded_stdout_txt, tmp_path, capfd
):
    """Test download-file-by-name stdout alias support"""
    b2_cli.run(
        ['download-file-by-name', '--no-progress', bucket, uploaded_stdout_txt['fileName'], '-'],
        expected_stderr='WARNING: `download-file-by-name` command is deprecated. Use `file download` instead.\n',
    )
    assert capfd.readouterr().out == uploaded_stdout_txt['content']
    assert not pathlib.Path('-').exists()


def test_cat__b2_uri(b2_cli, bucket, uploaded_stdout_txt, tmp_path, capfd):
    b2_cli.run(
        ['file', 'cat', '--no-progress', f'b2://{bucket}/{uploaded_stdout_txt["fileName"]}'],
    )
    assert capfd.readouterr().out == uploaded_stdout_txt['content']


def test_cat__b2_uri__invalid(b2_cli, capfd):
    b2_cli.run(
        ['file', 'cat', 'nothing/meaningful'],
        expected_stderr=None,
        expected_status=2,
    )
    assert "argument B2_URI: Invalid B2 URI: 'nothing/meaningful'" in capfd.readouterr().err


def test_cat__b2_uri__not_a_file(b2_cli, bucket, capfd):
    b2_cli.run(
        ['file', 'cat', 'b2://bucket/dir/subdir/'],
        expected_stderr=None,
        expected_status=2,
    )
    assert (
        'argument B2_URI: B2 URI pointing to a file-like object is required'
        in capfd.readouterr().err
    )


def test_cat__b2id_uri(b2_cli, bucket, uploaded_stdout_txt, tmp_path, capfd):
    b2_cli.run(
        ['file', 'cat', '--no-progress', 'b2id://9999'],
    )
    assert capfd.readouterr().out == uploaded_stdout_txt['content']

    b2_cli.run(
        ['cat', '--no-progress', 'b2id://9999'],
        expected_stderr='WARNING: `cat` command is deprecated. Use `file cat` instead.\n',
    )
    assert capfd.readouterr().out == uploaded_stdout_txt['content']


def test__download_file__threads(b2_cli, local_file, uploaded_file, tmp_path):
    num_threads = 13
    output_path = tmp_path / 'output.txt'

    b2_cli.run(
        [
            'file',
            'download',
            '--no-progress',
            '--threads',
            str(num_threads),
            'b2://my-bucket/file1.txt',
            str(output_path),
        ]
    )

    assert output_path.read_text() == uploaded_file['content']
    assert b2_cli.console_tool.api.services.download_manager.get_thread_pool_size() == num_threads


@pytest.mark.parametrize(
    'remote_name',
    [
        '../escape.txt',
        'foo/../bar.txt',
    ],
)
def test_download_file_by_uri__directory_rejects_unsupported_server_name(
    b2_cli, api_bucket, tmp_path, remote_name
):
    uploaded_file = api_bucket.upload_bytes(b'hello world', remote_name)
    output_directory = tmp_path / 'downloads'
    output_directory.mkdir()

    b2_cli.run(
        [
            'file',
            'download',
            '--no-progress',
            f'b2id://{uploaded_file.id_}',
            str(output_directory),
        ],
        expected_status=1,
        expected_stderr=None,
    )

    local_path = (output_directory / remote_name).resolve()
    assert not local_path.exists()


def test_download_file_by_uri__explicit_file_target_allows_unsupported_server_name(
    b2_cli, api_bucket, tmp_path
):
    uploaded_file = api_bucket.upload_bytes(b'hello world', '../escape.txt')
    output_path = tmp_path / 'output.txt'

    b2_cli.run(
        [
            'file',
            'download',
            '--no-progress',
            f'b2id://{uploaded_file.id_}',
            str(output_path),
        ],
        expected_stderr=None,
    )

    assert output_path.read_text() == 'hello world'
