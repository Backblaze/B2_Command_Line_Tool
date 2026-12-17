######################################################################
#
# File: test/unit/test_arg_parser.py
#
# Copyright 2020 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################

import argparse
import sys

import pytest

from b2._internal._cli.arg_parser_types import (
    parse_comma_separated_list,
    parse_millis_from_float_timestamp,
    parse_range,
)
from b2._internal.arg_parser import B2ArgumentParser
from b2._internal.console_tool import B2

from .test_base import TestBase


class TestCustomArgTypes(TestBase):
    def test_parse_comma_separated_list(self):
        self.assertEqual([''], parse_comma_separated_list(''))
        self.assertEqual(['1', '2', '3'], parse_comma_separated_list('1,2,3'))

    def test_parse_millis_from_float_timestamp(self):
        self.assertEqual(1367900664000, parse_millis_from_float_timestamp('1367900664'))
        self.assertEqual(1367900664152, parse_millis_from_float_timestamp('1367900664.152'))
        with self.assertRaises(ValueError):
            parse_millis_from_float_timestamp('!$@$%@!@$')

    def test_parse_millis_from_pre_2001_timestamp(self):
        self.assertEqual(946684800152, parse_millis_from_float_timestamp('946684800.152'))

    def test_parse_range(self):
        self.assertEqual((1, 2), parse_range('1,2'))
        with self.assertRaises(argparse.ArgumentTypeError):
            parse_range('1')
        with self.assertRaises(argparse.ArgumentTypeError):
            parse_range('1,2,3')
        with self.assertRaises(ValueError):
            parse_range('!@#,%^&')


class _ASCIIEncodedStream:
    def __init__(self, original_stream):
        self.original_stream = original_stream
        self.encoding = 'ascii'

    def write(self, data):
        if isinstance(data, str):
            data = data.encode(self.encoding, 'strict')
        self.original_stream.buffer.write(data)

    def flush(self):
        self.original_stream.flush()


def _build_command_names_classes_mapping() -> dict[str, type]:
    """
    Recursively build a dictionary of all command names and corresponding classes, including all level subcommands
    """

    command_classes = {}

    def _walk_command_classes(command_name: str, command_class: type) -> None:
        assert command_name not in command_classes
        command_classes[command_name] = command_class

        registry = getattr(command_class, 'subcommands_registry', None)
        if registry:
            for subcommand_name, subcommand_class in registry.items():
                _walk_command_classes(f'{command_name} {subcommand_name}', subcommand_class)

    _walk_command_classes('b2', B2)
    return command_classes


COMMAND_NAMES_CLASSES_MAPPING = _build_command_names_classes_mapping()


@pytest.mark.parametrize('command_name', COMMAND_NAMES_CLASSES_MAPPING)
def test_help_in_non_utf8_terminal(command_name: str, monkeypatch):
    command_class = COMMAND_NAMES_CLASSES_MAPPING[command_name]
    parser = B2ArgumentParser(description=command_class.__doc__)

    monkeypatch.setattr(sys, 'stdout', _ASCIIEncodedStream(sys.stdout))
    monkeypatch.setattr(sys, 'stderr', _ASCIIEncodedStream(sys.stderr))

    try:
        parser.print_help()
    except UnicodeEncodeError as e:
        pytest.fail(
            f'Failed to encode help message for command "{command_name}" on a non-UTF-8 terminal: {e}'
        )


class _DummyStream:
    def __init__(self, encoding: str, is_tty: bool = False, closed: bool = False):
        self.encoding = encoding
        self._is_tty = is_tty
        self._closed = closed

    def isatty(self) -> bool:
        if self._closed:
            raise ValueError('I/O operation on closed file')
        return self._is_tty


_LONG_EXAMPLE_TAIL = '--webhook-url https://example.com/webhook/tail'
_SAMPLE_RST_DESCRIPTION = f"""
    Summary with ``--flag`` option.

    * First bullet item

      - Nested bullet item

        * Deeply nested bullet item

        Indented blockquote text.

    Example::

        b2 bucket notification-rule create myBucket ruleName --event-type "b2:ObjectCreated:*" {_LONG_EXAMPLE_TAIL}

    .. note::

        Be careful with this option.

    .. warning::

        This warning renders cleanly too.
"""


@pytest.mark.parametrize('encoding', ['ascii', 'cp1252', 'latin-1'])
def test_encode_description_non_utf8_encodings(encoding: str, monkeypatch):
    monkeypatch.setenv('COLUMNS', '80')
    monkeypatch.setattr(sys, 'stdout', _DummyStream(encoding=encoding, is_tty=False))
    parser = B2ArgumentParser(description=_SAMPLE_RST_DESCRIPTION)
    rendered = parser.description

    rendered.encode(encoding, 'strict')
    assert '?' not in rendered
    assert '.. note::' not in rendered
    assert '.. warning::' not in rendered
    assert '``--flag``' not in rendered
    assert 'python (default)' not in rendered
    assert 'text (default)' not in rendered
    assert '--flag' in rendered
    assert 'First bullet item' in rendered
    assert 'Nested bullet item' in rendered
    assert 'Deeply nested bullet item' in rendered
    assert 'Indented blockquote text.' in rendered
    assert 'https://example.com/webhook/tail' in rendered
    assert 'Be careful with this option.' in rendered
    assert 'This warning renders cleanly too.' in rendered


def test_encode_description_for_docs_preserves_raw_rst():
    parser = B2ArgumentParser(description=_SAMPLE_RST_DESCRIPTION, for_docs=True)
    rendered = parser.description

    assert '.. note::' in rendered
    assert '``--flag``' in rendered


@pytest.mark.parametrize(
    'is_tty, env_overrides, legacy_windows, expect_ansi',
    [
        (False, {}, False, False),
        (True, {}, False, True),
        (True, {'TERM': 'dumb'}, False, False),
        (True, {}, True, False),
    ],
)
def test_encode_description_ansi_controls(
    is_tty: bool,
    env_overrides: dict[str, str],
    legacy_windows: bool,
    expect_ansi: bool,
    monkeypatch,
):
    import rich.console

    for var in ('NO_COLOR', 'FORCE_COLOR', 'TTY_COMPATIBLE'):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv('TERM', 'xterm-256color')
    for key, value in env_overrides.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(rich.console, 'detect_legacy_windows', lambda: legacy_windows)
    monkeypatch.setattr(sys, 'stdout', _DummyStream(encoding='utf-8', is_tty=is_tty))

    parser = B2ArgumentParser(description=_SAMPLE_RST_DESCRIPTION)
    rendered = parser.description

    assert ('\x1b[' in rendered) is expect_ansi


def test_encode_description_no_color_suppresses_color_codes(monkeypatch):
    import re

    import rich.console

    for var in ('FORCE_COLOR', 'TTY_COMPATIBLE'):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv('TERM', 'xterm-256color')
    monkeypatch.setenv('NO_COLOR', '1')
    monkeypatch.setattr(rich.console, 'detect_legacy_windows', lambda: False)
    monkeypatch.setattr(sys, 'stdout', _DummyStream(encoding='utf-8', is_tty=True))

    parser = B2ArgumentParser(description=_SAMPLE_RST_DESCRIPTION)
    rendered = parser.description

    # Per no-color.org and Rich semantics, NO_COLOR suppresses foreground/background color SGR
    # codes (30-39, 40-49, 90-97, 100-107) while still allowing non-color styles like bold.
    color_sgr = re.compile(r'\x1b\[[0-9;]*(?:3[0-9]|4[0-9]|9[0-7]|10[0-7])(?:;[0-9;]*)*m')
    assert color_sgr.search(rendered) is None


@pytest.mark.parametrize('description, expected', [(None, ''), ('', ''), ('   \n  ', '')])
def test_get_short_description_empty(description: str | None, expected: str):
    parser = B2ArgumentParser(description=description)
    assert parser._get_short_description() == expected


def test_get_short_description_renders_first_non_empty_line(monkeypatch):
    for var in ('NO_COLOR', 'FORCE_COLOR', 'TTY_COMPATIBLE'):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv('COLUMNS', '80')
    monkeypatch.setattr(sys, 'stdout', _DummyStream(encoding='utf-8', is_tty=False))
    parser = B2ArgumentParser(description=_SAMPLE_RST_DESCRIPTION)
    short = parser._get_short_description()

    assert short == 'Summary with --flag option.'


def test_encode_description_handles_closed_stdout_and_zero_columns(monkeypatch):
    for var in ('NO_COLOR', 'FORCE_COLOR', 'TTY_COMPATIBLE'):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv('COLUMNS', '0')
    monkeypatch.setattr(sys, 'stdout', _DummyStream(encoding='utf-8', closed=True))
    parser = B2ArgumentParser(description=_SAMPLE_RST_DESCRIPTION)
    rendered = parser.description

    assert 'Summary with --flag option.' in rendered
    assert 'https://example.com/webhook/tail' in rendered


@pytest.mark.parametrize(
    'timestamp, expected_millis',
    [
        ('0', 0),
        ('1', 1000),
        ('86400', 86400000),
        ('946684800', 946684800000),  # 2000-01-01, 9 digits
        # last second before the 10-digit epoch (2001-09-09)
        ('999999999', 999999999000),
        ('1000000000', 1000000000000),
        ('999999999.5', 999999999500),
        # float(s) * 1000 is inexact here and must not truncate to ...004 / ...000
        ('1.005', 1005),
        ('1080000000.001', 1080000000001),
        # values beyond the year-9999 seconds range are milliseconds / microseconds
        ('1367900664142', 1367900664142),
        ('1367900664142000', 1367900664142),
        # ROUND_HALF_UP at the half-millisecond: truncation would give 1000
        ('1.0005', 1001),
        # seconds / milliseconds / microseconds cut-offs (year 9999 = 253402322400 s)
        ('253402322400', 253402322400000),
        ('253402322401', 253402322401),
        ('253402322399999', 253402322399999),
        ('253402322400000', 253402322400),
    ],
)
def test_parse_millis_from_float_timestamp(timestamp, expected_millis):
    """Timestamps before 2001-09-09 must not be mis-scaled by slicing 13 characters."""
    assert (
        parse_millis_from_float_timestamp(timestamp) == expected_millis
    ), 'timestamp milliseconds were mis-scaled'


@pytest.mark.parametrize(
    'timestamp',
    [
        'nan',
        'inf',
        '-inf',
        # first value at or above the microseconds limit (253402322400 * 1_000_000)
        '253402322400000000',
        '253402322400000001',
    ],
)
def test_parse_millis_from_float_timestamp_rejects_invalid(timestamp):
    with pytest.raises(ValueError):
        parse_millis_from_float_timestamp(timestamp)
