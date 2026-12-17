######################################################################
#
# File: test/unit/console_tool/test_license.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################

from __future__ import annotations

import importlib.metadata
import io
from types import SimpleNamespace

import pytest

import b2._internal.console_tool as console_tool
from b2._internal.console_tool import License


class _FakeTable:
    def __init__(self, *args, **kwargs):
        self.rows = []

    def add_row(self, row):
        self.rows.append(row)


@pytest.mark.parametrize(
    'module_name, expected_snippets',
    [
        ('rich-rst', ['Wasi Master', 'Permission is hereby granted', 'Docutils']),
        ('markdown-it-py', ['ExecutableBookProject', 'Vitaly Puzrin']),
    ],
)
def test_get_single_license_includes_all_dist_license_files(
    module_name: str, expected_snippets: list[str], monkeypatch
):
    monkeypatch.setattr(
        console_tool,
        'piplicenses',
        SimpleNamespace(LICENSE_UNKNOWN='UNKNOWN'),
    )
    command = License(SimpleNamespace(api=None, stdout=None, stderr=None))
    license_text = command._get_single_license({'Name': module_name, 'LicenseText': 'UNKNOWN'})

    for snippet in expected_snippets:
        assert snippet in license_text


def test_get_single_license_supports_direct_dist_info_license_files(tmp_path, monkeypatch):
    dist_info = tmp_path / 'markdown_it_py-2.2.0.dist-info'
    dist_info.mkdir()
    (dist_info / 'LICENSE').write_text('MIT ExecutableBookProject\n', encoding='utf-8')
    (dist_info / 'LICENSE.markdown-it').write_text('MIT Vitaly Puzrin\n', encoding='utf-8')
    (dist_info / 'METADATA').write_text('Name: markdown-it-py\nVersion: 2.2.0\n', encoding='utf-8')
    (dist_info / 'RECORD').write_text(
        '\n'.join(
            [
                f'{dist_info.name}/LICENSE,,',
                f'{dist_info.name}/LICENSE.markdown-it,,',
                f'{dist_info.name}/METADATA,,',
                f'{dist_info.name}/RECORD,,',
            ]
        )
        + '\n',
        encoding='utf-8',
    )
    dist = importlib.metadata.PathDistribution(dist_info)
    monkeypatch.setattr(importlib.metadata, 'distribution', lambda name: dist)
    monkeypatch.setattr(
        console_tool,
        'piplicenses',
        SimpleNamespace(LICENSE_UNKNOWN='UNKNOWN'),
    )

    command = License(SimpleNamespace(api=None, stdout=None, stderr=None))
    license_text = command._get_single_license({'Name': 'markdown-it-py', 'LicenseText': 'UNKNOWN'})

    assert license_text == 'MIT ExecutableBookProject\n\nMIT Vitaly Puzrin'


def test_put_license_text_for_packages_without_markdown_it_py(monkeypatch):
    monkeypatch.setattr(
        console_tool,
        'piplicenses',
        SimpleNamespace(LICENSE_UNKNOWN='UNKNOWN'),
    )
    monkeypatch.setattr(
        console_tool,
        'prettytable',
        SimpleNamespace(ALL=1, PrettyTable=_FakeTable),
    )
    command = License(SimpleNamespace(api=None, stdout=None, stderr=None, b2_binary_name='b2'))
    monkeypatch.setattr(
        command,
        '_get_licenses_dicts',
        lambda: [
            {
                'Name': name,
                'Version': '1.0.0',
                'License': 'MIT',
                'Author': 'Author',
                'URL': 'https://example.com',
                'LicenseText': 'MIT text',
            }
            for name in ('b2sdk', 'rich-rst')
        ],
    )

    stream = io.StringIO()
    command._put_license_text_for_packages(stream)

    assert 'Licenses of all modules used by b2' in stream.getvalue()
