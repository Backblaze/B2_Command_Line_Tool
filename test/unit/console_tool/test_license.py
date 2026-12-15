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

from types import SimpleNamespace

import pytest

import b2._internal.console_tool as console_tool
from b2._internal.console_tool import License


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
