######################################################################
#
# File: test/unit/test_license_installed_text.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
from types import SimpleNamespace

import requests

from b2._internal import console_tool
from b2._internal.console_tool import License


def test_argcomplete_license_uses_installed_text_when_remote_is_unavailable(monkeypatch):
    monkeypatch.setattr(console_tool, 'piplicenses', SimpleNamespace(LICENSE_UNKNOWN='UNKNOWN'))
    command = License(SimpleNamespace(api=None, stdout=None, stderr=None))

    def unavailable(_url):
        raise requests.HTTPError('remote license service unavailable')

    monkeypatch.setattr(command, '_fetch_license_from_url', unavailable)
    license_text = 'Installed argcomplete license text'

    assert (
        command._get_single_license({'Name': 'argcomplete', 'LicenseText': license_text})
        == license_text
    )
