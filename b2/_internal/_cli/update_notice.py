######################################################################
#
# File: b2/_internal/_cli/update_notice.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
from __future__ import annotations

import http.client
import json
import os
import sqlite3
import ssl
import threading
import time
from contextlib import closing, suppress
from pathlib import Path
from queue import Queue
from typing import TextIO

import certifi
import platformdirs
from packaging.version import Version

DISABLED_ENV_VARS = (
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
)
CHECK_INTERVAL = 24 * 60 * 60
TIMEOUT = 1.0
MAX_RESPONSE_BYTES = 4 * 1024 * 1024


def _claim_check() -> bool:
    cache_dir = Path(platformdirs.user_cache_dir(appname='b2', appauthor='backblaze'))
    cache_dir.mkdir(parents=True, exist_ok=True)
    now = time.time()
    # Claim the attempt before accessing the network, even if the request later fails.
    with closing(
        sqlite3.connect(cache_dir / 'update-check.sqlite3', timeout=0, isolation_level=None)
    ) as cache:
        cache.execute('CREATE TABLE IF NOT EXISTS update_check (id INTEGER PRIMARY KEY, at REAL)')
        cursor = cache.execute(
            'INSERT INTO update_check VALUES (1, ?) '
            'ON CONFLICT(id) DO UPDATE SET at = excluded.at WHERE update_check.at < ?',
            (now, now - CHECK_INTERVAL),
        )
        return cursor.rowcount == 1


def _latest_version() -> Version | None:
    # Use one fixed HTTPS endpoint without redirects, netrc or proxy credentials.
    with closing(
        http.client.HTTPSConnection(
            'pypi.org', timeout=TIMEOUT, context=ssl.create_default_context(cafile=certifi.where())
        )
    ) as connection:
        connection.request(
            'GET', '/pypi/b2/json', headers={'Accept': 'application/json', 'User-Agent': 'b2'}
        )
        response = connection.getresponse()
        if response.status != 200:
            return None
        payload = response.read(MAX_RESPONSE_BYTES + 1)
    if len(payload) <= MAX_RESPONSE_BYTES:
        return Version(json.loads(payload)['info']['version'])
    return None


def _check(current: str, deadline: float, result: Queue[Version | None]) -> None:
    latest = None
    with suppress(Exception):
        if time.monotonic() < deadline and _claim_check() and time.monotonic() < deadline:
            found = _latest_version()
            if found is not None and found > Version(current) and time.monotonic() <= deadline:
                latest = found
    result.put(latest)


class UpdateNotice:
    def __init__(self, current: str):
        self.current = current
        self.deadline = time.monotonic() + TIMEOUT
        self.result: Queue[Version | None] = Queue()

    @classmethod
    def start(
        cls, current: str, stdin: TextIO, stdout: TextIO, stderr: TextIO
    ) -> UpdateNotice | None:
        with suppress(Exception):
            if any(name in os.environ for name in DISABLED_ENV_VARS):
                return None
            if not all(stream.isatty() for stream in (stdin, stdout, stderr)):
                return None
            notice = cls(current)
            threading.Thread(
                target=_check, args=(current, notice.deadline, notice.result), daemon=True
            ).start()
            return notice
        return None

    def write_to(self, stderr: TextIO) -> None:
        with suppress(Exception):
            # Bound the whole check, including DNS and the response body read.
            # The worker cannot print anything after this command exits.
            try:
                latest = self.result.get(timeout=max(0.0, self.deadline - time.monotonic()))
            except KeyboardInterrupt:
                return
            if latest is not None:
                print(
                    f'A newer version of b2 is available ({self.current} -> {latest}). '
                    "Run 'pip install --upgrade b2' to update.",
                    file=stderr,
                )
