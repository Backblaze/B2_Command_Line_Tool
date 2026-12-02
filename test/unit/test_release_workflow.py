######################################################################
#
# File: test/unit/test_release_workflow.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################
"""Release gate and release-tag checks run without publishing artifacts."""

import datetime
import json
import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

ROOT = Path(__file__).resolve().parents[2]
POSIX_TOOLS = os.name == 'posix' and all(shutil.which(tool) for tool in ('bash', 'git'))


@pytest.mark.skipif(not POSIX_TOOLS, reason='release scripts require POSIX tools')
@pytest.mark.parametrize(
    ('alerts', 'fixes', 'expected_status'),
    [
        ({'dependabot': [{'security_advisory': {'severity': 'low'}}]}, '', 0),
        ({'dependabot': [{'security_advisory': {'severity': 'medium'}}]}, '', 1),
        ({'code-scanning': [{'rule': {'security_severity_level': 'high'}}]}, '', 1),
        ({'secret-scanning': [{'state': 'open'}]}, '', 1),
        ({'security-advisories': [{'state': 'published', 'severity': 'critical'}]}, '', 0),
        ({'security-advisories': [{'state': 'closed', 'severity': 'critical'}]}, '', 0),
        ({'security-advisories': [{'state': 'draft', 'severity': 'critical'}]}, '', 1),
        ({'security-advisories': [{'state': 'draft', 'severity': 'low'}]}, '', 0),
        ({'security-advisories': [{'state': 'draft', 'severity': 'medium'}]}, '', 1),
        (
            {
                'security-advisories': [
                    {'state': 'draft', 'severity': 'critical', 'ghsa_id': 'GHSA-xxxx-xxxx-xxxx'}
                ]
            },
            'GHSA-xxxx-xxxx-xxxx',
            0,
        ),
        (
            {
                'security-advisories': [
                    {'state': 'triage', 'severity': 'critical', 'ghsa_id': 'GHSA-xxxx-xxxx-xxxx'}
                ]
            },
            'GHSA-xxxx-xxxx-xxxx',
            1,
        ),
    ],
)
def test_release_security_gate_filters_open_alerts(tmp_path, alerts, fixes, expected_status):
    fixtures = tmp_path / 'alerts'
    fixtures.mkdir()
    for source in ('dependabot', 'code-scanning', 'secret-scanning', 'security-advisories'):
        (fixtures / f'{source}.json').write_text(json.dumps(alerts.get(source, [])))

    fake_bin = tmp_path / 'bin'
    fake_bin.mkdir()
    fake_gh = fake_bin / 'gh'
    fake_gh.write_text(
        f'#!{sys.executable}\n'
        'import json, os, pathlib, sys\n'
        'url = next(arg for arg in sys.argv if arg.startswith("repos/"))\n'
        'if url.count("/") == 2:\n'
        '    print(\'HTTP/2.0 200 OK\\nX-OAuth-Scopes: repo\\n\\n{"permissions": {"admin": true}}\')\n'
        '    sys.exit(0)\n'
        'source = url.split("/")[3].split("?")[0]\n'
        'if source == os.environ.get("FAKE_GH_UNREADABLE"): sys.exit(1)\n'
        'path = pathlib.Path(os.environ["RELEASE_GATE_FIXTURES"]) / (source + ".json")\n'
        'for alert in json.loads(path.read_text()): print(json.dumps(alert))\n'
    )
    fake_gh.chmod(0o755)
    env = dict(os.environ)
    env.update(
        GITHUB_REPOSITORY='Backblaze/B2_Command_Line_Tool',
        RELEASE_GATE_FIXTURES=str(fixtures),
        GITHUB_ACTIONS='true',
        RELEASE_SECURITY_TOKEN='test-placeholder',
        SECURITY_GATE_STRICT='false',
        RELEASE_FIXES_ADVISORIES=fixes,
        PATH=f'{fake_bin}{os.pathsep}{env["PATH"]}',
    )
    result = subprocess.run(
        ['bash', str(ROOT / 'scripts/release-security-gate.sh')],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected_status, result.stdout + result.stderr


@pytest.mark.skipif(not POSIX_TOOLS, reason='release scripts require POSIX tools')
@pytest.mark.parametrize(('strict', 'expected_status'), [('false', 0), ('true', 1)])
def test_release_security_gate_reports_unverified_sources(tmp_path, strict, expected_status):
    fake_bin = tmp_path / 'bin'
    fake_bin.mkdir()
    fake_gh = fake_bin / 'gh'
    fake_gh.write_text(
        f'#!{sys.executable}\n'
        'import os, sys\n'
        'url = next(arg for arg in sys.argv if arg.startswith("repos/"))\n'
        'if "/code-scanning/" in url: sys.exit(1)\n'
        'if url.count("/") == 2:\n'
        '    print(\'HTTP/2.0 200 OK\\nX-OAuth-Scopes: repo\\n\\n{"permissions": {"admin": true}}\')\n'
    )
    fake_gh.chmod(0o755)
    env = dict(os.environ)
    env.update(
        GITHUB_REPOSITORY='Backblaze/B2_Command_Line_Tool',
        SECURITY_GATE_STRICT=strict,
        GITHUB_ACTIONS='true',
        RELEASE_SECURITY_TOKEN='test-placeholder',
        PATH=f'{fake_bin}{os.pathsep}{env["PATH"]}',
    )
    result = subprocess.run(
        ['bash', str(ROOT / 'scripts/release-security-gate.sh')],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected_status, result.stdout + result.stderr
    assert 'UNVERIFIED: code-scanning' in result.stdout
    assert 'CLEAR: code-scanning' not in result.stdout
    assert 'CLEAR: security-advisories' in result.stdout
    assert '::warning title=Release security gate::UNVERIFIED' in result.stdout


@pytest.fixture
def release_repo(tmp_path):
    if not POSIX_TOOLS:
        pytest.skip('release scripts require POSIX tools')
    repo = tmp_path / 'repo'
    repo.mkdir()

    def git(*args):
        subprocess.run(['git', *args], cwd=repo, check=True, capture_output=True)

    git('init', '-b', 'master')
    git('config', 'user.name', 'Release Test')
    git('config', 'user.email', 'release@example.test')
    git('config', 'tag.gpgSign', 'false')
    (repo / 'README').write_text('release test\n')
    git('add', 'README')
    git('commit', '-m', 'baseline')
    git('tag', '-a', 'v1.0.0', '-m', 'v1.0.0')
    git('tag', 'v1.0.1')
    remote = tmp_path / 'remote.git'
    subprocess.run(['git', 'init', '--bare', str(remote)], check=True, capture_output=True)
    git('remote', 'add', 'origin', str(remote))
    git('push', '-u', 'origin', 'master')
    return repo, git


def run_tag_gate(repo, tag, triggering_sha=None, github_sha=None):
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in ('GITHUB_SHA', 'RELEASE_EXPECTED_SHA')
    }
    if triggering_sha is not None:
        env['RELEASE_EXPECTED_SHA'] = triggering_sha
    if github_sha is not None:
        env['GITHUB_SHA'] = github_sha
    return subprocess.run(
        ['bash', str(ROOT / 'scripts/verify-release-tag.sh'), tag],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_release_tag_gate_accepts_only_annotated_tags(release_repo):
    repo, git = release_repo
    git('update-ref', '-d', 'refs/remotes/origin/master')
    no_master = run_tag_gate(repo, 'v1.0.0')
    git('update-ref', 'refs/remotes/origin/master', 'HEAD')
    annotated = run_tag_gate(repo, 'v1.0.0')
    lightweight = run_tag_gate(repo, 'v1.0.1')
    assert no_master.returncode != 0
    assert 'master ref is unavailable' in no_master.stderr
    assert annotated.returncode == 0, annotated.stderr
    assert 'Verified release tag v1.0.0.' in annotated.stdout
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    triggered = run_tag_gate(repo, 'v1.0.0', triggering_sha=sha)
    assert triggered.returncode == 0, triggered.stderr
    assert lightweight.returncode != 0
    assert 'annotated tag' in lightweight.stderr


def test_release_tag_gate_requires_a_v_prefix(release_repo):
    repo, git = release_repo
    git('tag', '-a', '1.0.2', '-m', '1.0.2')
    result = run_tag_gate(repo, '1.0.2')
    assert result.returncode != 0
    assert 'must start with v' in result.stderr


@pytest.mark.parametrize('push', [False, True])
def test_release_tag_gate_rejects_a_renamed_tag(release_repo, push):
    repo, git = release_repo
    git('update-ref', 'refs/tags/v9.9.9', 'refs/tags/v1.0.0')
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    result = run_tag_gate(repo, 'v9.9.9', triggering_sha=sha if push else None)
    assert result.returncode != 0
    assert 'does not match its tag header' in result.stderr


@pytest.mark.parametrize('push', [False, True])
def test_release_tag_gate_rejects_a_commit_outside_master(release_repo, push):
    repo, git = release_repo
    git('checkout', '-b', 'outside-master')
    (repo / 'README').write_text('unmerged commit\n')
    git('commit', '-am', 'Unmerged change')
    git('tag', '-a', 'v1.0.2', '-m', 'v1.0.2')
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    result = run_tag_gate(repo, 'v1.0.2', triggering_sha=sha if push else None)
    assert result.returncode != 0
    assert 'must point to a commit on master' in result.stderr


def test_release_tag_gate_rejects_a_different_triggering_commit(release_repo):
    repo, _ = release_repo
    result = run_tag_gate(repo, 'v1.0.0', triggering_sha='0' * 40)
    assert result.returncode != 0
    assert 'does not point to the triggering commit' in result.stderr


@pytest.mark.skipif(not POSIX_TOOLS, reason='release scripts require POSIX tools')
@pytest.mark.parametrize('ci', [True, False])
@pytest.mark.parametrize('scope', ['repo', 'repository_advisories:read', 'read:org, repo'])
@pytest.mark.parametrize('alerts_token', ['', 'read-only-alert-placeholder'])
@pytest.mark.parametrize('line_ending', ['\n', '\r\n'], ids=['lf', 'crlf'])
def test_advisories_use_the_configured_token_at_the_gh_boundary(
    tmp_path, ci, scope, alerts_token, line_ending
):
    fake_bin = tmp_path / 'bin'
    fake_bin.mkdir()
    calls = tmp_path / 'calls'
    gh = fake_bin / 'gh'
    metadata = (
        f'HTTP/2.0 200 OK\nx-oauth-scopes: {scope}\n\n' '{"permissions": {"admin": true}}'
    ).replace('\n', line_ending)
    gh.write_text(
        f'#!{sys.executable}\n'
        'import json, os, pathlib, sys\n'
        'url = next(arg for arg in sys.argv if arg.startswith("repos/"))\n'
        'with pathlib.Path(os.environ["GATE_CALLS"]).open("a") as calls:\n'
        '    calls.write(json.dumps([url, os.environ.get("GH_TOKEN"), "--paginate" in sys.argv]) + "\\n")\n'
        'if url.count("/") == 2:\n'
        f'    print({metadata!r})\n'
    )
    gh.chmod(0o755)
    env = dict(
        os.environ,
        GH_TOKEN='local-test-placeholder',
        GATE_CALLS=str(calls),
        SECURITY_GATE_STRICT='true' if ci else 'false',
        RELEASE_ALERTS_TOKEN=alerts_token,
        PATH=f'{fake_bin}{os.pathsep}{os.environ["PATH"]}',
    )
    env.pop('GITHUB_ACTIONS', None)
    env.pop('RELEASE_SECURITY_TOKEN', None)
    if ci:
        env.update(GITHUB_ACTIONS='true', RELEASE_SECURITY_TOKEN='dedicated-test-placeholder')
    result = subprocess.run(
        ['bash', str(ROOT / 'scripts/release-security-gate.sh')],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    recorded = [json.loads(line) for line in calls.read_text().splitlines()]
    expected = 'dedicated-test-placeholder' if ci else 'local-test-placeholder'
    assert [token for url, token, _ in recorded if '/security-advisories?' in url] == [expected]
    assert [token for url, token, _ in recorded if url.count('/') == 2] == [expected]
    alert_calls = [
        (url, token, paginated)
        for url, token, paginated in recorded
        if any(
            f'/{source}/' in url for source in ('dependabot', 'code-scanning', 'secret-scanning')
        )
    ]
    assert len(alert_calls) == 3
    for url, token, paginated in alert_calls:
        assert token == (alerts_token or 'local-test-placeholder')
        assert parse_qs(urlsplit(url).query)['state'] == ['open']
        assert paginated
    assert 'CLEAR: security-advisories' in result.stdout
    assert 'UNVERIFIED' not in result.stdout
    assert '::warning' not in result.stdout


@pytest.mark.skipif(not POSIX_TOOLS, reason='release scripts require POSIX tools')
@pytest.mark.parametrize(('strict', 'status'), [('false', 0), ('true', 1)])
def test_ci_advisories_are_unverified_without_a_dedicated_token(tmp_path, strict, status):
    fake_bin = tmp_path / 'bin'
    fake_bin.mkdir()
    calls = tmp_path / 'calls'
    gh = fake_bin / 'gh'
    gh.write_text(
        f'#!{sys.executable}\n'
        'import os, pathlib, sys\n'
        'with pathlib.Path(os.environ["GATE_CALLS"]).open("a") as calls:\n'
        '    calls.write(" ".join(sys.argv[1:]) + "\\n")\n'
        'url = next(arg for arg in sys.argv if arg.startswith("repos/"))\n'
        'if url.count("/") == 2:\n'
        '    print(\'HTTP/2.0 200 OK\\nX-OAuth-Scopes: repo\\n\\n{"permissions": {"admin": true}}\')\n'
    )
    gh.chmod(0o755)
    env = dict(
        os.environ,
        GITHUB_ACTIONS='true',
        RELEASE_SECURITY_TOKEN='',
        SECURITY_GATE_STRICT=strict,
        GATE_CALLS=str(calls),
        PATH=f'{fake_bin}{os.pathsep}{os.environ["PATH"]}',
    )
    result = subprocess.run(
        ['bash', str(ROOT / 'scripts/release-security-gate.sh')],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == status, result.stdout + result.stderr
    assert 'UNVERIFIED: security-advisories' in result.stdout
    assert 'CLEAR: security-advisories' not in result.stdout
    assert 'security-advisories' not in calls.read_text()


@pytest.mark.skipif(not POSIX_TOOLS, reason='release scripts require POSIX tools')
def test_release_notes_select_only_requested_version():
    script = ROOT / 'scripts/release-notes.sh'
    current = subprocess.run(
        ['bash', str(script), '5.0.3'], cwd=ROOT, capture_output=True, text=True, check=False
    )
    missing = subprocess.run(
        ['bash', str(script), '99.0.0'], cwd=ROOT, capture_output=True, text=True, check=False
    )
    assert current.returncode == 0, current.stderr
    assert '### Fixed' in current.stdout
    assert '## [5.0.2]' not in current.stdout
    assert missing.returncode != 0


@pytest.mark.skipif(not POSIX_TOOLS, reason='release scripts require POSIX tools')
@pytest.mark.parametrize(('admin', 'scopes'), [(False, 'repo'), (True, ''), (True, 'public_repo')])
@pytest.mark.parametrize(('strict', 'status'), [('false', 0), ('true', 1)])
def test_advisory_visibility_must_be_verified(tmp_path, admin, scopes, strict, status):
    fake_bin = tmp_path / 'bin'
    fake_bin.mkdir()
    gh = fake_bin / 'gh'
    gh.write_text(
        f'#!{sys.executable}\n'
        'import json, sys\n'
        'url = next(arg for arg in sys.argv if arg.startswith("repos/"))\n'
        'if url.count("/") == 2:\n'
        '    print("HTTP/2.0 200 OK")\n'
        f'    print("X-OAuth-Scopes: {scopes}")\n'
        '    print()\n'
        f'    print(json.dumps({{"permissions": {{"admin": {admin!r}}}}}))\n'
        # A public endpoint can return 200 with no visible unpublished advisories.
    )
    gh.chmod(0o755)
    result = subprocess.run(
        ['bash', str(ROOT / 'scripts/release-security-gate.sh')],
        env=dict(
            os.environ,
            PATH=f'{fake_bin}{os.pathsep}{os.environ["PATH"]}',
            GITHUB_ACTIONS='true',
            RELEASE_SECURITY_TOKEN='test-placeholder',
            SECURITY_GATE_STRICT=strict,
        ),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == status, result.stdout + result.stderr
    assert 'UNVERIFIED: security-advisories' in result.stdout
    assert 'CLEAR: security-advisories' not in result.stdout


@pytest.mark.skipif(not POSIX_TOOLS, reason='release scripts require POSIX tools')
def test_release_security_gate_holds_on_malformed_alert_data(tmp_path):
    fake_bin = tmp_path / 'bin'
    fake_bin.mkdir()
    gh = fake_bin / 'gh'
    gh.write_text(f'#!{sys.executable}\nprint("<html>upstream error</html>")\n')
    gh.chmod(0o755)
    result = subprocess.run(
        ['bash', str(ROOT / 'scripts/release-security-gate.sh')],
        env=dict(
            os.environ,
            PATH=f'{fake_bin}{os.pathsep}{os.environ["PATH"]}',
            GITHUB_ACTIONS='true',
            RELEASE_SECURITY_TOKEN='test-placeholder',
            SECURITY_GATE_STRICT='false',
        ),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert 'HOLD: dependabot alerts could not be evaluated.' in result.stderr
    assert 'CLEAR: dependabot' not in result.stdout


def release_ref_fetch_script():
    source = (ROOT / '.github/workflows/cd.yml').read_text()
    step = source.split('      - name: Fetch the release branch ancestry', 1)[1]
    run = step.split('        run: ', 1)[1].split('      - name: Resolve', 1)[0]
    return textwrap.dedent(run.split('\n', 1)[1]) if run.startswith('|') else run.strip()


def test_release_workflow_restores_the_tag_object(release_repo):
    repo, git = release_repo
    git('push', 'origin', 'refs/tags/v1.0.0')
    # Reproduce checkout's commit-only local tag ref before the verifier runs.
    git('update-ref', 'refs/tags/v1.0.0', 'refs/tags/v1.0.0^{}')
    env = dict(os.environ, RELEASE_REF='refs/tags/v1.0.0')
    fetched = subprocess.run(
        ['bash', '-c', release_ref_fetch_script()],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert fetched.returncode == 0, fetched.stderr
    result = run_tag_gate(repo, 'v1.0.0')
    assert result.returncode == 0, result.stderr


LIVE_RUN_URL = 'https://github.com/Backblaze/B2_Command_Line_Tool/actions/runs/'
NOW = 1_795_000_000  # 2026-11-18T11:06:40Z
DAY = 86_400


def live_run(
    run_id,
    conclusion,
    started,
    *,
    event='schedule',
    commit='on-master',
    repository='Backblaze/B2_Command_Line_Tool',
):
    """A workflow run as the GitHub API lists it; ``commit`` names a commit in ``live_gate_repo``."""
    timestamp = datetime.datetime.fromtimestamp(started, datetime.timezone.utc)
    return {
        'id': run_id,
        'conclusion': conclusion,
        'event': event,
        'head_branch': 'master',
        'head_sha': commit,
        'head_repository': {'full_name': repository},
        'run_started_at': timestamp.strftime('%Y-%m-%dT%H:%M:%SZ'),
        'html_url': f'{LIVE_RUN_URL}{run_id}',
    }


def live_gate_repo(tmp_path):
    """A checkout whose origin/master holds one commit, plus one commit that is not on master."""
    repo = tmp_path / 'repo'
    repo.mkdir(parents=True)

    def git(*args):
        return subprocess.run(
            ['git', *args], cwd=repo, check=True, capture_output=True, text=True
        ).stdout.strip()

    git('init', '-b', 'master')
    git('config', 'user.name', 'Release Test')
    git('config', 'user.email', 'release@example.test')
    git('commit', '--allow-empty', '-m', 'on master')
    on_master = git('rev-parse', 'HEAD')
    git('update-ref', 'refs/remotes/origin/master', on_master)
    git('checkout', '-b', 'elsewhere')
    git('commit', '--allow-empty', '-m', 'not on master')
    commits = {'on-master': on_master, 'off-master': git('rev-parse', 'HEAD')}
    git('checkout', 'master')
    return repo, commits


def run_live_gate(tmp_path, runs, *, gh_status=0):
    repo, commits = live_gate_repo(tmp_path)
    runs = [dict(run, head_sha=commits[run['head_sha']]) for run in runs]
    fake_bin = tmp_path / 'bin'
    fake_bin.mkdir(parents=True)
    calls = tmp_path / 'calls'
    gh = fake_bin / 'gh'
    gh.write_text(
        f'#!{sys.executable}\n'
        'import json, os, pathlib, sys\n'
        'with pathlib.Path(os.environ["GATE_CALLS"]).open("a") as calls:\n'
        '    calls.write(json.dumps([sys.argv[1:], os.environ.get("GH_TOKEN")]) + "\\n")\n'
        f'if {gh_status}: sys.exit({gh_status})\n'
        'print(os.environ["LIVE_RUNS"])\n'
    )
    gh.chmod(0o755)
    result = subprocess.run(
        ['bash', str(ROOT / 'scripts/release-live-b2-gate.sh')],
        cwd=repo,
        env=dict(
            os.environ,
            PATH=f'{fake_bin}{os.pathsep}{os.environ["PATH"]}',
            GITHUB_REPOSITORY='Backblaze/B2_Command_Line_Tool',
            GH_TOKEN='release-token-placeholder',
            GATE_CALLS=str(calls),
            LIVE_RUNS=json.dumps({'workflow_runs': runs}),
            LIVE_B2_GATE_NOW=str(NOW),
        ),
        capture_output=True,
        text=True,
        timeout=30,
    )
    recorded = [json.loads(line) for line in calls.read_text().splitlines()]
    return result, recorded


LIVE_GATE_TOOLS = POSIX_TOOLS and shutil.which('jq') is not None


@pytest.mark.skipif(not LIVE_GATE_TOOLS, reason='live gate requires POSIX tools and jq')
def test_live_gate_clears_a_release_after_a_recent_green_run_on_master(tmp_path):
    result, calls = run_live_gate(tmp_path, [live_run(9, 'success', NOW - 2 * DAY)])
    assert result.returncode == 0, result.stdout + result.stderr
    assert f'CLEAR: live B2 run {LIVE_RUN_URL}9 passed' in result.stdout
    ((args, token),) = calls
    assert token == 'release-token-placeholder'
    url = next(arg for arg in args if arg.startswith('repos/'))
    path, query = url.split('?', 1)
    assert path == 'repos/Backblaze/B2_Command_Line_Tool/actions/workflows/live-b2.yml/runs'
    assert parse_qs(query)['branch'] == ['master']
    assert parse_qs(query)['status'] == ['completed']


@pytest.mark.skipif(not LIVE_GATE_TOOLS, reason='live gate requires POSIX tools and jq')
@pytest.mark.parametrize(
    ('runs', 'reason'),
    [
        ([], 'no finished Weekly Live B2 Integration run on master'),
        ([live_run(9, 'failure', NOW - DAY), live_run(8, 'success', NOW - 2 * DAY)], 'failure'),
        ([live_run(9, 'timed_out', NOW - DAY)], 'timed_out'),
        ([live_run(9, 'success', NOW - 9 * DAY)], 'older than 8 days'),
    ],
    ids=['no-run', 'latest-failed', 'latest-timed-out', 'stale'],
)
def test_live_gate_holds_a_release_without_a_recent_green_run(tmp_path, runs, reason):
    result, _ = run_live_gate(tmp_path, runs)
    assert result.returncode == 1, result.stdout + result.stderr
    assert 'HOLD:' in result.stderr
    assert reason in result.stderr
    assert 'CLEAR' not in result.stdout


@pytest.mark.skipif(not LIVE_GATE_TOOLS, reason='live gate requires POSIX tools and jq')
def test_live_gate_ignores_cancelled_runs(tmp_path):
    runs = [
        live_run(10, 'cancelled', NOW - 3600),
        live_run(9, 'skipped', NOW - 7200),
        live_run(8, 'success', NOW - DAY),
    ]
    result, _ = run_live_gate(tmp_path, runs)
    assert result.returncode == 0, result.stdout + result.stderr
    assert f'{LIVE_RUN_URL}8' in result.stdout


@pytest.mark.skipif(not LIVE_GATE_TOOLS, reason='live gate requires POSIX tools and jq')
def test_live_gate_holds_when_the_runs_cannot_be_read(tmp_path):
    result, _ = run_live_gate(tmp_path, [live_run(8, 'success', NOW - DAY)], gh_status=1)
    assert result.returncode != 0
    assert 'CLEAR' not in result.stdout


@pytest.mark.skipif(not LIVE_GATE_TOOLS, reason='live gate requires POSIX tools and jq')
@pytest.mark.parametrize(
    'forged',
    [
        # A tag or branch named "master" can carry a modified live-b2.yml that triggers on push.
        live_run(10, 'success', NOW - 3600, event='push'),
        live_run(10, 'success', NOW - 3600, event='pull_request'),
        live_run(10, 'success', NOW - 3600, repository='someone/B2_Command_Line_Tool'),
    ],
    ids=['push', 'pull-request', 'other-repository'],
)
def test_live_gate_counts_only_scheduled_or_dispatched_runs_of_this_repository(tmp_path, forged):
    alone, _ = run_live_gate(tmp_path / 'alone', [forged])
    assert alone.returncode == 1, alone.stdout + alone.stderr
    assert 'no finished Weekly Live B2 Integration run on master' in alone.stderr

    behind_a_failure, _ = run_live_gate(
        tmp_path / 'failure', [forged, live_run(9, 'failure', NOW - DAY)]
    )
    assert behind_a_failure.returncode == 1
    assert 'failure' in behind_a_failure.stderr
    assert 'CLEAR' not in behind_a_failure.stdout


@pytest.mark.skipif(not LIVE_GATE_TOOLS, reason='live gate requires POSIX tools and jq')
@pytest.mark.parametrize('event', ['schedule', 'workflow_dispatch'])
def test_live_gate_accepts_scheduled_and_dispatched_runs(tmp_path, event):
    result, _ = run_live_gate(tmp_path, [live_run(9, 'success', NOW - DAY, event=event)])
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(not LIVE_GATE_TOOLS, reason='live gate requires POSIX tools and jq')
def test_live_gate_holds_when_the_green_run_tested_a_commit_outside_master(tmp_path):
    # A ref named "master" that is not the master branch reports head_branch "master" too.
    result, _ = run_live_gate(
        tmp_path,
        [live_run(9, 'success', NOW - DAY, event='workflow_dispatch', commit='off-master')],
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert 'not on origin/master' in result.stderr
    assert 'CLEAR' not in result.stdout


def test_release_workflow_uses_trusted_policy_and_tagged_artifacts():
    import yaml

    workflow = yaml.load((ROOT / '.github/workflows/cd.yml').read_text(), Loader=yaml.BaseLoader)
    assert workflow['on']['workflow_dispatch']['inputs']['tag']['required'] == 'true'
    assert workflow['on']['push']['tags'] == ['v*']
    assert 'GITHUB_REF_NAME' not in (ROOT / '.github/workflows/cd.yml').read_text()
    for name, job in workflow['jobs'].items():
        for step in job['steps']:
            if step.get('uses', '').startswith('actions/checkout@'):
                expected = (
                    '${{ github.event.repository.default_branch }}'
                    if name == 'release-gate'
                    else '${{ env.RELEASE_REF }}'
                )
                assert step['with']['ref'] == expected
                assert step['with']['fetch-depth'] == '0'
    publish = workflow['jobs']['deploy-pypi']
    assert publish['environment']['name'] == 'pypi'
    assert publish['permissions']['id-token'] == 'write'
    assert publish['steps'][-1]['with'] == {'attestations': 'true', 'skip-existing': 'true'}


@pytest.mark.skipif(not POSIX_TOOLS, reason='release shell steps require POSIX tools')
@pytest.mark.parametrize('already_exists', [False, True])
def test_release_workflow_reuses_existing_release(tmp_path, already_exists):
    import yaml

    workflow = yaml.load((ROOT / '.github/workflows/cd.yml').read_text(), Loader=yaml.BaseLoader)
    step = next(
        s
        for s in workflow['jobs']['deploy']['steps']
        if s.get('name', '').startswith('Create GitHub')
    )
    fake = tmp_path / 'gh'
    fake.write_text(
        f'#!{sys.executable}\n'
        'import json, os, sys\n'
        'with open(os.environ["CALLS"], "a") as f: f.write(json.dumps(sys.argv[1:]) + "\\n")\n'
        'sys.exit(int(sys.argv[1:3] == ["release", "view"] and os.environ["EXISTS"] == "false"))\n'
    )
    fake.chmod(0o755)
    calls = tmp_path / 'calls'
    env = dict(
        os.environ,
        PATH=str(tmp_path) + os.pathsep + os.environ['PATH'],
        CALLS=str(calls),
        EXISTS=str(already_exists).lower(),
        RELEASE_TAG='v5.0.4',
        VERSION='5.0.4',
        PRERELEASE='false',
    )
    result = subprocess.run(
        ['bash', '-e', '-c', step['run']], env=env, capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 0, result.stderr
    recorded = [json.loads(line) for line in calls.read_text().splitlines()]
    assert any(c[:3] == ['release', 'upload', 'v5.0.4'] and '--clobber' in c for c in recorded)
    assert any(c[:2] == ['release', 'create'] for c in recorded) is not already_exists


@pytest.mark.parametrize('release_ref', ['refs/tags/v1.0.0'])
def test_release_workflow_resolves_tag_for_dispatch(release_repo, tmp_path, release_ref):
    import yaml

    repo, git = release_repo
    workflow = yaml.load((ROOT / '.github/workflows/cd.yml').read_text(), Loader=yaml.BaseLoader)
    expression = workflow['env']['RELEASE_REF']
    assert "startsWith(inputs.tag, 'refs/tags/')" in expression
    assert "format('refs/tags/{0}', inputs.tag)" in expression
    assert '|| github.ref' in expression
    steps = workflow['jobs']['release-gate']['steps']
    resolve = next(s for s in steps if s.get('id') == 'release')
    output = tmp_path / 'output'
    result = subprocess.run(
        ['bash', '-e', '-c', resolve['run']],
        cwd=repo,
        env=dict(os.environ, RELEASE_REF=release_ref, GITHUB_OUTPUT=str(output)),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    resolved = dict(line.split('=', 1) for line in output.read_text().splitlines())
    assert resolved == {'tag': 'v1.0.0'}
    assert run_tag_gate(repo, resolved['tag']).returncode == 0
    verify = next(s for s in steps if s.get('name') == 'Verify release tag')
    assert (
        verify['env']['RELEASE_EXPECTED_SHA']
        == "${{ github.event_name == 'push' && github.sha || '' }}"
    )
    assert {'Check security findings', 'Require a recent green live B2 run'} <= {
        s.get('name') for s in steps
    }
    for name, job in workflow['jobs'].items():
        if name != 'release-gate':
            needs = job['needs']
            assert 'release-gate' in needs


def test_dispatch_tag_gate_ignores_branch_event_sha(release_repo):
    repo, git = release_repo
    git('commit', '--allow-empty', '-m', 'advance master after tag')
    git('push', 'origin', 'master')
    master = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    tag = subprocess.check_output(
        ['git', 'rev-parse', 'v1.0.0^{commit}'], cwd=repo, text=True
    ).strip()
    assert master != tag
    result = run_tag_gate(repo, 'v1.0.0', github_sha=master)
    assert result.returncode == 0, result.stderr
    assert 'Verified release tag v1.0.0.' in result.stdout


@pytest.mark.parametrize('push', [False, True])
def test_release_tag_gate_rejects_lightweight_in_both_modes(release_repo, push):
    repo, _ = release_repo
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    result = run_tag_gate(repo, 'v1.0.1', triggering_sha=sha if push else None)
    assert result.returncode == 1
    assert 'must be an annotated tag' in result.stderr


def test_release_workflow_never_overrides_github_sha():
    import yaml

    workflow = yaml.load((ROOT / '.github/workflows/cd.yml').read_text(), Loader=yaml.BaseLoader)
    assert 'GITHUB_SHA:' not in (ROOT / '.github/workflows/cd.yml').read_text()
    verify = next(
        s
        for s in workflow['jobs']['release-gate']['steps']
        if s.get('name') == 'Verify release tag'
    )
    assert (
        verify['env']['RELEASE_EXPECTED_SHA']
        == "${{ github.event_name == 'push' && github.sha || '' }}"
    )


def test_release_gate_runs_master_verifier_for_an_older_tag(release_repo):
    import yaml

    repo, git = release_repo
    verifier = repo / 'scripts/verify-release-tag.sh'
    verifier.parent.mkdir()
    current = (ROOT / 'scripts/verify-release-tag.sh').read_text()
    old = current.replace('RELEASE_EXPECTED_SHA', 'GITHUB_SHA')
    assert old != current
    verifier.write_text(old)
    verifier.chmod(0o755)
    git('add', 'scripts/verify-release-tag.sh')
    git('commit', '-m', 'old verifier')
    git('tag', '-a', 'v2.0.0', '-m', 'v2.0.0')
    verifier.write_text(current)
    git('commit', '-am', 'current verifier')
    git('push', 'origin', 'master', 'refs/tags/v2.0.0')
    master_sha = subprocess.check_output(
        ['git', 'rev-parse', 'master'], cwd=repo, text=True
    ).strip()
    tag_sha = subprocess.check_output(
        ['git', 'rev-parse', 'v2.0.0^{commit}'], cwd=repo, text=True
    ).strip()
    assert master_sha != tag_sha
    assert (
        subprocess.check_output(
            ['git', 'show', 'v2.0.0:scripts/verify-release-tag.sh'], cwd=repo, text=True
        )
        == old
    )

    workflow = yaml.load((ROOT / '.github/workflows/cd.yml').read_text(), Loader=yaml.BaseLoader)
    steps = workflow['jobs']['release-gate']['steps']
    checkout = next(s for s in steps if s.get('uses', '').startswith('actions/checkout@'))
    refs = {
        '${{ github.event.repository.default_branch }}': 'master',
        '${{ env.RELEASE_REF }}': 'refs/tags/v2.0.0',
    }
    git('checkout', '--detach', refs[checkout['with']['ref']])
    env = {key: value for key, value in os.environ.items() if key != 'RELEASE_EXPECTED_SHA'}
    env.update(GITHUB_SHA=master_sha, RELEASE_TAG='v2.0.0', RELEASE_REF='refs/tags/v2.0.0')
    fetched = subprocess.run(
        ['bash', '-e', '-c', release_ref_fetch_script()],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert fetched.returncode == 0, fetched.stderr
    verify = next(s for s in steps if s.get('name') == 'Verify release tag')
    result = subprocess.run(
        ['bash', '-e', '-c', verify['run']],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert 'Verified release tag v2.0.0.' in result.stdout


def release_workflow():
    import yaml

    return yaml.load((ROOT / '.github/workflows/cd.yml').read_text(), Loader=yaml.BaseLoader)


@pytest.mark.skipif(not POSIX_TOOLS, reason='workflow uses Bash')
def test_dispatch_version_and_notes_come_from_tag(tmp_path):
    workflow = release_workflow()
    deploy = workflow['jobs']['deploy']
    version_step = next(s for s in deploy['steps'] if s.get('id') == 'release_version')
    output = tmp_path / 'outputs'
    env = dict(
        os.environ, GITHUB_REF='refs/heads/master', RELEASE_TAG='v5.0.4', GITHUB_OUTPUT=str(output)
    )
    result = subprocess.run(
        ['bash', '-e', '-c', version_step['run']],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    version = dict(line.split('=', 1) for line in output.read_text().splitlines())['version']
    assert version == '5.0.4'
    expected = '${{ steps.release_version.outputs.version }}'
    assert deploy['outputs']['version'] == expected
    notes = next(s for s in deploy['steps'] if s.get('name') == 'Read release notes')
    assert notes['env']['VERSION'] == expected
    release = next(s for s in deploy['steps'] if s.get('name', '').startswith('Create GitHub'))
    assert release['env']['VERSION'] == expected
    docker = workflow['jobs']['deploy-docker']
    tags = next(s for s in docker['steps'] if s.get('id') == 'docker_tags_prep')
    assert tags['env']['VERSION'] == '${{ needs.deploy.outputs.version }}'
    assert 'steps.build.outputs.version' not in (ROOT / '.github/workflows/cd.yml').read_text()
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    shutil.copy2(ROOT / 'scripts/release-notes.sh', scripts / 'release-notes.sh')
    (tmp_path / 'CHANGELOG.md').write_text(
        '## [5.0.4] - 2026-12-02\nExpected tag notes.\n## [5.0.3]\nOther notes.\n'
    )
    result = subprocess.run(
        ['bash', '-e', '-c', notes['run']],
        cwd=tmp_path,
        env=dict(env, VERSION=version),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert (tmp_path / 'release-notes.md').read_text() == 'Expected tag notes.\n'


@pytest.mark.skipif(not POSIX_TOOLS, reason='workflow uses Bash')
@pytest.mark.parametrize(
    ('names', 'status'),
    [
        (['b2-5.0.4-py3-none-any.whl', 'b2-5.0.4.tar.gz', '.gitignore'], 0),
        (['b2-5.0.5-py3-none-any.whl', 'b2-5.0.4.tar.gz'], 1),
        (['b2-5.0.4-py3-none-any.whl', 'b2-5.0.5.tar.gz'], 1),
        (['b2-5.0.40-py3-none-any.whl'], 1),
        (['b2-5.0.4.tar.gz', '.gitignore'], 0),
        (['b2-5.0.4-py3-none-any.whl'], 1),
        (['b2-5.0.4.tar.gz', 'b2-5.0.4-py3-none-any.whl', 'unexpected.txt'], 0),
        ([], 1),
    ],
)
def test_distribution_guard_requires_tag_version(tmp_path, names, status):
    step = next(
        s
        for s in release_workflow()['jobs']['deploy']['steps']
        if s.get('name') == 'Verify distribution versions'
    )
    deploy = release_workflow()['jobs']['deploy']
    assert step['env']['VERSION'] == '${{ steps.release_version.outputs.version }}'
    assert deploy['steps'].index(step) > next(
        i for i, s in enumerate(deploy['steps']) if s.get('id') == 'build'
    )
    assert deploy['steps'].index(step) < next(
        i
        for i, s in enumerate(deploy['steps'])
        if s.get('uses', '').startswith('actions/upload-artifact@')
    )
    dist = tmp_path / 'dist'
    dist.mkdir()
    for name in names:
        (dist / name).touch()
    result = subprocess.run(
        ['bash', '-e', '-c', step['run']],
        cwd=tmp_path,
        env=dict(os.environ, VERSION='5.0.4'),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == status, result.stderr
    if status:
        assert '::error::' in result.stdout + result.stderr


@pytest.mark.parametrize(
    ('event', 'scope', 'expected'),
    [
        ('push', '', True),
        ('workflow_dispatch', 'pypi-only', False),
        ('workflow_dispatch', 'all', True),
    ],
)
def test_dispatch_defaults_to_pypi_only(event, scope, expected):
    workflow = release_workflow()
    publish = workflow['on']['workflow_dispatch']['inputs']['publish']
    assert publish == {
        'description': 'Publication targets',
        'required': 'true',
        'type': 'choice',
        'default': 'pypi-only',
        'options': ['pypi-only', 'all'],
    }
    for name in ('deploy-linux-bundle', 'deploy-windows-bundle', 'deploy-docker'):
        expression = workflow['jobs'][name]['if']
        condition = "github.event_name != 'workflow_dispatch' || inputs.publish == 'all'"
        assert condition in expression
        if name == 'deploy-docker':
            assert "needs.deploy.outputs.publish_docker == 'true'" in expression
        translated = (
            expression.removeprefix('${{')
            .removesuffix('}}')
            .replace('github.event_name', repr(event))
            .replace('inputs.publish', repr(scope))
            .replace('needs.deploy.outputs.publish_docker', repr('true'))
            .replace('||', ' or ')
            .replace('&&', ' and ')
        )
        assert eval(translated, {'__builtins__': {}}) is expected
    assert 'if' not in workflow['jobs']['release-gate']
    assert 'if' not in workflow['jobs']['deploy']
    assert (
        workflow['jobs']['deploy-pypi']['if'] == "${{ needs.deploy.outputs.prerelease == 'false' }}"
    )
