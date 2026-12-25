# Releasing the B2 command-line tool

Releases use a reviewed commit on `master` and an annotated `vX.Y.Z` tag. The tag starts
[`.github/workflows/cd.yml`](.github/workflows/cd.yml), which builds the Python distribution,
publishes it to PyPI, uploads the Linux and DigiCert-signed Windows bundles to GitHub Releases,
and publishes the Docker Hub image for stable versions. The package version comes from the tag
through hatch-vcs; do not edit a version number in `pyproject.toml`.

## One-time publication setup

1. Configure the `b2` project on PyPI to trust GitHub Actions from owner `Backblaze`, repository
   `B2_Command_Line_Tool`, workflow `cd.yml`, and environment `pypi`. Create or protect the
   `pypi` GitHub environment before tagging: require release-maintainer reviewers and allow
   deployments only from `v*` tags. Configure a repository tag ruleset that restricts creation
   of `v*` tags to release maintainers. The PyPI job has `id-token: write` and no PyPI API
   token; the pinned PyPA publishing action uploads attestations with each distribution. Confirm
   this Trusted Publisher configuration before removing the old `B2_PYPI_PASSWORD` repository secret.
2. Release-tag signing is not required; whether to add a provenance control is tracked in
   [Backblaze/blazer#605](https://github.com/Backblaze/blazer/issues/605).
   The in-workflow checks prevent mistaken releases; they cannot defend against a tag whose
   commit modifies the workflow or verifier. Environment approval and tag rules are the
   controls outside that tagged commit and must be configured before publishing.
3. The release gate reads GitHub's Dependabot, code-scanning, secret-scanning, and repository
   advisory APIs. `GITHUB_TOKEN` supplies Dependabot and code-scanning read access. To read
   secret-scanning alerts as well, configure `RELEASE_ALERTS_TOKEN`: a fine-grained token with
   **Dependabot alerts: read**, **Code scanning alerts: read**, and **Secret scanning alerts: read**
   for this repository. It overrides `GITHUB_TOKEN` only for these three alert sources.
   No write permissions are needed.

   Configure `RELEASE_SECURITY_TOKEN` separately for the advisory probe and listing only.
   Automated advisory clearance currently recognizes a repository administrator's classic token
   with the narrow `repository_advisories:read` scope; no `repo` or `security_events` write-capable
   scope is required. The probe verifies that scope and the administrator identity, since public
   advisory responses alone do not prove unpublished-advisory access. Other identities and token
   types, including fine-grained tokens without introspectable scopes, remain **UNVERIFIED** for
   advisories even after HTTP 200; inspect them manually. A missing dedicated advisory token in
   CI is likewise **UNVERIFIED**. The same visibility check applies to the local health check.
   See [GitHub advisory permissions](https://docs.github.com/en/rest/security-advisories/repository-advisories#list-repository-security-advisories).
4. `SECURITY_GATE_STRICT` defaults to `false`. An unreadable source is printed as **UNVERIFIED**
   with a workflow warning and needs a manual Security-tab review; it is never treated as a clean
   scan. The code-scanning and secret-scanning alert APIs currently return 404 for this repository.
   Enable those features, configure both read-only credentials above, and verify the gate
   can read every source before setting the repository variable
   `SECURITY_GATE_STRICT=true`; strict mode holds a release on any unreadable source.

## Versioning

Semantic versioning. A `Removed` or breaking `Changed` entry needs a major bump and, usually, a new
ApiVer (`b2vN`) so scripts on the old interface keep working. `Added`, `Changed` or `Deprecated` means
minor; only `Fixed`, `Doc` and `Infrastructure` means patch. New or risky behavior can ship first as a
pre-release tag (`vX.Y.ZrcN`, `aN`, `bN` or `devN`), which skips PyPI and Docker Hub.

## Prepare the release

1. Choose `X.Y.Z` and create its GitHub milestone. Make sure intended issues and PRs are resolved.
   Confirm `master` CI is green. Do not release with failing CI.
   Pull request CI tests against the B2 Simulator, not real B2. The release gate therefore holds
   unless the latest finished `Weekly Live B2 Integration` run on `master` passed within the last
   8 days. Only scheduled or manually dispatched runs whose commit is on `master` count;
   cancelled runs are ignored. The gate checks age, not that the run tested the tagged commit;
   after a merge that may affect B2 behavior, dispatch the workflow on `master` before tagging.
   If the latest run is older, or it failed, run that workflow on `master`
   (Actions tab, **Run workflow**) and wait for it to pass before tagging.
2. Run the local health check from a clean checkout, with the required `uv` version, `nox`, Go,
   GitHub CLI (`gh`), and `jq` installed. Authenticate `gh` as a maintainer with access to the
   repository's security sources, or provide a token with equivalent read access:

   ```bash
   gh auth login
   gh auth status
   nox -vs changie_check release_check lint unit build
   GITHUB_REPOSITORY=Backblaze/B2_Command_Line_Tool scripts/release-security-gate.sh
   ```

   The gate holds on readable open medium, high, or critical findings; it also holds on any open
   secret-scanning alert. A code owner must inspect each **UNVERIFIED** source on the Security tab
   before approving the release; a successful gate exit with **UNVERIFIED** sources is not a
   complete clearance. For a draft advisory fixed by this release, set
   `RELEASE_FIXES_ADVISORIES` to its GHSA ID for the gate, have a code owner confirm the fix, and
   publish that advisory after the release. Never put an unpublished advisory description in a
   public PR.

   A security or bug-fix patch never ships bundled with a breaking change. If both are ready, cut
   the patch release first and alone; the breaking change follows in its own release.
3. Update the main usage string in `README.md` from `b2 --help` and commit that update before
   running `make_release_commit`, which requires a clean checkout. Use this consistent extraction command:

   ```bash
   COLUMNS=4000 b2 --help | awk '/^usages:/ {p=1; next} p {sub(/^ */, "", $0); print}'
   ```

4. Prepare the Changie notes. Each change should have a fragment in `.changes/unreleased`. Preview
   the batch without modifying the checkout:

   ```bash
   go run github.com/miniscruff/changie@v1.24.0 batch vX.Y.Z --dry-run
   ```

5. On a release branch from `master`, run `nox -s make_release_commit -- X.Y.Z`. It checks that
   the CLI depends on a **released b2sdk** version, batches the fragments into
   `.changes/vX.Y.Z.md`, and rebuilds `CHANGELOG.md`. Review the notes and commit them. Open a
   release PR; a maintainer merges it after CI passes. The release command does not publish or tag.

## Tag and publish

1. Fetch the merged `master` commit, then create and locally verify an annotated tag on the
   release commit:

   ```bash
   git fetch --no-tags origin master:refs/remotes/origin/master
   git tag -a vX.Y.Z -m vX.Y.Z <merged-release-commit>
   scripts/verify-release-tag.sh vX.Y.Z
   ```

   The verifier checks that the tag is annotated, its name matches, and the tagged commit
   is on `origin/master`. Do not move a published tag; release a new patch version instead.
2. Push the tag only after the release PR and `master` CI are green. The tag-triggered workflow
   runs tag, security and live-B2 checks **before** any publishing job. A failed gate
   holds the release. Pre-release tags skip PyPI and Docker Hub publishing as in the existing workflow.
3. Check the GitHub release assets, the PyPI project page and its attestations, the Linux and
   Windows bundle jobs, and the Docker Hub tags/description. The Windows bundle still uses
   DigiCert signing; Linux signing behavior is unchanged. Publish any advisory fixed by this
   release after the tag is available.

## Local release-path dry run

Use a throwaway worktree to run `nox -s make_release_commit -- X.Y.Z`; inspect the generated
`.changes/vX.Y.Z.md` and `CHANGELOG.md`, then remove the worktree. This exercises release-note
assembly and the released-b2sdk check without creating a tag, uploading artifacts, or publishing
to PyPI or Docker Hub. The release-tag, alert-gate, live-B2 gate and release-note extraction scripts have local
tests in `test/unit/test_release_workflow.py`; GitHub environment permissions and the PyPI
Trusted Publisher must still be validated in a real maintainer-controlled release.

Release work may use stacked pull requests. Pull-request CI runs for every base branch so both
the Changie migration and its dependent release-workflow change are checked before merging.

## If something goes wrong

- A failed `cd.yml` job can be re-run from the Actions tab without a new tag.
- To roll back a bad release in one step, yank it on PyPI (`pip` then skips it unless pinned) and mark the
  GitHub release as a pre-release; then fix forward with a patch release.
- After a post-release fix, ask which layer should have caught it (a test, `REVIEW.md`, the AI review) and
  add the case to [doc/reviewer-evals.md](doc/reviewer-evals.md).
