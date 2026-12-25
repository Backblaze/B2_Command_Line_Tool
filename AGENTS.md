# B2 Command Line Tool

The `b2` CLI for Backblaze B2 (PyPI `b2`), built on [`b2sdk`](https://github.com/Backblaze/b2-sdk-python).
This file is the map for coding agents and new contributors; `CLAUDE.md` points here. Keep it under about
150 lines and link out for detail.

## Commands

Install [nox](https://nox.thea.codes) and [uv](https://docs.astral.sh/uv/) (`uv` 0.13.4 or newer).

- Full local gate (CI's lint, build and test jobs on Python 3.12): `nox -s ci`. Run it before every push and
  paste the tail in the PR. `NOX_CI_PYTHON`, `NOX_CI_BASE` and `NOX_CI_SKIP_CHANGELOG` adjust it (see
  `noxfile.py`). It does not run the doc, docker or bundle jobs.
- Format: `nox -s format` (ruff). Lint: `nox -s lint` (ruff check, license check,
  `test/static`, `uv lock --check`).
- Unit tests: `nox -s unit-3.12`. They run once per ApiVer (`--cli b2v3`, `b2v4`, `b2v5`) and need no
  credentials. Test levels and what each proves: [doc/testing.md](doc/testing.md).
- Integration tests: `nox -s integration-3.12 -- -m "not require_secrets"` runs offline. With
  `B2_TEST_APPLICATION_KEY` and `B2_TEST_APPLICATION_KEY_ID` set, `-- -m require_secrets --cleanup` runs
  against live B2. Use a throwaway account. Leftover buckets: `nox -s cleanup_buckets`.
- Changelog: add an entry with `go run github.com/miniscruff/changie@v1.24.0 new` (needs Go). `nox -s changie_check`
  validates entries and `nox -s changelog_check` that this branch adds one. See [CONTRIBUTING.md](CONTRIBUTING.md#changelog).
- Build: `nox -s build`. Docs: `nox --non-interactive -s doc` (warnings are errors). Bundle: `nox -s bundle`.
- Doc examples: `nox -s doc_examples` checks that every `b2` command line in the README, the Sphinx pages and
  the CLI skill is accepted by the argument parser. `nox -s docs_lint` checks changed Markdown for broken
  relative links; it is warn-only and not yet in CI.
- Spelling: `nox -s ci` runs codespell 2.4.1 on the files your branch changes.
- Dependencies: change `pyproject.toml` with `uv add` / `uv lock`; `uv.lock` must stay in sync.
- Review health: `nox -s review_metrics -- --days 30` (human approvals, comments and wait per merged PR,
  reverts as the guardrail); reviewer evals in [doc/reviewer-evals.md](doc/reviewer-evals.md).

External tools:

- **[b2-mcp](https://github.com/backblaze-labs/b2-mcp)** — a Model Context Protocol server for B2.

## Architecture

| Path | Role |
| --- | --- |
| `b2/_internal/console_tool.py` | Every command class (`Command`, `B2`, subcommands), argument definitions, output. Most changes land here. |
| `b2/_internal/b2v3/`, `b2v4/`, `b2v5/` | ApiVer entry points. Each `registry.py` registers the commands for that version and may override old behavior. `b2` is `b2v5`. |
| `b2/_internal/_cli/` | Shared argument types, completers, `obj_dumps` (JSON output), autocomplete install and cache. |
| `b2/_internal/_utils/` | `b2://` and `b2id://` URI parsing. |
| `test/unit/` | Offline tests through `ConsoleTool` with b2sdk's `RawSimulator`; `console_tool/` holds per-command files. |
| `test/integration/` | Runs the CLI as a subprocess (`--sut` can point at a bundled binary) against live B2. |
| `test/static/` | License headers and other static checks. |
| `.sdkharness/` | Contract checks run by the central SDK harness against the B2 simulator on loopback. |
| `.changes/` | Changie entries (`unreleased/*.yaml`) and released sections (`v*.md`); `CHANGELOG.md` is built from them. |
| `scripts/` | Repo tooling run by nox (`review_metrics.py`). |
| `.github/workflows/ai-review.yml` | Advisory AI code review and security review on PRs, off until `ANTHROPIC_API_KEY` is set and the Claude GitHub App is installed. |
| `doc/` | Sphinx docs (`doc/source`) and Markdown pages: [testing](doc/testing.md), [writing style](doc/writing-style.md). Output formats and exit codes: [doc/source/scripting.rst](doc/source/scripting.rst). |
| `.claude/skills/b2-cli/` | Agent skill for operating the `b2` CLI safely. |
| `intent/` | Per-change `intent.md`, `spec.md`, `plan.md` (see Workflow). |

The SDK does the B2 work; the CLI parses arguments, calls `b2sdk.v3`, and prints. A behavior that belongs
in the SDK (retries, wire shapes, large-file logic) is fixed in `b2-sdk-python`, then picked up here by
bumping the `b2sdk` pin.

## Conventions

- Python 3.10+ (`requires-python`); CI tests 3.10 to 3.14 on Linux, macOS and Windows, and PyPy 3.10 on Linux.
- ApiVer is a compatibility promise. `b2vN` keeps its commands, flags, output and exit codes; a change
  to them goes into a new ApiVer or behind a deprecation, never into an existing `b2vN` in place. Check
  the `registry.py` of every version a command is registered in.
- Command help comes from the class docstring and is part of the product (`--help`, README usage, Sphinx).
  Developer-only flags and environment variables (`--environment`, `--dev`, `B2_ENVIRONMENT`) stay out of the main help.
- Write new and edited docs as described in [doc/writing-style.md](doc/writing-style.md).
- Messages that tell the user to run something use the binary name the user invoked
  (`self.console_tool.b2_binary_name` in a `Command`), never a hard-coded `b2`.
- Every source file starts with the Backblaze license header (`test/static` checks it).
- Comments are short and explain non-obvious decisions. Ruff config is in `pyproject.toml`.

## Things agents get wrong here

Each line was raised by reviewers on at least two merged PRs.

1. **Missing changelog entry.** Every PR adds a `.changes/unreleased/*.yaml` entry (`changie new`). Only a
   `uv.lock`-only change or the `-changelog` label skips it. Docs-only PRs use the `Doc` kind.
2. **Entry text and kind.** One complete sentence ending in a full stop ("fixed #157" is rejected).
   CI, tests, build and tooling go in `Infrastructure`; docs in `Doc`. User-facing sections are for users.
3. **Unannounced behavior changes.** A new exit code, changed output or new stderr text breaks scripts.
   Say so in the entry (`Changed`), and keep old ApiVers unchanged.
4. **Tests that do not pin the fix.** Revert the change and the new test must fail. Cover each input
   branch (file and stdin `-`, `b2://` and `b2id://`, every ApiVer the command is registered in), in a
   test placed with its topic, not appended to an unrelated block.
5. **stdout and stderr are a contract.** `--quiet` prints no progress; results use `enforce_output`.
   JSON output stays parseable. Warnings and deprecations go to stderr, and users monitor stderr, so do
   not add noise there. See [doc/source/scripting.rst](doc/source/scripting.rst).
6. **Developer knobs in user help.** Keep internal flags and env vars out of `--help` and README; document
   them in `doc/` instead.
7. **Integration tests that share state.** They run in parallel against one live account: no fixed bucket
   names, no assumptions about bucket list order, clean up what you create. Before blaming a PR for a red
   integration job, check whether `master` is red too.
8. **b2sdk pins.** Depend on a released `b2sdk` within the declared range, never a git URL (the release
   session refuses one). Fix SDK behavior in the SDK.
9. **CI hygiene.** Pin third-party actions to a commit SHA, drop runner images GitHub retires, keep
   `cd.yml` and `ci.yml` runner versions aligned.
10. **Proof that did not run.** A skipped check is NOT RUN, never PASS. Tests can pass under nox and fail
    under bare pytest (forked tests); run them through nox.
11. **PR text that disagrees with code.** Re-read the description after the last commit.
12. **Undocumented options.** Every new flag goes in the command docstring with what it does, its
    choices and default, plus costs or limits users would otherwise learn from support (transactions,
    size limits, inclusive ranges).
13. **Happy-path-only tests.** Test the failure paths and assert the error message; parametrize instead of
    copying a test to vary one input.
14. **Unsafe destructive defaults.** Commands that delete (`rm`, `sync --delete`) must not be easy to
    trigger by accident, and filters must be tested together with deletion. A safer default is still a
    breaking change: add an opt-in flag in the current major.
15. **Unrelated changes in the PR.** Refactors, formatter runs and side fixes go in their own PR or an
    issue; explain the reason for dependency and config changes in the description.

The full list, by theme and with the PRs where each came up, is in
[doc/review-lessons.md](doc/review-lessons.md). Add to it when a review teaches something new.

## Workflow (AI-native SDLC)

- Non-trivial changes start in `intent/<slug>/`: `intent.md` (problem) → `spec.md` (numbered requirements
  R1..) → `plan.md` (steps cite R numbers). A human approves each before the next. Templates in
  [`intent/README.md`](intent/README.md). Bug fixes with a linked issue may skip straight to a failing test.
- Bug fixes: commit the failing regression test first, then the fix, without editing the test.
- Skills in `.claude/skills/` (`ai-native-sdlc` routes to the right one; `b2-cli` is for operating the CLI). A `PostToolUse` hook in
  `.claude/settings.json` rejects edits that leave a Python file unformatted.
- Before opening a PR: run the command you changed end to end (`python -m b2 ...` against the simulator
  or a throwaway live bucket) and paste the output; then review your own diff in a fresh context with
  `/code-review` (bugs), `/simplify` (a smaller diff) and `/security-review`, or a subagent that did not
  write the code. Fix or answer what they find and say in the PR what they reported. When the same
  finding keeps coming back, fix the cause (a ruff rule, a test, a line here) rather than each instance.
- Keep PRs small and reversible; say how to revert in the PR template.
- Review: [REVIEW.md](REVIEW.md). Every finding gets fixed or resolved with a reason. Agents never approve
  or merge their own PRs; a maintainer approves.
- The person directing an agent owns its PR: they count as one of its reviewers and fix what it breaks.
- Releases: [RELEASE.md](RELEASE.md). Security reports: [SECURITY.md](SECURITY.md).
- Ship security or bug-fix patches separately from breaking changes; release the patch first.

## Verifying your work

Run `nox -s ci` and paste the tail of its output. codespell (changed files), lint, `changie_check`,
`release_check`, `changelog_check`, build, unit tests and the offline integration tests must pass. For docs,
also run `nox -s doc doc_examples docs_lint`. If a test fails, fix the code, not the test.
List the live-B2 integration tests you ran, and say NOT RUN for the ones you could not.
