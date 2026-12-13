# Quality Keeper advisory

Every pull request receives a nonblocking workflow summary. QK reads only the
explicit workflow/package declarations and existing generated coverage reports
listed in `advisory.json`. It does not inspect individual test or application
source files, install target dependencies, run tests/builds, or seed tests.
Native CI owns execution and is unchanged by this integration.

Testing-type mappings are repository declarations for maintainer review, not
verified execution or behavioral adequacy. Conditional/live jobs remain declared
even when they do not execute. Types absent from inspected metadata remain
unknown. Coverage is reported per original report and matrix cell, with its
numerator/denominator where available; unavailable coverage is never shown as 0%.
Coverage is not the percentage of QK expectations satisfied.

The workflow reads coverage artifacts from completed native PR runs for the exact
current head commit. It never dispatches native workflows. Artifact download
failures, missing reports and unsupported measurements stay unavailable. Before
posting, the separate publisher verifies that the PR is still open at that head.
A late report cannot overwrite a newer native run/attempt for the same commit.

QK is private. Installation uses the existing `QK_INSTALL_TOKEN` secret, only
before any target checkout. Missing access produces an explicit setup-unavailable
summary and status artifact. No access settings are changed here. Fork and
Dependabot PR events commonly lack secrets/write permissions; they still receive
a summary, and a native CI completion can update the comment once this workflow
is present on the default branch and private QK access is available.

Artifacts contain the generated JSON, Markdown and HTML advisory. The metadata
inspection job has read-only permissions. The comment job never checks out target
code and can only create/update the managed advisory for an explicitly scoped
repository. Operational failures and findings are advisory; this integration
does not configure required checks or alter merge rules.
