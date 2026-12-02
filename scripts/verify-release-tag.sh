#!/usr/bin/env bash
set -euo pipefail

tag=${1:?Pass the release tag name}
[[ "$tag" == v* ]] || { echo 'Release tag must start with v.' >&2; exit 1; }
git show-ref --verify --quiet refs/remotes/origin/master || {
  echo 'The master ref is unavailable for release-tag verification.' >&2
  exit 1
}
tag_object=$(git cat-file tag "$tag" 2>/dev/null) || {
  echo 'Release tag must be an annotated tag.' >&2
  exit 1
}
tag_name=$(printf '%s\n' "$tag_object" | awk '
  /^$/ { header_done = 1 }
  !header_done && /^tag / { print substr($0, 5) }
')
[[ "$tag_name" == "$tag" ]] || {
  echo 'Release tag name does not match its tag header.' >&2
  exit 1
}

commit=$(git rev-parse "$tag^{commit}")
if [[ -n "${RELEASE_EXPECTED_SHA:-}" && "$commit" != "$RELEASE_EXPECTED_SHA" ]]; then
  echo 'Release tag does not point to the triggering commit.' >&2
  exit 1
fi
git merge-base --is-ancestor "$commit" origin/master || {
  echo 'Release tag must point to a commit on master.' >&2
  exit 1
}
echo "Verified release tag $tag."
