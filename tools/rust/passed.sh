#!/usr/bin/env bash
# Whether the checks of a commit passed: the last finished run of each workflow must be a success. A release asks this first.
#
#   GH_TOKEN=... tools/rust/passed.sh COMMIT WORKFLOW...
set -euo pipefail
commit=$1
shift
good=1
for name in "$@"; do
    found=$(gh run list --repo "${GITHUB_REPOSITORY:-josephnowak/ticklake}" --workflow "$name.yml" --commit "$commit" \
        --status completed --limit 1 --json conclusion --jq '.[0].conclusion // "no run"')
    echo "$name: $found"
    [ "$found" = success ] || good=0
done
[ "$good" = 1 ] || { echo "::error::$commit did not pass all checks, so nothing is published"; exit 1; }
