#!/usr/bin/env bash
# Publish every crate of this version that crates.io does not have yet, each after those that it needs. It can stop anywhere
# and be run again. The workflow has built all of them before. crates.io takes only a few new names at once, so the first release waits in between.
#
#   CARGO_REGISTRY_TOKEN=... tools/rust/publish.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

crates=(ticklake-core ticklake-store ticklake-control ticklake-s3 ticklake-iceberg ticklake-table ticklake-finance ticklake-node
    ticklake-gateway ticklake ticklake-sql)

metadata=$(cargo metadata --no-deps --format-version 1)
version=$(jq -r '.packages[] | select(.name == "ticklake") | .version' <<<"$metadata")
public=$(jq -r '.packages[] | select(.publish == null) | .name' <<<"$metadata" | sort)
if [ "$public" != "$(printf '%s\n' "${crates[@]}" | sort)" ]; then
    echo "the list of crates in this script is not that of the workspace" >&2
    exit 1
fi
[ "${1:-}" != --check ] || exit 0

for crate in "${crates[@]}"; do
    index="https://index.crates.io/${crate:0:2}/${crate:2:2}/$crate"
    for try in {1..12}; do
        if curl -sf "$index" | grep -qF "\"vers\":\"$version\""; then
            echo "$crate $version is there"
            continue 2
        fi
        if cargo publish --locked --no-verify -p "$crate" 2>&1 | tee /tmp/publish.log; then
            continue 2
        fi
        grep -qiE "429|too many" /tmp/publish.log || exit 1
        echo "crates.io asks to wait (try $try)"
        sleep 610
    done
    echo "$crate was not taken" >&2
    exit 1
done
