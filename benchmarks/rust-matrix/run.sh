#!/usr/bin/env bash
# The Rust matrix writer and reader. It prints one block for each case.
#   benchmarks/rust-matrix/run.sh DIRECTORY [NAME=VALUE...]
# DIRECTORY is created and deleted. It can also be s3://bucket/testing/<run-id>, whose objects are deleted, or
# the word memory, to see the cost of the CPU alone.
# Settings: DAYS, SERIES, FIELDS, THREADS, PRICES=1 (decimal(18, 2) instead of random doubles), CODEC,
# VERIFY=1 (compare every value that is read). BINARY runs a test binary that was built elsewhere.
set -euo pipefail
directory="$1"
shift
[ $# -gt 0 ] && export "$@"
if [ -z "${BINARY:-}" ]; then
  cd "$(dirname "$0")/../.."
  BINARY=$(cargo test --release -p ticklake-table --test all --no-run --message-format=json 2>/dev/null |
    grep -o '"executable":"[^"]*"' | tail -1 | cut -d'"' -f4)
fi
clean() { case "$directory" in s3://* | memory) ;; *) rm -rf "$directory" ;; esac; }
clean
trap clean EXIT
TICKLAKE_BENCH="$directory" "$BINARY" matrix_speed --ignored --nocapture --test-threads 1 | grep -vE '^(running|test |$)'
