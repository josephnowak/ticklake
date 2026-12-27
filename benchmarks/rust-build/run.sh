#!/usr/bin/env bash
# Build times of the workspace's tests under several toolchain settings, and how fast the simulator
# runs with each. Run it on the build server, from the repository root, on an idle machine:
#   benchmarks/rust-build/run.sh [repetitions]
set -euo pipefail
export RUSTUP_TOOLCHAIN=nightly-2026-12-24 CARGO_TERM_COLOR=never
runs="${1:-5}"
work="$(mktemp -d "${TMPDIR:-/tmp}/rust-build-XXXX")"
trap 'rm -rf "$work"' EXIT
cp -r Cargo.toml Cargo.lock crates conformance LICENSE "$work"
cd "$work"
export CARGO_TARGET_DIR="$work/target"

# name | backend | linker | front-end threads | dependencies that LLVM optimizes
cases=(
  "stock|llvm|lld|0|none"
  "llvm+wild|llvm|wild|0|none"
  "llvm+wild,hot|llvm|wild|0|hot"
  "cranelift+wild,hot|cranelift|wild|0|hot"
  "cranelift+mold+threads,hot|cranelift|mold|8|hot"
)
hot=(apache-avro blake2 block-buffer bytes digest itoa md-5 memchr regex-lite serde_json sha2 tokio)

settings() {
  printf '[unstable]\ncodegen-backend = true\n[profile.dev]\ncodegen-backend = "%s"\n' "$1"
  case "$4" in
    all) printf '[profile.dev.package."*"]\ncodegen-backend = "llvm"\nopt-level = 1\n' ;;
    hot) printf '[profile.dev.package.%s]\ncodegen-backend = "llvm"\nopt-level = 2\n' "${hot[@]}" ;;
  esac
  printf '[target.x86_64-unknown-linux-gnu]\nrustflags = ["-Clink-arg=-fuse-ld=%s"%s]\n' \
    "$2" "$([ "$3" = 0 ] || echo ", \"-Zthreads=$3\"")"
}

# Milliseconds of a command. It shows the output of one that fails.
timed() {
  local from to
  from=$(date +%s%N)
  "$@" >"$work/log" 2>&1 || { cat "$work/log" >&2; exit 1; }
  to=$(date +%s%N)
  echo $(((to - from) / 1000000))
}
median() { sort -n | awk '{v[NR]=$1} END {print v[int((NR+1)/2)]}'; }

# Changes the body of a function that everything above it runs, so there is code to generate and link.
change() {
  local file line
  case "$1" in
    core) file=crates/ticklake-core/src/position.rs line='let own = digest(key.components());' ;;
    sim) file=crates/ticklake-sim/src/leases.rs line='let leaders = self.leaders();' ;;
  esac
  grep -qF "$line" "$file"
  sed -i "s/^ *$line/std::hint::black_box(${RANDOM}u64); &/" "$file"
}

echo "| Settings | Clean (s) | Change in core (s) | Change in sim (s) | Check, change in core (s) | 40 simulated hours (s) |"
echo "|---|---:|---:|---:|---:|---:|"
for case in "${cases[@]}"; do
  IFS='|' read -r name backend linker threads optimize <<<"$case"
  settings "$backend" "$linker" "$threads" "$optimize" >"$work/case.toml"
  build=(cargo nextest run --config "$work/case.toml" --workspace --no-run)
  check=(cargo --config "$work/case.toml" check --workspace --all-targets)
  simulate=(cargo --config "$work/case.toml" run -q -p ticklake-sim --bin ticklake-sim -- leases --seeds 40 --minutes 60)
  rm -rf "$CARGO_TARGET_DIR"
  clean=$(timed "${build[@]}")
  # A setting that does not reach the compiler would only measure the stock build again.
  change core
  timed "${build[@]}" --cargo-verbose --cargo-verbose >/dev/null
  used="$(grep -- '--crate-name ticklake_core ' "$work/log")"
  for flag in "codegen-backend=$backend" "fuse-ld=$linker"; do
    [[ "$used" == *"$flag"* ]] || { echo "$name: $flag was not used" >&2; exit 1; }
  done
  core=$(for _ in $(seq "$runs"); do change core; timed "${build[@]}"; done | median)
  sim=$(for _ in $(seq "$runs"); do change sim; timed "${build[@]}"; done | median)
  timed "${check[@]}" >/dev/null
  checked=$(for _ in $(seq "$runs"); do change core; timed "${check[@]}"; done | median)
  timed "${simulate[@]}" >/dev/null # builds it
  ran=$(for _ in 1 2 3; do timed "${simulate[@]}"; done | median)
  echo "$name $clean $core $sim $checked $ran" |
    awk '{printf "| %s | %.1f | %.2f | %.2f | %.2f | %.1f |\n", $1, $2/1000, $3/1000, $4/1000, $5/1000, $6/1000}'
done
