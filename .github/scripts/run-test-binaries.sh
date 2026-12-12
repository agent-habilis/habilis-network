#!/usr/bin/env bash
# Run the test binaries of one `cargo test` row concurrently, `TEST_JOBS` at a time, then the
# doctests of the row. The two `ci.yml` rows that run tests (`Test` and `Test (blob)`) call this
# one script, and `cargo task test` does the same in Rust (`tasks/src/gate/parallel_test.rs`): keep
# the `heavy` names of the two in step.
#
# Usage: run-test-binaries.sh BUILD_JSON CARGO_TEST_ARGS...
#   BUILD_JSON       the output of `cargo test CARGO_TEST_ARGS... --no-run
#                    --message-format=json-render-diagnostics`, built by the step before
#   CARGO_TEST_ARGS  the selection of the row, such as `--workspace` or
#                    `-p habilis-network --features blob`; the doctests run with the same
# Environment: TEST_JOBS (default 4) binaries at a time; RUNNER_TEMP holds the logs.
set -uo pipefail

build_json=$1
shift
TEST_JOBS=${TEST_JOBS:-4}
logs="${RUNNER_TEMP:?}/test-logs"
rm -rf "$logs"
mkdir -p "$logs"
export logs
# The selection of the row, for the doctests (word-split on purpose: it is cargo arguments).
doc_args="$*"
export doc_args

# Every test executable and the manifest of its package, from the build: a new test file is run
# without a list to edit. `cargo test` runs a binary in its package dir with CARGO_MANIFEST_DIR
# set, so each one here does the same.
jq -r 'select(.reason == "compiler-artifact" and .profile.test == true and .executable != null)
       | [.executable, .manifest_path] | @tsv' "$build_json" | sort -u > "$logs/list.tsv"
if [ ! -s "$logs/list.tsv" ]; then
  echo "::error::cargo built no test binaries"
  exit 1
fi
# The binaries that hold a test of 100 s or more start first; a binary that starts last stretches
# the whole run. The doctests (cargo compiles them as it runs them) go last.
heavy='webrtc_full_roster_loopback|underlay_above_cap_loopback|rendezvous_release_loopback|mesh_transport_lists|relay_lookup_only_refusal'
{
  awk -F'\t' -v re="/($heavy)-[0-9a-f]+\$" '{ print (($1 ~ re) ? 0 : 1) "\t" $0 }' "$logs/list.tsv" \
    | sort -s -k1,1 | cut -f2-
  printf 'doctests\t-\n'
} > "$logs/order.tsv"
echo "Running $(($(wc -l < "$logs/order.tsv") - 1)) test binaries and the doctests, $TEST_JOBS at a time"
run_one() {
  exe=$1
  manifest=$2
  start=$SECONDS
  if [ "$exe" = doctests ]; then
    name=doctests
    # shellcheck disable=SC2086
    cargo test $doc_args --doc > "$logs/$name.log" 2>&1
  else
    name=$(basename "$exe")
    dir=$(dirname "$manifest")
    (cd "$dir" && CARGO_MANIFEST_DIR="$dir" "$exe" > "$logs/$name.log" 2>&1)
  fi
  echo "$? $((SECONDS - start)) $name" > "$logs/$name.result"
}
export -f run_one
# The step runs with `-e`, and xargs exits non-zero when a child is killed (an OOM kill, a signal)
# before it wrote its result: keep going, so the summary and the logs below are printed, and fail
# at the end.
status=0
xargs -P "$TEST_JOBS" -L1 bash -c 'run_one "$0" "$1"' < "$logs/order.tsv" || status=1
# One line per binary, slowest first, then the log of each one that failed.
cat "$logs"/*.result 2>/dev/null | sort -k2,2nr | awk '{ printf "%-7s %5ss  %s\n", ($1 == 0 ? "passed" : "FAILED"), $2, $3 }' || true
while read -r code seconds name; do
  if [ "$code" -ne 0 ]; then
    status=1
    echo "::group::FAILED $name"
    cat "$logs/$name.log"
    echo "::endgroup::"
  fi
done < <(cat "$logs"/*.result 2>/dev/null)
# A binary with no result file never finished (killed before the echo of `run_one`): that is a
# failure too, and its log is what it printed before it died.
while IFS=$'\t' read -r exe manifest; do
  if [ "$exe" = doctests ]; then name=doctests; else name=$(basename "$exe"); fi
  if [ ! -f "$logs/$name.result" ]; then
    status=1
    echo "::error::$name left no result: it was killed before it finished"
    echo "::group::NO RESULT $name"
    cat "$logs/$name.log" 2>/dev/null || true
    echo "::endgroup::"
  fi
done < "$logs/order.tsv"
exit $status
