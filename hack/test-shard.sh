#!/usr/bin/env bash
# Runs one shard of a Go package's top-level tests.
#
#   hack/test-shard.sh <package> <index> <total> [go test flags...]
#   hack/test-shard.sh --check <package> <total> [go test flags...]
#
# The names come from `go test -list` (Test, Example with output, Fuzz;
# benchmarks are not run by go test). They are sorted with LC_ALL=C and dealt
# round-robin: name number n (from 1) goes to shard ((n-1) mod total)+1. Shard
# <index> (from 1) runs `go test <flags> -run '^(A|B|...)$' <package>`.
#
# A -run pattern that matches nothing makes go test say "no tests to run" and
# exit 0, so the script also checks that the top-level tests that ran are
# exactly the ones the shard was given, and fails if not. It never hides the
# exit code of go test.
#
# --check proves that shards 1..total together are exactly the list: no name
# twice, none missing. It lists only; it runs no test.
#
# Only the flags that change which tests exist or how they are built (-race,
# -tags, -mod) go to `go test -list`, so a -race build is shared with the run.
# The tests' own TestMain is run by -list; KUBEBUILDER_ASSETS is removed there,
# so a package that starts a test server in TestMain doesn't start one to list.
set -euo pipefail

usage() {
  echo "usage: $0 <package> <index> <total> [go test flags...]" >&2
  echo "       $0 --check <package> <total> [go test flags...]" >&2
  exit 2
}

die() {
  echo "test-shard: $*" >&2
  exit 1
}

is_positive_int() {
  [[ "$1" =~ ^[1-9][0-9]*$ ]]
}

# list_tests <package> [flags...] prints the sorted top-level names.
list_tests() {
  local pkg="$1"
  shift
  local lflags=() want_arg=""
  local f
  for f in "$@"; do
    if [ -n "$want_arg" ]; then
      lflags+=("$f")
      want_arg=""
      continue
    fi
    case "$f" in
      -race | -race=* | -tags=* | -mod=*) lflags+=("$f") ;;
      -tags | -mod) lflags+=("$f"); want_arg=1 ;;
    esac
  done
  local out
  # Assigned first, so that a failure of go test is not lost in a pipe.
  out="$(env -u KUBEBUILDER_ASSETS go test "${lflags[@]+"${lflags[@]}"}" -list '.*' "$pkg")" ||
    die "go test -list $pkg failed"
  # Test names are identifiers. The trailing "ok <package> <time>" line, and
  # any other line, does not start with one of the three prefixes and a name.
  printf '%s\n' "$out" | grep -E '^(Test|Example|Fuzz)[^[:space:]]*$' | LC_ALL=C sort -u || true
}

# shard_of <total> <index> reads names on stdin, prints the shard's names.
shard_of() {
  awk -v total="$1" -v idx="$2" '(NR - 1) % total + 1 == idx'
}

# regex_quote reads names on stdin and prints them with regexp metacharacters
# escaped, for use inside -run.
regex_quote() {
  sed 's/[][\\.*^$+?(){}|]/\\&/g'
}

if [ "${1:-}" = "--check" ]; then
  [ $# -ge 3 ] || usage
  pkg="$2"
  total="$3"
  shift 3
  is_positive_int "$total" || die "total must be a positive integer, got '$total'"
  all="$(list_tests "$pkg" "$@")"
  [ -n "$all" ] || die "no tests listed in $pkg"
  n_all="$(printf '%s\n' "$all" | wc -l | tr -d ' ')"
  [ "$total" -le "$n_all" ] || die "$total shards for only $n_all tests: a shard would be empty"
  joined=""
  sum=0
  for ((i = 1; i <= total; i++)); do
    part="$(printf '%s\n' "$all" | shard_of "$total" "$i")"
    n="$(printf '%s\n' "$part" | wc -l | tr -d ' ')"
    echo "shard $i/$total: $n tests"
    sum=$((sum + n))
    joined+="$part"$'\n'
  done
  dups="$(printf '%s' "$joined" | LC_ALL=C sort | uniq -d)"
  [ -z "$dups" ] || die "names in more than one shard: $dups"
  [ "$(printf '%s' "$joined" | LC_ALL=C sort)" = "$all" ] || die "the shards are not exactly the list"
  [ "$sum" -eq "$n_all" ] || die "shards hold $sum tests, the list has $n_all"
  echo "ok: $total shards hold exactly the $n_all tests of $pkg, none twice"
  exit 0
fi

[ $# -ge 3 ] || usage
pkg="$1"
index="$2"
total="$3"
shift 3
is_positive_int "$index" || die "index must be a positive integer, got '$index'"
is_positive_int "$total" || die "total must be a positive integer, got '$total'"
[ "$index" -le "$total" ] || die "index $index is above total $total"

all="$(list_tests "$pkg" "$@")"
[ -n "$all" ] || die "no tests listed in $pkg"
mine="$(printf '%s\n' "$all" | shard_of "$total" "$index")"
[ -n "$mine" ] || die "shard $index/$total of $pkg has no tests"
want="$(printf '%s\n' "$mine" | wc -l | tr -d ' ')"
pattern="^($(printf '%s\n' "$mine" | regex_quote | paste -sd '|' -))\$"

log="$(mktemp)"
trap 'rm -f "$log"' EXIT
echo "shard $index/$total of $pkg: $want of $(printf '%s\n' "$all" | wc -l | tr -d ' ') tests"

# -v prints one "--- PASS|FAIL|SKIP: Name (" line per test, subtests indented,
# so the lines that start at column 0 are the top-level tests. tee keeps the
# normal output on screen; pipefail keeps the exit code of go test.
rc=0
go test -v "$@" -run "$pattern" "$pkg" 2>&1 | tee "$log" || rc=$?

ran="$(sed -nE 's/^--- (PASS|FAIL|SKIP): ([^ ]*) \(.*/\2/p' "$log" | LC_ALL=C sort -u)"
got=0
[ -z "$ran" ] || got="$(printf '%s\n' "$ran" | wc -l | tr -d ' ')"
echo "test-shard: $got of $want top-level tests ran (passed, skipped or failed), go test exit $rc"
if [ "$ran" != "$(printf '%s\n' "$mine")" ]; then
  echo "test-shard: the tests that ran are not the tests the shard was given" >&2
  diff <(printf '%s\n' "$mine") <(printf '%s\n' "$ran") >&2 || true
  [ "$rc" -ne 0 ] || rc=1
fi
exit "$rc"
