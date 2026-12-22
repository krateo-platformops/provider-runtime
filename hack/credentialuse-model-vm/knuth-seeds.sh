#!/bin/bash
# Runs TestModelStatelessSize's Knuth estimate as R independent processes on
# a disposable VM, each with its own probe seed, so the estimate's spread is
# measured between replicates and not read from one sample's own variance
# (which a heavy tail understates). Set up as remote-run.sh: go1.26.10 from
# the checked tarball, the source from a `git archive` tar in $HOME.
#
# Each replicate writes ~/out/knuth-<seed>.log. The header's "replicates
# user/sys" is the CPU time of the replicates alone: this shell's `times` read
# just before the first starts and again after the last wait, and the
# difference (so the tar and the test build are not counted). The capped
# search is cut to one schedule (CREDENTIALUSE_MODEL_SIZE_CAP=1): only the estimate is wanted.
# However it ends, it writes ~/out/DONE, packs ~/out into ~/out.tar.gz, and
# then writes ~/DONE with the same exit line. The machine stays up: ~/DONE
# means the run has finished, and the caller copies ~/out.tar.gz and then
# deletes the machine.
#
# Starting a run discards the previous run's results (~/DONE, ~/out.tar.gz and
# ~/out), so copy them first. If the archive cannot be made, ~/DONE says
# "; archive failed" after the exit line and there is no ~/out.tar.gz. The
# header records the architecture (uname -m), the CPU model (lscpu, or
# unknown) and the vCPUs; the optional MACHINE env var is a free-form label for
# the caller's own name of the machine size, recorded when set.
#
# An interrupted run (a dropped connection, a signal) may leave its test
# process running: after "; interrupted" in ~/DONE, use a new machine.
#
# <go sha256> is that of the go1.26.10 tarball for the VM's architecture
# (linux-amd64 on x86_64, linux-arm64 on aarch64), chosen from `uname -m` on
# the VM; any other machine exits 1. The check is unchanged.
#
# Usage: knuth-seeds.sh <go sha256> <src.tar> <replicates> <probes> <first seed> <scenario regexp> [jumps]
# e.g.   knuth-seeds.sh ccfe7ae8...c5 src-e5d5af9.tar 22 300000 1001 '^(acquire against release|deletions around the grace, small)$'
set -uo pipefail
# A reused machine must not report an earlier run's result or mix its files into
# this one's archive: drop the marker, archive and ~/out before anything that
# can fail, the argument handling included.
rm -rf "${HOME:?}/out" "$HOME/DONE" "$HOME/out.tar.gz" "$HOME/out.tar.gz.tmp" "$HOME/DONE.tmp"
mkdir -p "$HOME/out"
finished=
finish() {
  rc=$?
  trap '' HUP INT TERM
  set +e
  # Background work started by this script does not outlive it: ask each job
  # to end, give them about 5 seconds, then kill what is left. The shell's own
  # job list is used, and every wait is bounded.
  jl=$(jobs -p)
  if [ -n "$jl" ]; then
    mapfile -t jp <<< "$jl"
    kill "${jp[@]}" 2>/dev/null
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      left=0
      for p in "${jp[@]}"; do kill -0 "$p" 2>/dev/null && left=1; done
      [ "$left" -eq 0 ] && break
      sleep 0.5
    done
    for p in "${jp[@]}"; do kill -9 "$p" 2>/dev/null; done
    wait 2>/dev/null
  fi
  # A run ended by a signal leaves $? at 0: without a normal end it is not a
  # success.
  interrupted=
  if [ "$rc" -eq 0 ] && [ -z "$finished" ]; then rc=1; interrupted="; interrupted"; fi
  line="exit $rc at $(date -u '+%Y-%m-%d %H:%M:%S UTC')$interrupted"
  echo "$line" > "$HOME/out/DONE"
  uptime >> "$HOME/out/DONE"
  # Completion is safe to poll: the archive is in place, whole, before ~/DONE
  # exists. Both are written under a temporary name and renamed. If the archive
  # cannot be made, ~/DONE still comes, saying so, and there is no archive.
  archived=1
  if tar -C "$HOME" -czf "$HOME/out.tar.gz.tmp" out && mv "$HOME/out.tar.gz.tmp" "$HOME/out.tar.gz"; then
    archived=0
  else
    rm -f "$HOME/out.tar.gz.tmp" "$HOME/out.tar.gz"
    line="$line; archive failed"
  fi
  sync
  echo "$line" > "$HOME/DONE.tmp"
  mv "$HOME/DONE.tmp" "$HOME/DONE"
  sync
  # The script's own status, or 1 if it was 0 but the archive failed.
  if [ "$rc" -eq 0 ] && [ "$archived" -ne 0 ]; then exit 1; fi
  exit "$rc"
}
trap finish EXIT
want=$1 tarf=$2 reps=$3 probes=$4 first=$5 only=$6 jumps=${7:-2}
set -e
cd "$HOME"
# The Go tarball matches the VM's architecture: x86_64 is amd64, aarch64 or
# arm64 is arm64, anything else is an error. $want is its sha256.
case $(uname -m) in
x86_64) goarch=amd64 ;;
aarch64 | arm64) goarch=arm64 ;;
*) echo "unsupported machine $(uname -m): need x86_64, aarch64 or arm64" >&2; exit 1 ;;
esac
gotar=go1.26.10.linux-$goarch.tar.gz
if [ ! -x /usr/local/go/bin/go ]; then
  curl -fsSLO "https://go.dev/dl/$gotar"
  echo "$want  $gotar" | sha256sum -c -
  sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf "$gotar"
fi
export PATH=/usr/local/go/bin:$PATH GOTOOLCHAIN=local
dir="$HOME/src-${tarf%.tar}"
rm -rf "${dir:?}"
mkdir -p "$dir" && tar -C "$dir" -xf "$HOME/$tarf"
cd "$dir"
cpu=$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | sed 1q) || true
{
  echo "source $tarf, arch $(uname -m), cpu ${cpu:-unknown}${MACHINE:+, machine $MACHINE}, $(nproc) vCPU"
  echo "start $(date -u '+%Y-%m-%d %H:%M:%S UTC'); $(uptime)"
  echo "replicates $reps, probes $probes each, seeds $first to $((first + reps - 1)), T $jumps, scenarios $only"
} > "$HOME/out/knuth.header"
go test -c -o "$HOME/credentialuse.test" ./pkg/credentialuse/
cd pkg/credentialuse
set +e
# `times` must run in this shell: in $(...) it runs in a subshell, which has
# no children. Its last line is this shell's children's user and sys time.
kids() { times > "$HOME/out/times.tmp"; kt=$(tail -n 1 "$HOME/out/times.tmp"); rm -f "$HOME/out/times.tmp"; }
kids; t0=$kt
start=$(date +%s)
pids=()
for i in $(seq 0 $((reps - 1))); do
  seed=$((first + i))
  env CREDENTIALUSE_MODEL_SIZE=1 CREDENTIALUSE_MODEL_SIZE_PROBES="$probes" CREDENTIALUSE_MODEL_SIZE_CAP=1 \
    CREDENTIALUSE_MODEL_SIZE_JUMPS="$jumps" CREDENTIALUSE_MODEL_SIZE_ONLY="$only" CREDENTIALUSE_MODEL_SEED="$seed" \
    "$HOME/credentialuse.test" -test.v -test.timeout 600m -test.run '^TestModelStatelessSize$' \
    > "$HOME/out/knuth-$seed.log" 2>&1 &
  pids+=($!)
done
rc=0
for p in "${pids[@]}"; do
  wait "$p" || rc=$?
done
# The replicates' own CPU seconds: the children's time now minus before the
# first started.
kids; t1=$kt
used=$(awk -v a="$t0" -v b="$t1" 'function sec(x, m, r) { split(x, m, "m"); r = m[2]; sub("s", "", r); return m[1] * 60 + r }
  BEGIN { split(a, A, " "); split(b, B, " "); printf "%.1fs %.1fs", sec(B[1]) - sec(A[1]), sec(B[2]) - sec(A[2]) }')
echo "end $(date -u '+%Y-%m-%d %H:%M:%S UTC'); wall $(( $(date +%s) - start ))s; replicates user/sys $used; worst exit $rc; $(uptime)" >> "$HOME/out/knuth.header"
finished=1
exit $rc
