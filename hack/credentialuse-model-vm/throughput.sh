#!/bin/bash
# Measures the split stateless search's throughput on a disposable VM in four
# layouts, for laying out a long run: the four big searches of step 2
# (DeletionsAroundTheGrace and AcquireAgainstRelease small, at {0,1} and
# {1,0}, T = 2), each with one worker per vCPU, either in one test process or
# in a process each, at the default GOGC and with GOGC=off under a memory
# limit. Each layout runs for $DUR (default 10m). User CPU and the test
# processes' total RSS are sampled every 20 s, and each search logs its
# progress every 50,000 schedules, so the rate can be read before and after
# steady state (for GOGC=off: once RSS reaches the memory limit).
#
# As hack/case-freeze's scripts do, it installs go1.26.10 from the tarball
# checked against the sha256 given, and however it ends writes ~/out/DONE,
# packs ~/out into ~/out.tar.gz, and then writes ~/DONE with the same exit
# line. The machine stays up: ~/DONE means the run has finished, and the
# caller copies ~/out.tar.gz and then deletes the machine.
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
# Usage: throughput.sh <go sha256> <src.tar> [duration, default 10m]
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
want=$1 tarf=$2 DUR=${3:-10m}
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
dir="$HOME/src-${tarf%.tar}"; rm -rf "${dir:?}"; mkdir -p "$dir" && tar -C "$dir" -xf "$HOME/$tarf"; cd "$dir"
go test -c -o "$HOME/ct.test" ./pkg/credentialuse/
n=$(nproc); mem=$(free -g | awk '/Mem:/{print $2}')
cpu=$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | sed 1q) || true
echo "source $tarf, arch $(uname -m), cpu ${cpu:-unknown}${MACHINE:+, machine $MACHINE}, $n vCPU, ${mem} GB, $DUR per layout" > "$HOME/out/header"
searches=('^deletions around the grace, small, \{0,1\}$' '^deletions around the grace, small, \{1,0\}$' '^acquire against release, \{0,1\}$' '^acquire against release, \{1,0\}$')
all='^(deletions around the grace, small|acquire against release), \{[01],[01]\}$'
cd "$dir/pkg/credentialuse"
sample() { for i in $(seq 1 $(( $(echo "$DUR" | sed 's/m//') * 3 - 1 ))); do sleep 20; r=$(ps -C ct.test -o rss= | awk '{s+=$1} END {printf "%.1f", s/1e6}'); top -b -n1 | sed -n 3p | awk -v t="$(date -u +%T)" -v r="$r" '{print t, $2"% user", r" GB"}'; done; }
run() { # name, GOGC, GOMEMLIMIT (total), layout (one|each)
  name=$1 gogc=$2 lim=$3 layout=$4
  echo "== $name: GOGC=$gogc GOMEMLIMIT=$lim layout=$layout, start $(date -u +%T) (epoch $(date -u +%s))" >> "$HOME/out/layouts.txt"
  sample > "$HOME/out/$name.cpu" &
  sp=$!
  if [ "$layout" = one ]; then
    env GOGC=$gogc GOMEMLIMIT=$lim CREDENTIALUSE_MODEL_THROUGHPUT=$DUR "CREDENTIALUSE_MODEL_THROUGHPUT_ONLY=$all" CREDENTIALUSE_MODEL_DIFF_WORKERS=$n CREDENTIALUSE_MODEL_PROGRESS_EVERY=50000 \
      "$HOME/ct.test" -test.run '^TestModelSplitThroughput$' -test.v -test.timeout 30m > "$HOME/out/$name.log" 2>&1
  else
    # A share of the limit per process, or none. The test comes first: with
    # set -u, $(( off / 4 )) is an unbound variable, which ended the layout
    # run at 63c25cb before layout 2.
    if [ "$lim" = off ]; then per=off; else per=$(( ${lim%GiB} / 4 ))GiB; fi
    i=0; for s in "${searches[@]}"; do
      env GOGC=$gogc GOMEMLIMIT=$per CREDENTIALUSE_MODEL_THROUGHPUT=$DUR "CREDENTIALUSE_MODEL_THROUGHPUT_ONLY=$s" CREDENTIALUSE_MODEL_DIFF_WORKERS=$n CREDENTIALUSE_MODEL_PROGRESS_EVERY=50000 \
        "$HOME/ct.test" -test.run '^TestModelSplitThroughput$' -test.v -test.timeout 30m > "$HOME/out/$name.$i.log" 2>&1 &
      i=$((i+1))
    done
    wait $(jobs -p | grep -v "^$sp$") 2>/dev/null || true
  fi
  kill $sp 2>/dev/null || true
  grep -h "throughput:" "$HOME/out/$name"*.log | sed "s/^ */$name /" >> "$HOME/out/layouts.txt"
  awk '{gsub("%","",$2); s+=$2; n++} END {printf "'"$name"' user CPU: mean %.1f%% over %d samples\n", s/n, n}' "$HOME/out/$name.cpu" >> "$HOME/out/layouts.txt"
}
lim=$(( mem * 7 / 10 ))GiB
run shared-gogc100 100 off one
run perprocess-gogc100 100 off each
run shared-gogcoff off $lim one
run perprocess-gogcoff off $lim each
finished=1
