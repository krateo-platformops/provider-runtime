#!/bin/bash
# Runs a branch's pre-push checks on a disposable VM, from a git bundle, as
# remote-run-bundle.sh does: every package with envtest assets and -race, the
# tests of CI's build and credentialuse jobs in one run (without CI's shards,
# and without the TestModel tests), then, if that passes, a revert-check
# script. The VM gets no GitHub credentials: the source is a bundle copied to
# $HOME, cloned, and checked out at the commit given.
#
# Outputs, in ~/out: ci.log and ci.time (/usr/bin/time -v), revert.txt and
# revert.time, a header with the machine and the times. However it ends, the
# script writes ~/out/DONE with the exit status, packs ~/out into
# ~/out.tar.gz, and then writes ~/DONE with the same exit line. The machine
# stays up: ~/DONE means the run has finished, and the caller copies
# ~/out.tar.gz and then deletes the machine. REVERT_ONLY passes through to
# the revert script; SKIP_CI=1 skips the suite.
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
# Usage: remote-verify.sh <go sha256> <bundle> <commit> <revert script> [envtest version]
# e.g.   remote-verify.sh ccfe7ae8...c5 cred-6.bundle 04e5760 hack/revert-check-credential-use-6.py 1.37.0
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
want=$1 bundle=$2 commit=$3 revert=$4 k8s=${5:-1.37.0}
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
# A minimal Debian or Ubuntu image has no /usr/bin/time and no C compiler; git and
# python3 for the clone and the revert check, gcc for -race, which needs cgo
# (the first run exited 2: "-race requires cgo").
if [ ! -x /usr/bin/time ] || ! command -v git > /dev/null || ! command -v python3 > /dev/null || ! command -v gcc > /dev/null; then
  sudo apt-get update -qq && sudo apt-get install -y -qq time git python3 gcc libc6-dev > /dev/null
fi
export PATH=/usr/local/go/bin:$HOME/go/bin:$PATH GOTOOLCHAIN=local CGO_ENABLED=1
dir="$HOME/src-${commit:0:7}"
rm -rf "$dir"
git clone -q --no-checkout "$HOME/$bundle" "$dir"
git -C "$dir" bundle verify "$HOME/$bundle" > "$HOME/out/bundle.verify" 2>&1
git -C "$dir" checkout -q --detach "$commit"
git -C "$dir" log -1 --format='%H %s' > "$HOME/out/commit"
cd "$dir"
# setup-envtest at the version this repo's developers use; it downloads the
# envtest binaries for linux.
go install sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.0.0-20260125163108-a19ec76a3c5d
KUBEBUILDER_ASSETS=$(setup-envtest use -p path "$k8s")
test -n "$KUBEBUILDER_ASSETS"
export KUBEBUILDER_ASSETS
cpu=$(lscpu 2>/dev/null | sed -n 's/^Model name:[[:space:]]*//p' | sed 1q) || true
{
  echo "source bundle $bundle at $(git rev-parse HEAD), arch $(uname -m), cpu ${cpu:-unknown}${MACHINE:+, machine $MACHINE}, $(nproc) vCPU"
  echo "envtest $k8s at $KUBEBUILDER_ASSETS"
  echo "ci start $(date -u '+%Y-%m-%d %H:%M:%S UTC'); $(uptime)"
} > "$HOME/out/header"
set +e
# SKIP_CI=1 runs only the revert check: for a rerun over a delta when the
# code under test hasn't changed since a passing run.
if [ "${SKIP_CI:-}" != 1 ]; then
  # CI runs pkg/credentialuse in shards, with 30 minutes for each. Here it runs
  # whole, one test at a time, and took 1281 s on 8 vCPU: go test's default of
  # 10 minutes a package cuts it, and 30 leaves little room on a slower VM.
  /usr/bin/time -v go test -race -timeout 60m -count=1 -skip '^TestModel' ./... > "$HOME/out/ci.log" 2> "$HOME/out/ci.time"
  rc=$?
  echo "ci end $(date -u '+%Y-%m-%d %H:%M:%S UTC'); go test exit $rc; $(uptime)" >> "$HOME/out/header"
  [ $rc -ne 0 ] && exit $rc
fi
echo "revert start $(date -u '+%Y-%m-%d %H:%M:%S UTC')" >> "$HOME/out/header"
/usr/bin/time -v python3 "$revert" > "$HOME/out/revert.txt" 2> "$HOME/out/revert.time"
rc=$?
echo "revert end $(date -u '+%Y-%m-%d %H:%M:%S UTC'); exit $rc; $(uptime)" >> "$HOME/out/header"
git status --short > "$HOME/out/tree-after"
finished=1
exit $rc
