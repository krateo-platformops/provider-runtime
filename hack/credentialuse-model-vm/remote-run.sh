#!/bin/bash
# Runs one model measurement on a disposable VM, as hack/case-freeze's
# scripts do: installs go1.26.10 from the tarball checked against the sha256
# given, unpacks the source archive (a `git archive` tar in $HOME), and runs
# go test with the given environment and -run pattern, streaming -v output
# to ~/out/<name>.log with /usr/bin/time -v in ~/out/<name>.time.
#
# However it ends, it writes ~/out/DONE (with the exit status), packs ~/out
# into ~/out.tar.gz, and then writes ~/DONE with the same exit line. The
# machine stays up: ~/DONE means the run has finished, and the caller copies
# ~/out.tar.gz and then deletes the machine.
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
# Usage: remote-run.sh <go sha256> <src.tar> <name> <timeout> <-run pattern> [VAR=value ...]
# e.g.   remote-run.sh ccfe7ae8...c5 src-487543c.tar size 180m '^TestModelStatelessSize$' CREDENTIALUSE_MODEL_SIZE=1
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
want=$1 tarf=$2 name=$3 timeout=$4 pattern=$5; shift 5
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
# A minimal Debian or Ubuntu image has no /usr/bin/time: the first run exited 127.
if [ ! -x /usr/bin/time ]; then
  sudo apt-get update -qq && sudo apt-get install -y -qq time > /dev/null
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
  echo "env: $*"
} > "$HOME/out/$name.header"
go vet ./pkg/credentialuse/... 2> "$HOME/out/$name.vet"
set +e
env "$@" /usr/bin/time -v go test -count=1 -v -timeout "$timeout" -run "$pattern" ./pkg/credentialuse/ \
  > "$HOME/out/$name.log" 2> "$HOME/out/$name.time"
rc=$?
echo "end $(date -u '+%Y-%m-%d %H:%M:%S UTC'); $(uptime); go test exit $rc" >> "$HOME/out/$name.header"
finished=1
exit $rc
