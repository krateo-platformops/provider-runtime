#!/bin/bash
# Usage: push.sh <tag>
#
# Pushes images/measure-<tag>.tar, built by build.sh --local, to the registry in
# env.local as measure:<tag>, unchanged, then checks that the pushed digest is
# the one results/image-<tag>.txt recorded at build time. Rebuilding instead
# would embed the current commit in the binary and give another digest.
# crane authenticates with the caller's Docker config, or the directory in
# RLGOV_DOCKER_CONFIG, or a credential helper named in RLGOV_CRED_HELPER
# (a docker-credential-<name> helper; no default). Setting both is an error.
# No token passes through this script.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck disable=SC1091
. ./env.local
tag=${1:?usage: push.sh <tag>}
tarball="images/measure-$tag.tar"
record="results/image-$tag.txt"
[ -s "$tarball" ] || { echo "no $tarball" >&2; exit 1; }
want=$(awk '{for (i = 1; i <= NF; i++) if ($i ~ /^sha256:/) {print $i; exit}}' "$record")
[ -n "$want" ] || { echo "no digest in $record" >&2; exit 1; }
[ "$(.gobin/crane digest --tarball "$tarball")" = "$want" ] || { echo "$tarball is not the image $record recorded" >&2; exit 1; }
# Registry auth, one source at a time. RLGOV_CRED_HELPER names a Docker credential
# helper (docker-credential-<name>) used for the registry host in a temporary
# config. RLGOV_DOCKER_CONFIG is a directory holding config.json. With neither,
# the caller's own DOCKER_CONFIG, else ~/.docker.
if [ -n "${RLGOV_CRED_HELPER:-}" ] && [ -n "${RLGOV_DOCKER_CONFIG:-}" ]; then
  echo "set RLGOV_CRED_HELPER or RLGOV_DOCKER_CONFIG, not both" >&2; exit 1
fi
if [ -n "${RLGOV_CRED_HELPER:-}" ]; then
  command -v "docker-credential-$RLGOV_CRED_HELPER" >/dev/null || { echo "docker-credential-$RLGOV_CRED_HELPER is not on PATH" >&2; exit 1; }
  DOCKER_CONFIG=$(mktemp -d)
  trap 'rm -rf "$DOCKER_CONFIG"' EXIT
  printf '{"credHelpers": {"%s": "%s"}}\n' "${RLGOV_IMAGE_REPO%%/*}" "$RLGOV_CRED_HELPER" > "$DOCKER_CONFIG/config.json"
else
  DOCKER_CONFIG=${RLGOV_DOCKER_CONFIG:-${DOCKER_CONFIG:-$HOME/.docker}}
fi
export DOCKER_CONFIG
ref="$RLGOV_IMAGE_REPO/measure:$tag"
.gobin/crane push "$tarball" "$ref" >/dev/null
got=$(.gobin/crane digest "$ref")
if [ "$got" != "$want" ]; then
  echo "PUSH-MISMATCH $ref is $got, recorded $want" >&2
  exit 1
fi
echo "pushed $ref $got (as recorded)"
