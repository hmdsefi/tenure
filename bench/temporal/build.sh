#!/usr/bin/env bash
# Builds the Temporal images of environment E4:
#
#   bench/temporal/build.sh <temporal checkout> <fork ref>
#
# builds temporal-bench:ringpop from the upstream revision the fork is based on and
# temporal-bench:tenure from <fork ref>, each with its instrumentation patches. The checkout is only
# read. REPOSITORY=<registry>/temporal-bench names the images otherwise; push them yourself.
set -euo pipefail

base=c8b6d18f0231ff18e431ec75f5efe1dc64e2b413 # upstream, the base of the fork's branch

[ $# -eq 2 ] || { sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p;}' "$0" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
checkout=$1
repository=${REPOSITORY:-temporal-bench}
fork=$(git -C "$checkout" rev-parse --verify "$2^{commit}")

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# build <tag> <commit> <patch>...
build() {
  local tag=$1 commit=$2 tree="$tmp/$1"
  shift 2
  mkdir "$tree"
  git -C "$checkout" archive "$commit" | tar -x -C "$tree" -f -
  docker build --build-context "temporal=$tree" --build-arg "GO_VERSION=$(sed -n 's/^go //p' "$tree/go.mod")" \
    --build-arg "PATCHES=$*" --label "temporal.commit=$commit" -t "$repository:$tag" "$here"
}
build ringpop "$base" instrumentation.patch
build tenure "$fork" instrumentation.patch instrumentation-fork.patch
