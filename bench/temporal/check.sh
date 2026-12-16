#!/usr/bin/env bash
# Checks the instrumentation of environment E4:
#
#   bench/temporal/check.sh <temporal checkout> <fork ref>
#
# instrumentation.patch must apply to the upstream revision the comparison is based on and to the
# fork at <fork ref>, and build on both; instrumentation-fork.patch must then apply to the fork,
# in one hunk, and make every refresh of a tenure resolver write exactly one "ring" line. The
# checkout needs both revisions; it is only read: the patches are applied in temporary worktrees.
set -euo pipefail

base=c8b6d18f0231ff18e431ec75f5efe1dc64e2b413 # upstream, the base of the fork's branch

[ $# -eq 2 ] || { sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p;}' "$0" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
checkout=$1
fork=$(git -C "$checkout" rev-parse --verify --quiet "$2^{commit}") || { echo "check.sh: $checkout has no revision $2" >&2; exit 1; }
git -C "$checkout" merge-base --is-ancestor "$base" "$fork" || { echo "check.sh: $fork is not based on $base" >&2; exit 1; }

tmp=$(mktemp -d)
cleanup() {
  cd /
  git -C "$checkout" worktree remove --force "$tmp/base" 2> /dev/null || true
  git -C "$checkout" worktree remove --force "$tmp/fork" 2> /dev/null || true
  rm -rf "$tmp"
}
trap cleanup EXIT
fail() { echo "check.sh: $*" >&2; exit 1; }

git -C "$checkout" worktree add --quiet --detach "$tmp/base" "$base"
git -C "$checkout" worktree add --quiet --detach "$tmp/fork" "$fork"
packages='./common/membership/ringpop ./common/membership/tenurebench ./service/history/shard'

for tree in base fork; do
  cd "$tmp/$tree"
  git apply --check "$here/instrumentation.patch" || fail "instrumentation.patch does not apply to the $tree revision"
  git apply "$here/instrumentation.patch"
  # shellcheck disable=SC2086 # a list of packages
  GOWORK=off go build $packages || fail "the $tree revision does not build with instrumentation.patch"
done

[ "$(grep -c '^@@ ' "$here/instrumentation-fork.patch")" = 1 ] || fail "instrumentation-fork.patch must have exactly one hunk"
git apply --check "$here/instrumentation-fork.patch" || fail "instrumentation-fork.patch does not apply to the fork"
git apply "$here/instrumentation-fork.patch"
GOWORK=off go test -count=1 -v -run '^TestRefreshedHook$' ./common/membership/tenure/ > "$tmp/hook.txt" 2>&1 || { cat "$tmp/hook.txt" >&2; fail "TestRefreshedHook fails"; }
grep -q '^--- PASS: TestRefreshedHook' "$tmp/hook.txt" || fail "TestRefreshedHook did not run"
lines=$(grep -c '"tenure_bench":"ring"' "$tmp/hook.txt" || true)
calls=$(sed -n 's/.*refreshed calls: \([0-9][0-9]*\).*/\1/p' "$tmp/hook.txt")
[ -n "$calls" ] && [ "$calls" -gt 0 ] || fail "TestRefreshedHook logs no number of refreshed calls"
[ "$lines" = "$calls" ] || fail "$lines ring lines for $calls calls of refreshed"
echo "check.sh: the patches apply to $base and $fork; $lines ring lines for $calls refreshes"
