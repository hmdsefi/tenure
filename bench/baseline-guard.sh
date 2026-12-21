#!/bin/sh
# Fails a change of the baseline of the micro benchmarks that does not come with the published
# result set the baseline is a copy of. It reads the change from standard input, as git lists it:
#
#   git diff --name-status --no-renames <base>...HEAD | bench/baseline-guard.sh
set -eu

awk -F '\t' '
  $2 == "bench/baseline/micro.txt" { changed = 1 }
  $1 == "A" && $2 ~ /^bench\/results\/[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]-e1-[a-z0-9-]+\/micro\.txt$/ { published = 1 }
  END {
    if (changed && !published) {
      print "bench/baseline/micro.txt changed without a new E1 result set under bench/results/: the baseline moves only with a published set" > "/dev/stderr"
      exit 1
    }
  }'
