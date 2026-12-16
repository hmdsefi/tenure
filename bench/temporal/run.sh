#!/usr/bin/env bash
# Runs one experiment of environment E4, a Temporal cluster under a constant load of workflows, on
# one membership configuration, three times for each size, and adds the raw files to a result set:
#
#   bench/temporal/run.sh <experiment> <configuration> <result set>
#
# <experiment> is deploy (a rolling update of the history service), crash (a history host is
# killed), scale-up (one more history host), or all. <configuration> is ringpop, tenure-k8s,
# tenure-gossip, tenure-k8s-ringcompat, or all. <result set> is a directory named
# <YYYY-MM-DD>-e4-<label>. Afterwards
#
#   GOWORK=off go -C bench run ./cmd/benchreport <result set>
#
# summarizes it. Each repetition gets a new Temporal cluster with its own PostgreSQL in a namespace
# of its own, which is deleted at the end. A run already in the set is skipped, so an
# interrupted series goes on where it stopped. Needs kubectl, jq, gzip and Go.
#
# Before the first run, check the patches and build the images:
#
#   bench/temporal/check.sh <temporal checkout> <fork ref>
#   bench/temporal/build.sh <temporal checkout> <fork ref>
#   docker build -f bench/e3/Dockerfile -t tenure-bench:dev .
#   docker build -f dockerfiles/go.Dockerfile --build-arg SDK_VERSION=v<version> -t omes-bench:dev <omes checkout>
#
# make them available to the nodes, and label the nodes as for bench/e3/run.sh: one
# tenure-bench=driver, for everything but the history hosts, and at least three others
# tenure-bench=service. bench/e3/kind.yaml has such nodes for a trial, whose numbers are no results.
# Environment variables:
#
#   HISTORY_SHARDS  numbers of history shards ("512 4096")
#   HISTORY_HOSTS   numbers of history hosts ("3 10")
#   RATE            workflows started per second (20)
#   BEFORE          seconds of load before the change, and the least length of a run after it (300)
#   REPEAT          repetitions (3); benchreport accepts only sets with 3
#   IDLE            seconds of the window that measures the cluster's other writes to Leases (30)
#   TEMPORAL_IMAGE  repository of build.sh's images (temporal-bench)
#   BENCH_IMAGE, OMES_IMAGE, CLI_IMAGE  the other images (tenure-bench:dev, omes-bench:dev,
#                   temporalio/temporal:1.9.1)
#   BASE_COMMIT, FORK_COMMIT, TEMPORAL_GO, OMES_VERSION  for env.json: the commits build.sh built,
#                   the Go version of Temporal's go.mod, and the Omes commit; all required
#   CLUSTER, CNI, TRIAL  as for bench/e3/run.sh
set -euo pipefail

usage() { sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p;}' "$0" >&2; exit 2; }
render_only=no
if [ "${1:-}" = render ]; then # render <experiment> <configuration> <directory>
  shift
  render_only=yes
fi
[ $# -eq 3 ] || usage
here=$(cd "$(dirname "$0")" && pwd)
[ $render_only = yes ] || [[ $(basename "$3") =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}-e4-[a-z0-9-]+$ ]] || { echo "run.sh: $3: name must be <YYYY-MM-DD>-e4-<label>" >&2; exit 2; }
for v in BASE_COMMIT FORK_COMMIT TEMPORAL_GO OMES_VERSION; do
  [ $render_only = yes ] || [ -n "${!v:-}" ] || { echo "run.sh: $v is not set" >&2; exit 2; }
done
mkdir -p "$3"
set_dir=$(cd "$3" && pwd)
pick() { # pick <wanted> <name>...: the names, or the one wanted
  local wanted=$1
  shift
  if [ "$wanted" = all ]; then echo "$*"; else case " $* " in *" $wanted "*) echo "$wanted" ;; *) usage ;; esac; fi
}
experiments=$(pick "$1" deploy crash scale-up)
configurations=$(pick "$2" ringpop tenure-k8s tenure-gossip tenure-k8s-ringcompat)
shard_counts=${HISTORY_SHARDS:-512 4096}
host_counts=${HISTORY_HOSTS:-3 10}
rate=${RATE:-20}
before=${BEFORE:-300}
repeat=${REPEAT:-3}
idle=${IDLE:-30}
temporal_image=${TEMPORAL_IMAGE:-temporal-bench}
bench_image=${BENCH_IMAGE:-tenure-bench:dev}
omes_image=${OMES_IMAGE:-omes-bench:dev}
cli_image=${CLI_IMAGE:-temporalio/temporal:1.9.1}

# render <experiment> <configuration> <history shards> <history hosts> <repetition> <directory>
# copies the manifests to the directory, filled in, the cluster's as temporal.yaml. The placeholders
# are filled in before kustomize runs, because it drops the quotes around them, and an unquoted 512
# is no valid value of an environment variable.
render() {
  local experiment=$1 configuration=$2 shards=$3 hosts=$4 rep=$5 out=$6 crash=false tag=tenure f
  [ "$experiment" != crash ] || crash=true
  [ "$configuration" != ringpop ] || tag=ringpop
  (cd "$here/manifests" && find . -name '*.yaml') | while read -r f; do
    mkdir -p "$out/manifests/$(dirname "$f")"
    sed -e "s|__TEMPORAL_IMAGE__|$temporal_image:$tag|; s|__BENCH_IMAGE__|$bench_image|; s|__OMES_IMAGE__|$omes_image|; s|__CLI_IMAGE__|$cli_image|" \
      -e "s|__HISTORY_SHARDS__|$shards|; s|__HISTORY_REPLICAS__|$hosts|; s|__CRASH__|$crash|; s|__RATE__|$rate|; s|__BEFORE__|$before|" \
      -e "s|__EXPERIMENT__|$experiment|; s|__CONFIGURATION__|$configuration|; s|__REPETITION__|$rep|" \
      -e "s|namespace: default|namespace: $(namespace "$@")|" "$here/manifests/$f" > "$out/manifests/$f"
  done
  kubectl kustomize "$out/manifests/overlays/$configuration" > "$out/temporal.yaml"
  cp "$out/manifests/driver.yaml" "$out/manifests/namespace.yaml" "$out/manifests/load.yaml" "$out/"
  rm -rf "$out/manifests"
}
namespace() { echo "tenure-e4-$1-$2-$3-$4-$5"; }

bench_dir=$(cd "$here/.." && pwd)
# shellcheck source=../cluster.sh
. "$bench_dir/cluster.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

if [ "$render_only" = yes ]; then # for the tests
  render "$1" "$2" 512 3 1 "$3"
  exit
fi
check_nodes

# describe writes env.json.
describe() {
  write_env -set "temporal_base_commit=$BASE_COMMIT" -set "temporal_fork_commit=$FORK_COMMIT" \
    -set "temporal_go_version=$TEMPORAL_GO" -set "omes_version=$OMES_VERSION" -set "load_rate=$rate workflows per second, from $before s before the change" \
    -command "HISTORY_SHARDS='$shard_counts' HISTORY_HOSTS='$host_counts' RATE=$rate BEFORE=$before IDLE=$idle bench/temporal/run.sh <experiment> <configuration> $(basename "$set_dir"), for each experiment and configuration of this set"
}

# repetition runs <experiment> <configuration> <history shards> <history hosts> <number>.
repetition() {
  local experiment=$1 configuration=$2 shards=$3 hosts=$4 rep=$5 ns
  local dir="$set_dir/$experiment/$shards-$hosts/$configuration/$rep" name="$experiment $configuration $shards-$hosts $rep"
  [ ! -e "$dir/run.json" ] || { log "$name: already there"; return; }
  ns=$(namespace "$@")
  log "$name: start"
  local k="kubectl -n $ns"
  ask() { $k exec driver -c collect -- /collect "$@"; }
  load_csv() { $k exec load -c sampler -- /collect cat load.csv; }
  failed() {
    log "$name: failed: $1; namespace $ns is left for a look"
    $k get pods -o wide >&2 || true
    $k logs driver -c collect --tail 30 >&2 || true
    rm -rf "$dir"
    exit 1
  }
  sample_api() {
    local at n
    at=$(ask now) && n=$(lease_writes) || failed "the API server's count of writes could not be read"
    echo "$at,$1,$2,$n" >> "$dir/apiserver.csv"
  }

  rm -rf "$dir" "$tmp/run"
  mkdir -p "$dir" "$tmp/run"
  render "$@" "$tmp/run"
  kubectl delete namespace "$ns" --ignore-not-found > /dev/null # left by a run that failed
  kubectl create namespace "$ns" > /dev/null
  echo 'unix_nano,window,edge,count' > "$dir/apiserver.csv"
  $k apply -f "$tmp/run/driver.yaml" > /dev/null || failed "the driver could not be created"
  $k wait --for=condition=Ready pod/driver --timeout 120s > /dev/null || failed "the driver pod did not start"
  $k rollout status daemonset/clock --timeout 600s > /dev/null || failed "the clock pods did not start"

  # There is no Temporal yet: the writes to Leases are the cluster's own.
  sample_api idle start
  sleep "$idle"
  sample_api idle end

  $k apply -l stage=database -f "$tmp/run/temporal.yaml" > /dev/null || failed "the database could not be created"
  $k wait --for=condition=complete job/temporal-schema --timeout 300s > /dev/null || failed "the schema was not set up"
  $k apply -l 'stage notin (database, rest)' -f "$tmp/run/temporal.yaml" > /dev/null || failed "Temporal could not be created"
  for d in frontend matching history; do
    [ "$d" != matching ] || $k apply -l stage=rest -f "$tmp/run/temporal.yaml" > /dev/null || failed "Temporal could not be created"
    $k rollout status "deployment/temporal-$d" --timeout 300s > /dev/null || failed "Temporal's $d service did not start"
  done
  ask wait converged || failed "the history service did not settle"

  $k apply -f "$tmp/run/namespace.yaml" > /dev/null || failed "the Temporal namespace could not be created"
  $k wait --for=condition=complete job/namespace --timeout 300s > /dev/null || failed "the Temporal namespace was not created"
  $k apply -f "$tmp/run/load.yaml" > /dev/null || failed "the load could not be created"
  $k wait --for=condition=Ready pod/load --timeout 300s > /dev/null || failed "the load did not start"
  # $3 + 0: without it awk compares the word of the header line.
  for _ in $(seq 60); do
    [ "$(load_csv | tail -n 1 | awk -F, '{ print ($3 + 0 > 0) }')" != 1 ] || break
    sleep 2
  done
  [ "$(load_csv | tail -n 1 | awk -F, '{ print ($3 + 0 > 0) }')" = 1 ] || failed "the load completes no workflow"
  sleep $((before + 10))

  local victim=''
  [ "$experiment" != crash ] || victim=$($k get pods -l app=temporal-history -o name | sort | head -n 1)
  sample_api run start
  # collect takes the time at which it sees the change.
  ask trigger > /dev/null
  case $experiment in
    deploy) $k rollout restart deployment/temporal-history > /dev/null ;;
    crash) $k delete "$victim" --grace-period 0 --force --wait=false > /dev/null 2>&1 ;;
    scale-up) $k scale deployment/temporal-history --replicas "$((hosts + 1))" > /dev/null ;;
  esac
  ask wait -timeout 40m ended || failed "the run did not end"
  sample_api run end
  ask wait -timeout 2m done || failed "collect did not write its files"
  sleep 15 # the load goes on past the end of the run, and the visibility store catches up
  load_csv > "$dir/load.csv" || failed "the load's counts could not be read"
  {
    echo 'iteration,close_unix_nano,status'
    $k exec deployment/postgresql -- psql -q -v ON_ERROR_STOP=1 -U temporal -d temporal_visibility -c "COPY (
      SELECT substring(workflow_id FROM '[0-9]+\$')::bigint, coalesce((extract(epoch FROM close_time) * 1000000)::bigint * 1000, 0),
        (ARRAY['Running', 'Completed', 'Failed', 'Canceled', 'Terminated', 'ContinuedAsNew', 'TimedOut'])[status]
      FROM executions_visibility WHERE workflow_type_name = 'kitchenSink' ORDER BY 1) TO STDOUT WITH CSV" || failed "the workflows could not be read"
  } | gzip -9 > "$dir/workflows.csv.gz"
  ask fetch | tar -x -C "$dir" -f - || failed "the files could not be fetched"
  # Waited for, because deleting the Leases counts as writes to them.
  kubectl delete namespace "$ns" > /dev/null
  log "$name: done"
}

# A function, so that bash has read the whole script before the first run starts.
main() {
  local experiment configuration shards hosts rep d
  for experiment in $experiments; do
    for shards in $shard_counts; do
      for hosts in $host_counts; do
        for rep in $(seq "$repeat"); do
          # The configurations take turns, so that a change of the cluster over time meets all of them.
          for configuration in $configurations; do
            repetition "$experiment" "$configuration" "$shards" "$hosts" "$rep"
          done
        done
        describe
      done
    done
  done
}
main
exit
