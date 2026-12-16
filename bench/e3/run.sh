#!/usr/bin/env bash
# Runs one experiment of environment E3, benchsvc on Kubernetes, five times, and adds the raw
# files to a result set:
#
#   bench/e3/run.sh <experiment> <result set>
#
# <experiment> is steady, deploy-slots, deploy-ids, deploy-statefulset, crash-slots, crash-ids,
# scale-up, scale-down, or all for each of them in turn. <result set> is a directory named
# <YYYY-MM-DD>-e3-<label>; several experiments go into one set. Afterwards
#
#   GOWORK=off go -C bench run ./cmd/benchreport <result set>
#
# summarizes it. Each repetition gets a namespace of its own, tenure-e3-<experiment>-<n>, which
# is deleted at the end. Needs kubectl, jq and Go.
#
# Before the first run, build the image, make it available to the nodes, and label the nodes: one
# tenure-bench=driver, for prober and collect, and at least three others tenure-bench=service. On
# kind, where the numbers are no results because all nodes share one machine:
#
#   kind create cluster --config bench/e3/kind.yaml
#   docker build -f bench/e3/Dockerfile -t tenure-bench:dev .
#   kind load docker-image tenure-bench:dev --name tenure-e3
#
# The user needs to read /metrics of the API server, and to create namespaces, roles and
# workloads. Environment variables:
#
#   IMAGE     the image (tenure-bench:dev)
#   CLUSTER   what the cluster is, for env.json (the name of kubectl's context)
#   CNI       the cluster's network plugin, for env.json (guessed from its DaemonSets)
#   TRIAL     why the numbers are no results, if so; the summary opens with it
#   SHARDS    shards of the space (64)
#   REPLICAS  size of the group (3); scale-up adds one replica to it, and scale-down removes one
#             from one more
#   REPEAT    repetitions (5); benchreport accepts only sets with 5
#   IDLE      seconds of the window that measures the cluster's other writes to Leases (30)
set -euo pipefail

usage() { sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p;}' "$0" >&2; exit 2; }
[ $# -eq 2 ] || usage
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$2"
set_dir=$(cd "$2" && pwd)
image=${IMAGE:-tenure-bench:dev}
shards=${SHARDS:-64}
size=${REPLICAS:-3}
repeat=${REPEAT:-5}
idle=${IDLE:-30}
experiments='steady deploy-slots deploy-ids deploy-statefulset crash-slots crash-ids scale-up scale-down'
[[ $(basename "$set_dir") =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}-e3-[a-z0-9-]+$ ]] || { echo "run.sh: $2: name must be <YYYY-MM-DD>-e3-<label>" >&2; exit 2; }
if [ "$1" != all ]; then
  case " $experiments " in *" $1 "*) experiments=$1 ;; *) usage ;; esac
fi

bench_dir=$(cd "$here/.." && pwd)
# shellcheck source=../cluster.sh
. "$bench_dir/cluster.sh"
check_nodes

# describe writes env.json.
describe() {
  write_env -set 'probe_interval=100ms' \
    -command "IMAGE=$image SHARDS=$shards REPLICAS=$size IDLE=$idle bench/e3/run.sh <experiment> $(basename "$set_dir"), for each experiment of this set" \
    -command "/benchsvc -shards $shards -slots <0 or the number of replicas> -crash=<true in crash-*> # in each pod; its Kubernetes client has QPS 50 and burst 100"
}

# repetition runs experiment $1 for the $2-th time.
repetition() {
  local experiment=$1 rep=$2 ns="tenure-e3-$1-$2" dir="$set_dir/$1/$2"
  local slots=0 replicas=$size manifest=deployment workload='' crash=false code
  case $experiment in deploy-slots | crash-slots | steady) slots=$size ;; esac
  case $experiment in deploy-statefulset) manifest=statefulset ;; scale-down) replicas=$((size + 1)) ;; esac
  case $experiment in crash-*) crash=true ;; esac
  case $experiment in deploy-* | scale-*) workload="$manifest/benchsvc" ;; esac
  [ ! -e "$dir/run.json" ] || { log "$experiment $rep: already there"; return; }
  log "$experiment $rep: start"
  local k="kubectl -n $ns"
  fill() {
    sed -e "s|__IMAGE__|$image|; s|__SHARDS__|$shards|g; s|__SLOTS__|$slots|g; s|__REPLICAS__|$replicas|g" \
      -e "s|__CRASH__|$crash|; s|__EXPERIMENT__|$experiment|; s|__REPETITION__|$rep|; s|__WORKLOAD__|$workload|" "$here/manifests/$1.yaml"
  }
  ask() { $k exec driver -c collect -- /collect "$@"; }
  sample_api() {
    local at n
    at=$(ask now) && n=$(lease_writes) || failed "the API server's count of writes could not be read"
    echo "$at,$1,$2,$n" >> "$dir/apiserver.csv"
  }
  failed() {
    log "$experiment $rep: failed: $1; namespace $ns is left for a look"
    $k get pods -o wide >&2 || true
    $k logs driver -c collect --tail 20 >&2 || true
    $k logs driver -c prober --tail 20 >&2 || true
    rm -rf "$dir"
    exit 1
  }

  kubectl delete namespace "$ns" --ignore-not-found > /dev/null # left by a run that failed
  kubectl create namespace "$ns" > /dev/null
  rm -rf "$dir"
  mkdir -p "$dir"
  echo 'unix_nano,window,edge,count' > "$dir/apiserver.csv"
  { fill rbac; echo ---; fill $manifest; echo ---; fill driver; } | $k apply -f - > /dev/null
  $k wait --for=condition=Ready pod/driver --timeout 120s > /dev/null || failed "the driver pod did not start"
  $k rollout status daemonset/image --timeout 300s > /dev/null || failed "the image could not be pulled on every node"

  # The group has no pod yet: the writes to Leases are the cluster's own.
  sample_api idle start
  sleep "$idle"
  sample_api idle end

  $k scale "$manifest/benchsvc" --replicas "$replicas" > /dev/null
  ask wait converged || failed "the group did not converge"
  sample_api run start
  local victim=''
  case $experiment in crash-*) victim=$($k get pods -l app=benchsvc -o name | sort | head -n 1) ;; esac
  # collect takes the time at which it sees the change, and the time of the trigger when there is none.
  ask trigger > /dev/null
  case $experiment in
    steady) ;;
    deploy-*) $k rollout restart "$manifest/benchsvc" > /dev/null ;;
    crash-*) $k delete "$victim" --grace-period 0 --force --wait=false > /dev/null 2>&1 ;;
    scale-up) $k scale "$manifest/benchsvc" --replicas "$((replicas + 1))" > /dev/null ;;
    scale-down) $k scale "$manifest/benchsvc" --replicas "$((replicas - 1))" > /dev/null ;;
  esac
  ask wait ended || failed "the run did not end"
  sample_api run end
  ask wait -timeout 60s done || failed "collect did not write its files"
  for _ in $(seq 30); do
    code=$($k get pod driver -o jsonpath='{.status.containerStatuses[?(@.name=="prober")].state.terminated.exitCode}')
    [ -z "$code" ] || break
    sleep 1
  done
  [ "$code" = 0 ] || failed "prober did not end"
  ask fetch | tar -x -C "$dir" -f - || failed "the files could not be fetched"
  # Waited for, because deleting the Leases counts as writes to them.
  kubectl delete namespace "$ns" > /dev/null
  log "$experiment $rep: done"
}

# A function, so that bash has read the whole script before the first run starts.
main() {
  for experiment in $experiments; do
    for rep in $(seq "$repeat"); do
      repetition "$experiment" "$rep"
    done
    describe
  done
}
main
exit
