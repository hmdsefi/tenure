# Shell functions that bench/e3/run.sh and bench/temporal/run.sh share. Sourced, not run. The
# caller sets set_dir, the directory of the result set, and bench_dir, the bench module.

log() { echo "$(date +%H:%M:%S) $*" >&2; }
die() { log "$*"; exit 1; }

# check_nodes fails unless nodes are labelled for prober and collect, and for the service measured.
check_nodes() {
  [ "$(kubectl get nodes -l tenure-bench=driver -o name | wc -l)" -ge 1 ] || die "label a node tenure-bench=driver"
  [ "$(kubectl get nodes -l tenure-bench=service -o name | wc -l)" -ge 1 ] || die "label nodes tenure-bench=service"
}

# api_servers prints the number of API servers.
api_servers() {
  kubectl -n default get endpointslices -l kubernetes.io/service-name=kubernetes -o json | jq '[.items[].endpoints[]?.addresses[]] | unique | length'
}

# lease_writes prints the number of requests that wrote Leases, of every client, summed over the
# API servers. Each API server reports only its own requests, and a request for /metrics reaches any
# one of them, so it asks until every server has answered; their start times tell them apart. It
# fails when a request fails or a server never answers.
lease_writes() {
  local want counts='' one
  want=$(api_servers) && [ "$want" -ge 1 ] || return 1
  for _ in $(seq $((want * 20))); do
    one=$(kubectl get --raw /metrics | awk '
      /^process_start_time_seconds / { server = $2 }
      /^apiserver_request_total\{/ { seen = 1 }
      /^apiserver_request_total\{/ && /[{,]resource="leases"/ && /[{,]verb="(POST|PUT|PATCH|APPLY|DELETE)"/ { n += $NF }
      END { if (!seen || server == "") exit 1; printf "%s %d\n", server, n }') || return 1
    # The first answer of each server counts.
    counts=$(printf '%s\n%s\n' "$counts" "$one" | awk 'NF && !known[$1]++')
    if [ "$(echo "$counts" | wc -l)" -ge "$want" ]; then
      echo "$counts" | awk '{ n += $2 } END { printf "%d\n", n }'
      return
    fi
  done
  log "only $(echo "$counts" | wc -l) of $want API servers answered a request for /metrics"
  return 1
}

# write_env <benchenv arguments>... describes the cluster in env.json of the result set, with the
# clock offsets of the runs in it, and adds the arguments.
write_env() {
  local cni=${CNI:-} offsets nodes
  [ -n "$cni" ] || cni=$(kubectl get daemonsets -A -o json | jq -r '[.items[].metadata.name | select(test("cni|net|calico|cilium|flannel|weave"; "i"))] | join(", ")')
  nodes=$(kubectl get nodes -o json | jq -c '[.items[] | {name: .metadata.name, use: (.metadata.labels["tenure-bench"] // "none"),
    type: (.metadata.labels["node.kubernetes.io/instance-type"] // "unknown"), cpu: .status.capacity.cpu, memory: .status.capacity.memory,
    arch: .status.nodeInfo.architecture, os: .status.nodeInfo.osImage, kernel: .status.nodeInfo.kernelVersion, kubelet: .status.nodeInfo.kubeletVersion}]')
  offsets=$(find "$set_dir" -name run.json -exec cat {} + | jq -sc '
    def us: capture("^(?<v>-?[0-9.]+)(?<u>ns|µs|ms|s)$") | (.v | tonumber | fabs) * {"ns": 0.001, "µs": 1, "ms": 1000, "s": 1000000}[.u];
    [.[].clocks[]?] | group_by(.node) | map({key: .[0].node, value: {
      largest_offset_us: ([.[].offset | us] | max), largest_rtt_us: ([.[].rtt | us] | max)}}) | from_entries')
  set -- "$@" -set "kubernetes_version=$(kubectl version -o json | jq -r .serverVersion.gitVersion)" -set "api_servers=$(api_servers)" \
    -set "cluster=${CLUSTER:-$(kubectl config current-context)}" -set "cni=${cni:-unknown}" -set "nodes=$nodes" -set "clock_offsets=$offsets" \
    -set "clock_offset_method=collect asks a pod of each node for its clock 20 times at the start and the end of a run and keeps the answer with the shortest round trip; the offset is that clock minus the middle of the request on collect's clock"
  [ -z "${TRIAL:-}" ] || set -- "$@" -set "trial=$TRIAL"
  (cd "$bench_dir" && GOWORK=off go run ./cmd/benchenv "$@" "$set_dir")
}
