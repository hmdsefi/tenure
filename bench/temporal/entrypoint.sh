#!/bin/sh
# Runs temporal-server with the arguments given. With BENCH_CRASH=true, SIGTERM kills the server at
# once with SIGKILL, as the death of its node would: Kubernetes sends SIGTERM first even when a
# pod is deleted without a grace period, and the server would begin to hand over.
if [ "${BENCH_CRASH:-false}" != true ]; then
  exec temporal-server "$@"
fi
temporal-server "$@" &
server=$!
trap 'kill -KILL "$server"; exit 137' TERM INT
wait "$server"
