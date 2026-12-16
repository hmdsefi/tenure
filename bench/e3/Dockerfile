# Builds benchsvc, prober and collect into one image. Build from the repository root, which is the
# context, because the bench module replaces the root and k8s modules with their directories:
#
#   docker build -f bench/e3/Dockerfile -t tenure-bench:dev .
FROM golang:1.26.0 AS build
COPY . /src
WORKDIR /src/bench
RUN GOWORK=off CGO_ENABLED=0 GOOS=linux \
    go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/benchsvc ./cmd/prober ./cmd/collect

FROM scratch
COPY --from=build /out/ /
USER 65532
