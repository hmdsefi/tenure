# Builds an instrumented temporal-server and the PostgreSQL schema tool into one image. build.sh
# runs it with the Temporal checkout, at the commit to measure, as the build context "temporal"
# and this directory as the main one:
#
#   GO_VERSION  the Go version Temporal's go.mod names
#   PATCHES     the patches of the configuration, applied in order
ARG GO_VERSION=1.27.3
FROM golang:${GO_VERSION} AS build
ARG PATCHES
COPY --from=temporal . /src
COPY *.patch /patches/
WORKDIR /src
RUN for p in $PATCHES; do git apply --verbose "/patches/$p" || exit 1; done
RUN GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 \
    go build -tags disable_grpc_modules -trimpath -ldflags="-s -w" -o /out/ ./cmd/server ./cmd/tools/sql

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /out/server /usr/local/bin/temporal-server
COPY --from=build /out/sql /usr/local/bin/temporal-sql-tool
COPY --from=build /src/schema/postgresql /etc/temporal/schema/postgresql
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
WORKDIR /etc/temporal
ENTRYPOINT ["entrypoint.sh"]
