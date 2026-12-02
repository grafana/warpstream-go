# syntax=docker/dockerfile:1
# Build context: the repository root.
FROM --platform=$BUILDPLATFORM golang:1-trixie AS build
ARG BUILDARCH
RUN if [ "$BUILDARCH" != "amd64" ]; then \
      apt-get update && apt-get install -y --no-install-recommends gcc-x86-64-linux-gnu libc6-dev-amd64-cross && \
      rm -rf /var/lib/apt/lists/*; \
    fi
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@v0.9.0
WORKDIR /src
COPY go.mod go.sum ./
COPY antithesis/wgo/go.mod antithesis/wgo/go.sum antithesis/wgo/
RUN cd antithesis/wgo && go mod download
COPY pkg/wgo pkg/wgo
COPY antithesis/wgo antithesis/wgo
# COVERAGE=1 builds for the local loop: Go coverage instead of Antithesis coverage.
ARG COVERAGE=0
ENV CGO_ENABLED=1 GOOS=linux GOARCH=amd64 ANTITHESIS_INSTRUMENT=github.com/grafana/warpstream-go
RUN mkdir -p /symbols && cd antithesis/wgo && \
    if [ "$BUILDARCH" != "amd64" ]; then export CC=x86_64-linux-gnu-gcc; fi && \
    if [ "$COVERAGE" = "1" ]; then \
      ANTITHESIS_SKIP_COVERAGE=true go build -toolexec=antithesis-go-toolexec -cover -covermode=atomic \
        -coverpkg=github.com/grafana/warpstream-go/... -o /out/driver ./driver; \
    else \
      go build -toolexec=antithesis-go-toolexec -o /out/driver ./driver && \
      test "$(go tool nm /out/driver | grep -c 'voidstarHandler).init_coverage')" -gt 0; \
    fi

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl jq procps && \
    rm -rf /var/lib/apt/lists/* && mkdir -p /control /coverage/driver /coverage/agent1 /coverage/agent2 /coverage/agent3 /coverage/agent4
COPY --from=build /out/driver /usr/local/bin/driver
COPY --from=build /symbols /symbols
COPY antithesis/wgo/driver/first_start_workload antithesis/wgo/driver/serial_driver_wait /opt/antithesis/test/v1/main/
RUN chmod 755 /opt/antithesis/test/v1/main/*
CMD ["/usr/local/bin/driver"]
