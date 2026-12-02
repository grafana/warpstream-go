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
ARG COVERAGE=0
ENV CGO_ENABLED=1 GOOS=linux GOARCH=amd64 ANTITHESIS_INSTRUMENT=github.com/grafana/warpstream-go/antithesis/wgo
RUN mkdir -p /symbols && cd antithesis/wgo && \
    if [ "$BUILDARCH" != "amd64" ]; then export CC=x86_64-linux-gnu-gcc; fi && \
    if [ "$COVERAGE" = "1" ]; then \
      ANTITHESIS_SKIP_COVERAGE=true go build -toolexec=antithesis-go-toolexec -o /out/agent ./agent; \
    else \
      go build -toolexec=antithesis-go-toolexec -o /out/agent ./agent && \
      test "$(go tool nm /out/agent | grep -c 'voidstarHandler).init_coverage')" -gt 0; \
    fi

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl jq procps && \
    rm -rf /var/lib/apt/lists/* && mkdir -p /control /coverage/driver /coverage/agent1 /coverage/agent2 /coverage/agent3 /coverage/agent4
COPY --from=build /out/agent /usr/local/bin/agent
COPY --from=build /symbols /symbols
CMD ["/usr/local/bin/agent"]
