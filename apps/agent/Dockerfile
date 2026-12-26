# Agent image (MVP-M1-A01). The build context is the repository root, where the one Go module lives:
#   docker build -f apps/agent/Dockerfile [--build-arg AGENT_VERSION=<v>] .
# Minimal and shell-less (ARCHITECTURE.md §36). No EXPOSE and no HEALTHCHECK: the agent has no
# inbound port, and its liveness is its NATS heartbeat (MVP_SCOPE.md §3.7, §6.1).

FROM golang:1.27.0-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY apps/agent apps/agent
COPY packages packages
ARG AGENT_VERSION=dev
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags "-s -w -X main.version=${AGENT_VERSION}" \
    -o /out/agent ./apps/agent/cmd/agent

# Pinned by digest; refreshing it is a deliberate edit (spec MVP-M1-A01 R12).
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/agent /agent
ENTRYPOINT ["/agent"]
# One version per build (spec L2-M4-I05 D6): the same build arg the ldflags above embed; dev outside the Makefile.
ARG AGENT_VERSION=dev
LABEL org.opencontainers.image.version="${AGENT_VERSION}"
