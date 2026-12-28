# Backend image (MVP-M1-B01). The build context is the repository root, where the one Go module lives:
#   docker build -f apps/backend/Dockerfile [--build-arg BACKEND_VERSION=<v>] .
# Minimal and shell-less (ARCHITECTURE.md §36). No HEALTHCHECK here: compose execs
# `/backend healthcheck`, which needs no shell or wget (spec MVP-M1-B01 D2).

FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY apps/backend apps/backend
COPY packages packages
# The issuer's identity state code, which it shares with hostctl, and the grants that code signs (spec L2-M5-B11).
COPY internal/identitystate internal/identitystate
COPY internal/natsgrants internal/natsgrants
# The manifest of the files that new hosts download, which hostctl writes and the backend reads.
COPY internal/installfiles internal/installfiles
ARG BACKEND_VERSION=dev
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags "-s -w -X main.version=${BACKEND_VERSION}" \
    -o /out/backend ./apps/backend/cmd/server
# The archiver ships in the same image (spec L1-M8-B25 D13); its compose service sets the command.
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags "-s -w -X main.version=${BACKEND_VERSION}" \
    -o /out/archiver ./apps/backend/cmd/archiver
# The metrics writer ships in the same image (spec L2-M1-B02 D16); its compose service sets the entrypoint.
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags "-s -w -X main.version=${BACKEND_VERSION}" \
    -o /out/metrics-writer ./apps/backend/cmd/metrics-writer
# The issuer ships in the same image (spec L2-M5-B11 D23); its compose service sets the entrypoint.
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags "-s -w -X main.version=${BACKEND_VERSION}" \
    -o /out/issuer ./apps/backend/cmd/issuer
# The MCP token store's mount point (spec L1-M7-B21 D11): copied below as an entry, so it keeps
# mode 0700 and takes the nonroot owner.
RUN mkdir -p -m 0700 /out/state/mcp-tokens

# Pinned by digest; refreshing it is a deliberate edit (spec MVP-M1-A01 R12).
FROM gcr.io/distroless/static-debian13:nonroot@sha256:e2e927ec666bae08560abb3c55d0659eceabb657f56b6782ab500a9fc7f555e3
COPY --from=build /out/backend /backend
COPY --from=build /out/archiver /archiver
COPY --from=build /out/metrics-writer /metrics-writer
COPY --from=build /out/issuer /issuer
# A new named volume mounted here takes this directory's owner and mode, so the shell-less
# nonroot backend can write it (moby populateVolume; spec L1-M7-B21 §7).
COPY --from=build --chown=65532:65532 /out/state/ /var/lib/backend/
EXPOSE 8080
ENTRYPOINT ["/backend"]
# One version per build (spec L2-M4-I05 D6): the same build arg the four ldflags above embed; dev outside the Makefile.
ARG BACKEND_VERSION=dev
LABEL org.opencontainers.image.version="${BACKEND_VERSION}"
