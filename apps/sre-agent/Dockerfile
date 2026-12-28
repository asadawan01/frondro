# SRE agent image (L2-M3-I02; L2_SCOPE.md §3.1.7). The build context is apps/sre-agent alone, never the
# repository root (apps/sre-agent/.dockerignore):
#   docker build -f apps/sre-agent/Dockerfile [--build-arg SRE_AGENT_VERSION=<v>] apps/sre-agent
# Multi-stage: uv builds the locked, non-editable environment; the runtime copies only that environment.
# Both stages are one base pinned by digest, so the environment's interpreter link resolves. No Google
# distroless image carries Python 3.12, so the runtime is the slim image (spec L2-M3-I02 D14); compose runs
# it as uid 65532 with a read-only root. No HEALTHCHECK here: compose execs `sre-agent health` (D15, D27).

# Pinned by digest; refreshing it is a deliberate edit (spec MVP-M1-A01 R12).
ARG PYTHON_IMAGE=python:3.12.16-slim-trixie@sha256:191083cdf6c7bda8c76158983163ead5d5cf7b77cf3033e805bb0f5296f51b4b

# uv exactly as pyproject.toml's required-version pins it (D18).
FROM ghcr.io/astral-sh/uv:0.13.15@sha256:9e1afff0fa28872489c48436636abdb8b81f1a7cb4ad2052e73cb28b834f0027 AS uv

FROM ${PYTHON_IMAGE} AS build
COPY --from=uv /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN uv sync --locked --no-dev --no-editable

FROM ${PYTHON_IMAGE}
# A new named volume mounted here takes this directory's owner and mode (spec L1-M7-B21 D11).
RUN install -d -o 65532 -g 65532 -m 0700 /var/lib/sre-agent
COPY --from=build /app/.venv /app/.venv
# The YAML configuration the agent loads at start (spec L2-M3-S01 D5); root-owned and read-only to uid 65532.
COPY config /app/config
ENV PATH=/app/.venv/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER 65532:65532
ENTRYPOINT ["/app/.venv/bin/sre-agent"]
CMD ["serve"]
# One version per build (spec L2-M4-I05 D6): the image label only. Declared after this stage's RUN, so a new
# version never reruns it.
ARG SRE_AGENT_VERSION=dev
LABEL org.opencontainers.image.version="${SRE_AGENT_VERSION}"
