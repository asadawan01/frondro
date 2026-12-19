# Dashboard image (MVP-M4-W12). The build context is apps/web, never the repository root, so the
# root .env cannot enter it; apps/web/.dockerignore keeps .env*, node_modules and .next out:
#   docker build -f apps/web/Dockerfile [--build-arg WEB_VERSION=<v>] apps/web
# A production `next build` with standalone output, run by a minimal, shell-less, non-root runtime
# (ARCHITECTURE.md §36 image bullets). No HEALTHCHECK here: compose execs the image's own node
# against /login, which needs no shell or wget (spec MVP-M4-W12 D11).

FROM node:24.15.0-trixie-slim AS build
ENV NEXT_TELEMETRY_DISABLED=1
# pnpm exactly as the host pins it — never corepack or "packageManager" (D-41).
RUN npm install -g pnpm@12.3.4
WORKDIR /app
# pnpm-workspace.yaml carries the allowBuilds list; without it install exits ERR_PNPM_IGNORED_BUILDS (D-41).
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile
COPY . .
# Inlined into the browser bundle by next build, so fixed per image; only the exact value "on"
# enables the roadmap surfaces (MVP_SCOPE.md §4.1, src/lib/roadmap.ts). Declared after install
# so flipping it reruns only the build (spec D23).
ARG NEXT_PUBLIC_ROADMAP_UI=off
RUN pnpm run build

# Pinned by digest; refreshing it is a deliberate edit (spec MVP-M1-A01 R12). Entrypoint /nodejs/bin/node, uid 65532.
FROM gcr.io/distroless/nodejs24-debian13:nonroot@sha256:bb6b03d81066993293a10feda7250e8e1cc034035fe9b61cfceededa7c8bf04d
WORKDIR /app
# server.js binds HOSTNAME; Docker would set it to the container id and the loopback probe would never pass (D12).
ENV NODE_ENV=production PORT=3000 HOSTNAME=0.0.0.0 NEXT_TELEMETRY_DISABLED=1
COPY --from=build --chown=65532:65532 /app/.next/standalone ./
COPY --from=build --chown=65532:65532 /app/.next/static ./.next/static
EXPOSE 3000
CMD ["server.js"]
# One version per build (spec L2-M4-I05 D6, D8): the image label only. Declared in this stage alone, so it never
# reaches next build or the browser bundle and a new version keeps the build stage's cache.
ARG WEB_VERSION=dev
LABEL org.opencontainers.image.version="${WEB_VERSION}"
