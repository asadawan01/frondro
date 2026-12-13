#!/bin/sh
# gen-proto.sh - wraps `buf generate` (MVP-M1-P01; three generated roots since L2-M3-P02).
# Usage: gen-proto.sh [--check [ROOT]]
#
# buf.gen.yaml writes three generated roots, each committed (L2-M3-P02 D19):
#   packages/generated-proto          Go: protoc-gen-go through `go run` (go.mod)
#   apps/sre-agent/src/observability  sre/v1 Python: grpcio-tools' compiler and mypy-protobuf (apps/sre-agent/uv.lock)
#   apps/web/src/gen                  sre/v1 TypeScript: protoc-gen-es (apps/web/pnpm-lock.yaml)
# buf.gen.yaml runs `uv` and `node` from PATH. Both, an in-sync apps/sre-agent/.venv (`make python-deps`) and
# apps/web/node_modules (`make web-deps`) are checked first and never installed (L2-M3-P02 D22).
#
#   (no arguments)  generate into a temp dir and, only when that succeeds, replace each generated root with
#                   its fresh copy: stubs of deleted protos disappear, and a failed run leaves the tree
#                   intact (L2-M3-P02 D12; buf's `clean` would delete apps/sre-agent/src)
#   --check [ROOT]  generate into a temp dir and `diff -r -x __pycache__` each generated root against
#                   ROOT/<root> (default ROOT .). Never touches git, never writes the tree (MVP-M1-P01 D2).
#
# Exit: 0 ok / fresh - 1 stale or hand-edited - 2 a tool or tree missing, generation failed, bad arguments.
# BUF (environment) names the buf binary; `make` passes its BUF seam through.
# gen-proto.ps1 is the PowerShell sibling with identical verdicts (MVP-M1-P01 D12).
set -eu
cd "$(dirname "$0")/.."

roots="packages/generated-proto apps/sre-agent/src/observability apps/web/src/gen"
usage="usage: gen-proto.sh [--check [ROOT]]"

buf="${BUF:-buf}"
if ! command -v "$buf" >/dev/null 2>&1; then
	echo "gen-proto: $buf not found on PATH (install: go install github.com/bufbuild/buf/cmd/buf@v1.73.0)" >&2
	exit 2
fi

case "${1:-}" in
"")
	if [ "$#" -gt 1 ]; then
		echo "$usage" >&2
		exit 2
	fi
	;;
--check)
	if [ "$#" -gt 2 ]; then
		echo "$usage" >&2
		exit 2
	fi
	;;
*)
	echo "$usage" >&2
	exit 2
	;;
esac

if ! command -v uv >/dev/null 2>&1; then
	echo "gen-proto: uv not found on PATH - the Python generators run through it (install uv 0.10.8)" >&2
	exit 2
fi
# Before any `uv run`: with no .venv, `uv run --no-sync` would create an empty one in the tree.
if [ ! -d apps/sre-agent/.venv ]; then
	echo "gen-proto: apps/sre-agent/.venv is missing - run 'make python-deps' first" >&2
	exit 2
fi
if ! uv --directory apps/sre-agent sync --locked --offline --check >/dev/null 2>&1; then
	echo "gen-proto: apps/sre-agent/uv.lock or .venv is stale - run 'uv lock' there if pyproject.toml changed, then 'make python-deps'" >&2
	exit 2
fi
if ! command -v node >/dev/null 2>&1; then
	echo "gen-proto: node not found on PATH - protoc-gen-es runs on it (install Node >= 22)" >&2
	exit 2
fi
if [ ! -d apps/web/node_modules/@bufbuild/protoc-gen-es ]; then
	echo "gen-proto: apps/web/node_modules/@bufbuild/protoc-gen-es is missing - run 'make web-deps' first" >&2
	exit 2
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

if [ "$#" -eq 0 ]; then
	echo "==> $buf generate -o <tmp>; replace the generated roots"
	"$buf" generate -o "$tmp" || exit 2
	for r in $roots; do
		if [ ! -d "$tmp/$r" ]; then
			echo "gen-proto: buf generate wrote no $r" >&2
			exit 2
		fi
	done
	for r in $roots; do
		if ! { rm -rf "$r" && mkdir -p "$(dirname "$r")" && cp -R "$tmp/$r" "$r"; }; then
			echo "gen-proto: could not replace $r" >&2
			exit 2
		fi
	done
	exit 0
fi

root="${2:-.}"
echo "==> $buf generate -o <tmp>; diff -r -x __pycache__ <tmp>/<root> $root/<root> for each generated root"
"$buf" generate -o "$tmp" || exit 2
stale=0
for r in $roots; do
	# Every root is compared, so one run reports all drift; a missing side is drift too.
	if ! diff -r -x __pycache__ "$tmp/$r" "$root/$r"; then
		stale=1
	fi
done
if [ "$stale" -ne 0 ]; then
	echo "gen-proto: generated code in $root is stale or hand-edited - run 'make proto' and commit the result" >&2
	exit 1
fi
echo "gen-proto: generated code in $root is fresh"
