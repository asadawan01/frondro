#!/usr/bin/env bash
# host-lifecycle.sh: a remote host's whole life in containers (`make host-drill`): enroll with the pasted
# command, stream logs, upgrade, rotate and finish, remove, a make up that changes the grants, clean up.
#
# It prepares three images under a name of its own, runs TestContainerHost
# (apps/backend/internal/api/containerhost_test.go) on them, and removes them. The test starts a privileged
# container on a Docker network without a way out. It publishes no port, touches neither the central stack nor
# its state directory, and reads no .env.
#
# HOST_DRILL_IMAGES names the repository of the three images; unset, it is frondro-host-drill-<8 random hex digits>.
#
# Exit 0 = the drill passed; 1 = it failed; 2 = it could not start, which says nothing about the product.
# If it is killed, containers, networks and volumes may stay. Their names start with frondro-drill-.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

blocked() { echo "host-drill: could not start: $1" >&2; exit 2; }

for tool in docker go; do
  command -v "$tool" >/dev/null 2>&1 || blocked "$tool is not installed"
done
platform=$(docker version -f '{{.Server.Os}}/{{.Server.Arch}}' 2>/dev/null | tr -d '\r') || blocked "the Docker engine does not answer"
[ "$platform" = linux/amd64 ] || blocked "the Docker engine is $platform; the drill needs linux/amd64"

random=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \r\n')
repo=${HOST_DRILL_IMAGES-frondro-host-drill-$random}
[[ $repo =~ ^frondro-[a-z0-9-]+$ ]] || blocked "HOST_DRILL_IMAGES must match ^frondro-[a-z0-9-]+\$"
for tag in a b host; do
  ! docker image inspect "$repo:$tag" >/dev/null 2>&1 || blocked "the image $repo:$tag exists already; the drill would replace it"
done

made=()
finish() {
  code=$?
  trap - EXIT
  trap '' HUP INT TERM
  cleaned="its images are removed"
  for image in ${made[@]+"${made[@]}"}; do
    docker image rm "$image" >/dev/null 2>&1 || true
    if docker image inspect "$image" >/dev/null 2>&1; then cleaned="THE IMAGE $image IS STILL THERE"; fi
  done
  case "$code" in
    0) echo "host-drill: passed" ;;
    2) ;;
    *) code=1; echo "host-drill: FAILED" >&2 ;;
  esac
  echo "host-drill: $cleaned; Docker's build cache stays, for the next run"
  exit "$code"
}
trap finish EXIT
trap 'exit 1' HUP INT TERM

if ! docker image inspect alpine:3 >/dev/null 2>&1; then
  echo "==> pulling alpine:3"
  docker pull -q alpine:3 || blocked "alpine:3 could not be pulled"
  made+=(alpine:3)
fi
for v in a b; do
  echo "==> building the agent image $repo:$v"
  made+=("$repo:$v")
  docker build -q -f apps/agent/Dockerfile --build-arg "AGENT_VERSION=v0.0.0-$v" -t "$repo:$v" . || blocked "the agent image did not build"
done
echo "==> building the server image $repo:host"
made+=("$repo:host")
printf 'FROM docker:29.10.2-dind\nRUN apk add --no-cache curl\n' | docker build -q -t "$repo:host" - || blocked "the server image did not build"

echo "==> TestContainerHost"
go test -tags=containerhost -count=1 -v -timeout 40m -run '^TestContainerHost$' ./apps/backend/internal/api/ -args "-images=$repo"
