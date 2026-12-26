frondro_install() {
  # A copy that is cut off anywhere runs nothing: the last line alone calls this function, with one fixed word.
  [ "${1-}" = complete ] || exit 1

  # Installs, rotates or upgrades the frondro agent on this machine. The dashboard shows the lines to paste;
  # they download this script from the central host, checked by its public key. Central fills in the values
  # that stand between @ signs. Plain POSIX sh: it runs in dash, BusyBox sh and bash.
  #
  #   H  this machine's host id          always
  #   T  a one-time token                to add a host, or to give it a new identity
  #   L  how far back logs are archived  for a new host only: hours, as 720h, or 0 for everything
  #
  # Until the agent is replaced, a failure leaves the machine as it was. sh reads this script from standard
  # input, so every program gets </dev/null, except the enroll step, whose input is the token.
  set -eu
  umask 077
  export LC_ALL=C
  unset token host limit # an exported variable of the same name would stay exported
  token=${T-}; host=${H-}; limit=${L-}
  # No program that runs from here on inherits the token. The other names would win over the unit's own.
  unset T H L HOST_ID DOCKER_SOCKET_GID COMPOSE_FILE COMPOSE_PROJECT_NAME COMPOSE_PROFILES COMPOSE_ENV_FILES
  base='@BASE@'
  pin='@PIN@'
  version='@VERSION@'
  image_sum='@IMAGE_SHA256@'
  unit_sum='@UNIT_SHA256@'
  image=docker-observability-agent
  nl='
'

  say() { printf 'install: %s\n' "$1"; }
  fail() { printf 'install: %s\n' "$1" >&2; exit 1; }

  # undo runs on every exit. Until the agent is replaced it takes back what this run did.
  work=''; tagged=''; loading=''; staged=''; made=''; replaced=''
  undo() {
    code=$?
    trap - EXIT
    trap '' HUP INT TERM
    set +e
    if [ -z "$replaced" ]; then
      if [ -n "$loading" ]; then
        # The name goes first: moving it back would leave the new image behind without a name.
        docker image rm "$image" >/dev/null 2>&1 </dev/null
        [ -z "$tagged" ] || docker tag "$image:before-install" "$image" </dev/null
      fi
      [ -z "$staged" ] || rm -f "$staged"
      [ -z "$made" ] || rmdir "$dir" 2>/dev/null
    fi
    [ -z "$tagged" ] || docker image rm "$image:before-install" >/dev/null 2>&1 </dev/null
    [ -z "$work" ] || rm -rf "$work"
    [ "$code" -eq 0 ] || exit 1
    exit 0
  }
  trap undo EXIT
  trap 'exit 1' HUP INT TERM

  # value_of KEY FILE prints KEY's values in an env file, one on each line, without quotes and comments.
  value_of() {
    tr -d '\r' <"$2" |
      sed -n "s/^[[:space:]]*\(export[[:space:]][[:space:]]*\)\{0,1\}$1[[:space:]]*=[[:space:]]*//p" |
      sed -e 's/^"\([^"]*\)".*$/\1/' -e t -e "s/^'\([^']*\)'.*\$/\1/" -e t -e 's/[[:space:]]#.*$//' -e 's/[[:space:]]*$//'
  }
  image_id() { docker image inspect -f '{{.Id}}' "$1" 2>/dev/null </dev/null; }
  connected() { docker logs "$1" 2>&1 </dev/null | grep -q 'nats connected'; }

  # 1. The values of the pasted lines.
  case "$host" in
    ''|*[!A-Za-z0-9_-]*) fail 'the line H= holds no host id. Copy all lines from the dashboard again' ;;
  esac
  [ "${#host}" -le 64 ] || fail 'the line H= holds no host id: it is longer than 64 characters. Copy all lines from the dashboard again'
  case "$token" in
    ''|obs_enroll_*) ;;
    *) fail 'the line T= holds no token. Copy all lines from the dashboard again' ;;
  esac
  case "${token#obs_enroll_}" in
    *[!A-Za-z0-9_-]*) fail 'the line T= holds no complete token. Copy all lines from the dashboard again' ;;
  esac
  hours=${limit%h}
  case "$limit" in
    '') limit=720h ;;
    0) ;;
    *h)
      case "$hours" in
        ''|0*|*[!0-9]*|???????*) hours=876001 ;;
      esac
      [ "$hours" -le 876000 ] || fail 'the line L= must be 0, or whole hours from 1h to 876000h, such as 720h for 30 days' ;;
    *) fail 'the line L= must be 0, or whole hours from 1h to 876000h, such as 720h for 30 days' ;;
  esac

  # 2. The machine.
  for tool in docker curl sha256sum stat mktemp sed; do
    command -v "$tool" >/dev/null 2>&1 || fail "$tool is not installed"
  done
  platform=$(docker version -f '{{.Server.Os}}/{{.Server.Arch}}' 2>/dev/null </dev/null) ||
    fail 'cannot use Docker: start it, or run this as root (sudo -i) or as a member of the docker group'
  [ "$platform" = linux/amd64 ] || fail "this machine is $platform; the agent image is for linux/amd64 only"
  docker compose version >/dev/null 2>&1 </dev/null || fail 'the Docker Compose plugin is not installed'
  gid=$(stat -L -c %g /var/run/docker.sock 2>/dev/null </dev/null) || fail "Docker's socket is not at /var/run/docker.sock"
  [ -n "${HOME-}" ] && [ -d "$HOME" ] || fail 'HOME names no directory'

  # 3. Not the central host itself.
  central=$(docker ps -aq --filter label=com.docker.compose.project=docker-observability \
    --filter label=com.docker.compose.service=backend </dev/null) || fail 'cannot list the containers'
  [ -z "$central" ] || fail 'this machine runs the central stack, which has its own agent; make up upgrades it'

  # 4. The installed agent, and with it the host's directory.
  container=$(docker ps -aq --filter label=com.docker.compose.project=obs-agent --filter label=com.docker.compose.service=agent \
    --filter label=com.docker.compose.oneoff=False </dev/null) || fail 'cannot list the containers'
  # shellcheck disable=SC2086 # one word for each container
  set -- $container
  if [ "$#" -gt 1 ]; then
    names=$(docker inspect -f '{{.Name}}' "$@" </dev/null | tr '\n' ' ') || names="$* "
    fail "there is more than one agent on this machine: ${names% }. Remove the one that is not wanted (docker rm -f <name>)"
  fi
  dir=$HOME/$host
  if [ -n "$container" ]; then
    dir=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' "$container" </dev/null) ||
      fail 'cannot read where the installed agent was started'
    [ -n "$dir" ] || fail "the installed agent does not say where it was started. If it is no longer wanted, run: docker rm -f $container"
  fi
  case "$dir" in
    *,*|*\"*|*\'*|*"$nl"*) fail "the path $dir holds a comma, a quote or a line break, which Docker cannot use here" ;;
  esac
  if [ -d "$dir" ] && ! { [ -w "$dir" ] && [ -x "$dir" ]; }; then
    fail "this user cannot write $dir; run this as its owner or as root"
  fi

  # 5. The same host as before, and whether the image that runs now has ever connected here.
  old=''; good=''; new_host=''
  if [ -e "$dir/agent.env" ]; then
    [ -r "$dir/agent.env" ] || fail "this user cannot read $dir/agent.env; run this as its owner or as root"
    installed=$(value_of HOST_ID "$dir/agent.env")
    case "$installed" in
      "$host") ;;
      ''|*[!A-Za-z0-9_-]*) fail "$dir/agent.env has no usable HOST_ID; correct it first" ;;
      *) fail "this machine already runs host $installed, and the command is for host $host" ;;
    esac
    if [ -n "$container" ]; then
      old=$(docker inspect -f '{{.Image}}' "$container" </dev/null) || fail 'cannot read which image the installed agent runs'
      if [ ! -e "$dir/.install-unconfirmed" ] || connected "$container"; then good=yes; fi
    fi
  elif [ -n "$container" ]; then
    fail "the installed agent was started in $dir, which has no agent.env. If that agent is no longer wanted, run: docker rm -f $container"
  else
    # 6. A new host, or nothing to upgrade.
    [ -n "$token" ] || fail 'no agent is installed here. To add this machine, paste the command from Add Host'
    new_host=yes
    if [ -e "$dir" ] || [ -L "$dir" ]; then
      [ -d "$dir" ] && [ -z "$(ls -A "$dir")" ] || fail "$dir exists and is not empty"
    else
      [ -w "$HOME" ] || fail "this user cannot write $HOME; run this as its owner or as root"
    fi
  fi

  # 7. The downloads, each checked.
  work=$(mktemp -d "$HOME/agent-install.XXXXXX" </dev/null) || fail "this user cannot write $HOME"
  get() { # FILE CHECKSUM
    curl -fsSk --pinnedpubkey "$pin" --connect-timeout 10 --max-time 900 --retry 8 --retry-max-time 300 \
      -o "$work/$1" "$base/install/$1" </dev/null || fail "could not download $1 (curl exit $?)"
    sum=$(sha256sum <"$work/$1" | cut -c1-64)
    [ "$sum" = "$2" ] ||
      fail "$1 does not match its checksum: the download is damaged, or central has new files. Paste the command again"
  }
  get docker-compose.yml "$unit_sum"
  say "downloading the agent image $version"
  get agent-image.tar "$image_sum"

  # 8. Compose can read the unit. An old one would fail only after the token is used.
  mkdir "$work/check"
  printf 'HOST_ID=%s\nDOCKER_SOCKET_GID=%s\n' "$host" "$gid" >"$work/check/agent.env"
  docker compose --project-directory "$work/check" --env-file "$work/check/agent.env" -f "$work/docker-compose.yml" config --quiet </dev/null ||
    fail "this Docker Compose cannot read the agent's unit; version 2.24 or later is needed"

  # 9. The image. Its name moves to the new one, so the present one gets a second name first.
  was=$(image_id "$image") || was=''
  if [ -n "$was" ]; then
    docker tag "$image" "$image:before-install" </dev/null || fail 'cannot name the present agent image'
    tagged=yes
  fi
  loading=yes
  docker load -i "$work/agent-image.tar" >/dev/null </dev/null || fail 'docker load refused the agent image'
  new=$(image_id "$image") || fail 'docker load refused the agent image'

  # 10. The unit, beside its final name.
  if [ ! -d "$dir" ]; then
    mkdir "$dir" || fail "cannot write in $dir"
    made=yes
  fi
  staged=$dir/.docker-compose.yml.new
  cp "$work/docker-compose.yml" "$staged" && chmod 0644 "$staged" || fail "cannot write in $dir"
  if [ "$(id -u)" = 0 ]; then
    chown "$(stat -c %u:%g "$dir")" "$staged" || fail "cannot write in $dir"
  fi

  # 11. The identity. The token goes to the enroll step's standard input only, written by the shell itself.
  enrolled=''
  if [ -n "$token" ]; then
    printf '%s\n' "$token" | docker run --rm -i --pull never --user "$(id -u):$(id -g)" \
      --mount "type=bind,source=$dir,target=/host" "$image" \
      enroll -url "$base" -pin "$pin" -docker-gid "$gid" -dir /host ||
      fail 'enrollment did not finish; nothing was changed here'
    token=''
    made=''
    enrolled=yes
    installed=$(value_of HOST_ID "$dir/agent.env")
    [ "$installed" = "$host" ] ||
      fail "the token was for host $installed, not $host. Delete $dir and use a new token"
  fi

  # 12. The new files take over; from here on nothing is undone. The image named previous is always the last one
  # that was seen connected here, so a failed upgrade never takes its place.
  replaced=yes
  if [ -n "$good" ] && [ "$old" != "$new" ]; then
    docker image rm "$image:previous" >/dev/null 2>&1 </dev/null || :
    docker tag "$old" "$image:previous" </dev/null || say 'the present agent image could not be kept as a way back'
  fi
  : >"$dir/.install-unconfirmed"
  mv -f "$staged" "$dir/docker-compose.yml"
  if [ -n "$new_host" ]; then
    printf '\n%s\nLOG_ARCHIVE_BACKFILL_MAX_AGE=%s\n' \
      '# The oldest log line this host sends to the archive: hours, or 0 for everything Docker still has.' "$limit" >>"$dir/agent.env"
  fi
  if [ -n "$tagged" ] && docker image rm "$image:before-install" >/dev/null 2>&1 </dev/null; then
    tagged=''
  fi

  # trouble WHAT ends the run with the lines that show why, and the ones that go back.
  trouble() {
    {
      printf 'install: %s To see why:\n' "$1"
      printf "  cd '%s'\n" "$dir"
      printf '  docker compose --env-file agent.env logs --tail 20 agent\n'
      previous=$(image_id "$image:previous") || previous=''
      if [ -n "$previous" ] && [ "$previous" != "$new" ]; then
        printf 'install: to go back to the image that worked before:\n'
        printf "  cd '%s'\n" "$dir"
        printf '  docker tag %s:previous %s\n' "$image" "$image"
        printf '  docker compose --env-file agent.env up -d\n'
      fi
      if [ -n "$enrolled" ]; then
        printf 'install: the host is enrolled. Do not paste the token again; to retry, paste the upgrade command.\n'
      fi
    } >&2
    exit 1
  }

  # 13. The start. It is always a new container: an old one keeps the files it was started with.
  say 'starting the agent'
  cd "$dir" || trouble 'the agent did not start.'
  docker compose --env-file agent.env up -d --force-recreate </dev/null || trouble 'the agent did not start.'
  container=$(docker compose --env-file agent.env ps -a -q agent </dev/null) || container=''
  [ -n "$container" ] || trouble 'the agent did not start.'

  # 14. The connection, which the agent logs at level info.
  level=$(value_of LOG_LEVEL agent.env | tail -n 1 | tr '[:upper:]' '[:lower:]')
  n=0
  case "$level" in
    warn|error)
      while [ "$n" -lt 15 ]; do
        sleep 1
        [ "$(docker inspect -f '{{.State.Running}} {{.RestartCount}}' "$container" </dev/null)" = 'true 0' ] ||
          trouble 'the agent started but did not keep running.'
        n=$((n + 1))
      done ;;
    *)
      until connected "$container"; do
        n=$((n + 1))
        [ "$n" -le 60 ] || trouble 'the agent started but did not connect within 60 seconds. It keeps trying.'
        sleep 1
      done ;;
  esac

  # 15. Done.
  rm -f "$dir/.install-unconfirmed"
  case "$level" in
    warn|error)
      say "the agent of host $host runs (agent $version). With LOG_LEVEL=$level it does not say that it is connected: check that in the dashboard. Its files are in $dir." ;;
    *) say "host $host is connected (agent $version). Its files are in $dir." ;;
  esac
}
frondro_install complete
