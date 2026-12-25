#!/usr/bin/env bash
# Start, ready, SIGTERM, exit 0, against the real artifact: the runtime stage of the Dockerfile. Without
# RATATOSKR__BUS__URL the service connects to no bus. smoke-unit.sh covers the bus and the units.
set -euo pipefail
image=ratatoskr-notes:ci
name=notes-artifact-smoke
port=55432
owned=()
work=$(mktemp -d)
root() { if ((EUID == 0)); then "$@"; else sudo "$@"; fi; }
cleanup() {
  local status=$?
  trap - EXIT
  ((${#owned[@]} == 0)) || docker rm -f "${owned[@]}" >/dev/null
  root rm -rf -- "$work"
  exit "$status"
}
trap cleanup EXIT
for fixture in "$name" "$name-db"; do
  [[ -z $(docker ps -aq --filter "name=^/$fixture$") ]] || { echo "the container $fixture exists" >&2; exit 1; }
done
root install -d -m 0750 -o "$(docker run --rm --entrypoint id "$image" -u)" \
  -g "$(docker run --rm --entrypoint id "$image" -g)" "$work/blobs"

docker run -d --name "$name-db" --network host \
  -e POSTGRES_USER=notes -e POSTGRES_PASSWORD=notes -e POSTGRES_DB=notes \
  -e POSTGRES_INITDB_ARGS="--locale-provider=icu --icu-locale=und-x-icu --encoding=UTF8" \
  postgres:17@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57 -p "$port" >/dev/null
owned+=("$name-db")
database_up=no
for _ in $(seq 1 60); do
  if docker exec "$name-db" pg_isready -h 127.0.0.1 -p "$port" -U notes -d notes >/dev/null 2>&1; then
    database_up=yes
    break
  fi
  sleep 1
done
[[ $database_up == yes ]] || { docker logs "$name-db" >&2; echo 'PostgreSQL did not start' >&2; exit 1; }

docker run -d --name "$name" --network host --memory 1g --memory-swap 1g --cpus 1 --pids-limit 128 \
  -e RATATOSKR__ADMIN__BIND=127.0.0.1:9471 \
  -e RATATOSKR__API__LISTEN_ADDRESS=127.0.0.1:8099 \
  -e "RATATOSKR__DATABASE__URL=postgres://notes:notes@127.0.0.1:$port/notes" \
  -e RATATOSKR__BLOBS__ROOT=/data/blobs -v "$work/blobs:/data/blobs" "$image" >/dev/null
owned+=("$name")
ready=no
for _ in $(seq 1 60); do
  if curl -fsS http://127.0.0.1:9471/health/ready >/dev/null 2>&1; then ready=yes; break; fi
  sleep 1
done
[[ $ready == yes ]] || { docker logs "$name" >&2; echo 'Notes did not become ready' >&2; exit 1; }
present=$(docker exec "$name-db" psql -U notes -p "$port" -d notes -Atc "select to_regclass('notes.connections') is not null")
[[ $present == t ]] || { echo 'Notes did not create its schema' >&2; exit 1; }
docker stop -t 40 "$name" >/dev/null
code=$(docker inspect -f '{{.State.ExitCode}}' "$name")
[[ $code == 0 ]] || { docker logs "$name" >&2; echo "Notes stopped with $code" >&2; exit 1; }
echo 'The artifact starts, becomes ready and stops with 0: PASS'
