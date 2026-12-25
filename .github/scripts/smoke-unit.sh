#!/usr/bin/env bash
# Runs the shipped units under a real systemd 252: a Debian 12 container with polkit, PostgreSQL and
# NATS beside it, the users, the directories and the polkit rule of the host role, and a stub in place
# of `ob`. No Obsidian account and no host is touched.
#
#   bash .github/scripts/smoke-unit.sh <the ratatoskr-notes binary, built for Debian 12>
#
# SMOKE_SYSTEMD_IMAGE names an image that has the packages already; without it the script builds one.
set -euo pipefail
binary=$(realpath "$1")
repository=$(cd "$(dirname "$0")/../.." && pwd)
host=notes-unit-smoke
database=$host-db
broker=$host-nats
postgres=postgres:17@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57
nats=nats@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523
nats_box=natsio/nats-box:0.20.2@sha256:5162fca0f56ebe6f78e612e1ded143ce978e088393476033020e6251358dba6f
unit=ratatoskr-notes.service
log=/mnt/nvme/ratatoskr/logs/notes.log
owner=01920000-0000-7000-8000-000000000dc1
work=$(mktemp -d)
owned=()

finish() {
  local status=$?
  trap - EXIT
  if ((status != 0)); then
    echo '--- the state of the unit and its log' >&2
    docker exec "$host" systemctl status --no-pager --lines=0 "$unit" >&2 || true
    docker exec "$host" tail -n 40 "$log" >&2 || true
    docker exec "$host" journalctl --no-pager --lines=30 >&2 || true
  fi
  ((${#owned[@]} == 0)) || docker rm -f "${owned[@]}" >/dev/null
  rm -rf -- "$work"
  exit "$status"
}
trap finish EXIT
for name in "$host" "$database" "$broker"; do
  [[ -z $(docker ps -aq --filter "name=^/$name$") ]] || { echo "the container $name exists" >&2; exit 1; }
done

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok: $*"; }
inside() { docker exec -i "$host" "$@"; }
sql() { docker exec -i "$database" psql -U postgres -d ratatoskr -v ON_ERROR_STOP=1 -Atqc "$1"; }
bus() { docker run --rm -i --network "container:$host" "$nats_box" nats -s nats://edge:edge@127.0.0.1:4222 "$@"; }
# Wait at most 60 s until the command succeeds.
until_true() {
  local what=$1
  shift
  for _ in $(seq 1 120); do
    if "$@" >/dev/null 2>&1; then pass "$what"; return; fi
    sleep 0.5
  done
  fail "$what"
}
# A request with the claims that Edge mints.
call() {
  inside curl -sS --fail-with-body -X "$1" "http://127.0.0.1:8099$2" \
    -H "x-ratatoskr-user-id: $owner" -H 'x-ratatoskr-session-kind: browser' \
    -H "x-ratatoskr-operation-id: $(cat /proc/sys/kernel/random/uuid)" \
    -H 'content-type: application/json' --data-raw "$3"
}
sql_is() { [[ $(sql "$1") == "$2" ]]; }
ready() { inside curl -fsS http://127.0.0.1:9471/health/ready; }
active() { inside systemctl is-active --quiet "$1"; }

# --- the machine --------------------------------------------------------------------------------
image=${SMOKE_SYSTEMD_IMAGE:-}
if [[ -z $image ]]; then
  image=notes-unit-smoke-systemd
  docker build --quiet --tag "$image" - >/dev/null <<'DOCKERFILE'
FROM debian:12-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      systemd systemd-sysv dbus polkitd acl curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*
STOPSIGNAL SIGRTMIN+3
CMD ["/lib/systemd/systemd"]
DOCKERFILE
fi
docker run -d --name "$host" --privileged --cgroupns=private \
  --tmpfs /run --tmpfs /run/lock --tmpfs /tmp "$image" >/dev/null
owned+=("$host")
docker run -d --name "$database" --network "container:$host" \
  -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=ratatoskr \
  -e POSTGRES_INITDB_ARGS="--locale-provider=icu --icu-locale=und-x-icu --encoding=UTF8" \
  "$postgres" >/dev/null
owned+=("$database")

# The bus with the shipped identity of Notes, and an administrator in the place of Edge.
docker run --rm "$nats_box" nk -gen user -pubout > "$work/nkey"
{
  echo 'jetstream: {}'
  echo 'authorization { users = [ { user: edge, password: edge }'
  sed "s/UREPLACE_ME[A-Z_]*/$(sed -n 2p "$work/nkey")/" "$repository/deploy/nats/identity.conf"
  echo '] }'
} > "$work/nats.conf"
docker create --name "$broker" --network "container:$host" "$nats" -c /etc/nats/smoke.conf >/dev/null
owned+=("$broker")
docker cp -q "$work/nats.conf" "$broker:/etc/nats/smoke.conf"
docker start "$broker" >/dev/null

# --- the host role: users, directories, polkit, journal ACL, secrets -------------------------------
until_true 'systemd runs' inside systemctl is-active --quiet dbus.service
# systemd leaves the mounts of a container private, and then a unit does not see its credentials.
inside mount --make-rshared /
docker cp -q "$repository/deploy" "$host:/root/deploy"
docker cp -q "$binary" "$host:/usr/local/bin/ratatoskr-notes"
sed -n 1p "$work/nkey" | inside sh -c 'umask 077; mkdir -p /etc/ratatoskr; cat > /etc/ratatoskr/notes.nkey'
inside sh -eu <<'HOST'
umask 022
chown root:root /usr/local/bin/ratatoskr-notes
chmod 0755 /usr/local/bin/ratatoskr-notes
groupadd --system ratatoskr
groupadd --system ratatoskr-notes-blobs
groupadd --system ratatoskr-notes-trees
systemd-sysusers /root/deploy/sysusers.d/ratatoskr-notes.conf
useradd --system --user-group --no-create-home --shell /usr/sbin/nologin \
  --groups ratatoskr-notes-trees ratatoskr-notes-sync
nvme=/mnt/nvme/ratatoskr
install -d -m 0755 /mnt/nvme "$nvme" "$nvme/blobs" "$nvme/notes"
install -d -m 0770 -g ratatoskr "$nvme/logs"
install -d -m 2750 -o ratatoskr-notes -g ratatoskr-notes-blobs "$nvme/blobs/ratatoskr-notes"
install -d -m 2770 -o ratatoskr-notes-sync -g ratatoskr-notes-trees "$nvme/notes/trees"
install -d -m 0700 -o ratatoskr-notes-sync -g ratatoskr-notes-sync "$nvme/notes/clients"
chgrp ratatoskr /etc/ratatoskr
chmod 0750 /etc/ratatoskr
head -c 32 /dev/urandom > /etc/ratatoskr/notes-secrets.key
sed 's/CHANGE-ME/smoke/' /root/deploy/systemd/notes.conf.example > /etc/ratatoskr/notes.conf
chown ratatoskr-notes: /etc/ratatoskr/notes.nkey /etc/ratatoskr/notes-secrets.key /etc/ratatoskr/notes.conf
chmod 0400 /etc/ratatoskr/notes.nkey /etc/ratatoskr/notes-secrets.key /etc/ratatoskr/notes.conf
cat > /etc/tmpfiles.d/ratatoskr-notes-journal.conf <<'TMPFILES'
d /var/log/journal/%m.ratatoskr-notes-sync 2755 root systemd-journal - -
A /var/log/journal/%m.ratatoskr-notes-sync - - - - group:ratatoskr-notes:r-x,d:group:ratatoskr-notes:r-x
TMPFILES
systemd-tmpfiles --create /etc/tmpfiles.d/ratatoskr-notes-journal.conf
cat > /etc/polkit-1/rules.d/60-ratatoskr-template-units.rules <<'POLKIT'
polkit.addRule(function (action, subject) {
    var verb = action.lookup("verb");
    var unit = action.lookup("unit") || "";
    var own = /^ratatoskr-notes-(cleanup|login|sync-bidi|sync-pull)@[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\.service$/;
    if (action.id === "org.freedesktop.systemd1.manage-units" && subject.user === "ratatoskr-notes"
            && (verb === "start" || verb === "stop") && own.test(unit)) {
        return polkit.Result.YES;
    }
    return polkit.Result.NOT_HANDLED;
});
POLKIT
# The stub of `ob`: it leaves the files that the units and the service look for, and never syncs.
cat > /usr/bin/ob <<'OB'
#!/bin/sh
command=$1
tree=
while [ $# -gt 0 ]; do
  [ "$1" != --path ] || tree=$2
  shift
done
case $command in
  login)
    cat > /dev/null
    mkdir -p "$XDG_CONFIG_HOME/obsidian-headless"
    echo stub > "$XDG_CONFIG_HOME/obsidian-headless/auth_token" ;;
  sync-setup) mkdir "$tree"; printf '# Plan\n' > "$tree/Plan.md" ;;
  sync) echo 'the stub follows the tree'; exec sleep infinity ;;
esac
OB
chmod 0755 /usr/bin/ob
printf '[Unit]\nDescription=The deployment\n[Install]\nWantedBy=multi-user.target\n' \
  > /etc/systemd/system/ratatoskr.target
install -m 0644 /root/deploy/systemd/*.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable -q ratatoskr.target ratatoskr-notes.service
HOST

# --- static checks ------------------------------------------------------------------------------
problems=$(inside sh -c 'systemd-analyze verify /etc/systemd/system/ratatoskr-notes*.service 2>&1' || true)
[[ -z $problems ]] || fail "systemd-analyze verify: $problems"
pass 'systemd-analyze verify has nothing to say about the five units'
# 0 is the tightest and 100 the loosest exposure.
inside systemd-analyze security --no-pager --threshold=20 "$unit" | tail -n 1

# --- start --------------------------------------------------------------------------------------
until_true 'the database answers' sql 'select 1'
docker exec -i "$database" psql -U postgres -v ON_ERROR_STOP=1 -q < "$repository/deploy/postgres/role.sql"
sql "alter role ratatoskr_notes password 'smoke'"
inside systemctl start ratatoskr.target
until_true 'the start of ratatoskr.target runs the service' inside curl -fsS http://127.0.0.1:9471/health/live
! ready >/dev/null 2>&1 || fail 'the service is ready without the durable of the write commands'
bus stream add ratatoskr_events --subjects 'evt.>' --defaults >/dev/null
bus stream add ratatoskr_commands --subjects 'cmd.>' --defaults >/dev/null
bus consumer add ratatoskr_commands ratatoskr_notes_write_requests --pull --ack explicit --wait 30s \
  --deliver all --replay instant --filter cmd.notes.file.write_requested.v1 --max-deliver=-1 --defaults >/dev/null
until_true 'the service is ready with the durable, under the ACL of its identity' ready

# --- the template units through D-Bus ------------------------------------------------------------
connection=$(call POST /v1/notes/connections '{"channel":"sync","vault_key":"smoke-vault",
  "vault_display_name":"Smoke","sync_login":{"email":"smoke@example.test","password":"stub"}}' \
  | grep -o '"connection_id":"[^"]*"' | cut -d'"' -f4)
until_true 'the service started the login unit, then the pull-only sync unit' \
  active "ratatoskr-notes-sync-pull@$connection.service"
until_true 'the connect ends: the first file is recorded' \
  sql_is "select state from notes.connections where connection_id = '$connection'" active
[[ $(inside systemctl show -P Result "ratatoskr-notes-login@$connection.service") == success ]] \
  || fail 'the login unit failed'
[[ -z $(inside find /run/ratatoskr-notes/credentials -mindepth 1) ]] || fail 'a credential file stays'
[[ $(inside stat -c '%a %U' /run/ratatoskr-notes) == '700 ratatoskr-notes' ]] || fail 'the mode of /run/ratatoskr-notes'
pass 'the credential files of the login are gone'
tree=/mnt/nvme/ratatoskr/notes/trees/$connection
inside setpriv --reuid=ratatoskr-notes-sync --regid=ratatoskr-notes-sync --init-groups \
  sh -c "umask 0007; printf '# Idea\n' > $tree/Idea.md"
until_true 'inotify reports a file that ob writes' \
  sql_is "select count(*) from notes.files where connection_id = '$connection' and path = 'Idea.md'" 1

# `ob` applies a rename as a removal and a new file.
file_id=$(sql "select file_id from notes.files where connection_id = '$connection' and path = 'Idea.md'")
inside setpriv --reuid=ratatoskr-notes-sync --regid=ratatoskr-notes-sync --init-groups \
  sh -c "umask 0007; rm $tree/Idea.md; mkdir $tree/Ideas; printf '# Idea\n' > $tree/Ideas/Idea.md"
until_true 'a rename in the vault keeps the file' \
  sql_is "select path from notes.files where file_id = '$file_id' and state = 'present'" Ideas/Idea.md

# --- a write into the tree, and the modes under RestrictSUIDSGID= and the umask --------------------
call PUT "/v1/notes/connections/$connection/write-mode" '{"write_mode":"on"}' >/dev/null
until_true 'the write mode starts the bidirectional unit' active "ratatoskr-notes-sync-bidi@$connection.service"
! active "ratatoskr-notes-sync-pull@$connection.service" || fail 'both sync units run'
until_true 'the write mode is on' \
  sql_is "select write_mode from notes.connections where connection_id = '$connection'" on
base=$(inside sha256sum "$tree/Plan.md" | cut -d' ' -f1)
operation=$(cat /proc/sys/kernel/random/uuid)
bus pub -q cmd.notes.file.write_requested.v1 <<COMMAND
{"command_id":"$(cat /proc/sys/kernel/random/uuid)","command_type":"notes.file.write_requested.v1",
 "issued_at":"2026-10-15T00:00:00Z","producer":"ratatoskr-platform","schema_version":1,
 "aggregate_id":"operation:$operation","correlation_id":"operation:$operation","tenant_id":"user:$owner",
 "payload":{"operation_id":"$operation","idempotency_key":{"algorithm":"sha256","hex":"$base"},
  "connection_id":"$connection","origin":"platform",
  "operation":{"move":{"path":"Plan.md","base_hash":"$base","target_path":"Projects/2026/Plan.md"}}}}
COMMAND
until_true 'a write moves the note into a new folder' inside test -f "$tree/Projects/2026/Plan.md"
for folder in Projects Projects/2026; do
  [[ $(inside stat -c '%a %U %G' "$tree/$folder") == '2770 ratatoskr-notes ratatoskr-notes-trees' ]] \
    || fail "$folder: $(inside stat -c '%a %U %G' "$tree/$folder")"
done
pass 'ob can write in the new folders: 2770, group ratatoskr-notes-trees'
odd=$(inside find /mnt/nvme/ratatoskr/blobs/ratatoskr-notes \
  \( -type d ! -perm 2750 -o -type f ! -perm 0640 -o ! -group ratatoskr-notes-blobs \) -printf '%m %g %p\n')
[[ -z $odd ]] || fail "the blob root: $odd"
pass 'the blob root: directories 2750, files 0640, group ratatoskr-notes-blobs'
! inside grep -q 'journal_unreadable' "$log" || fail 'the service cannot read the journal of the sync units'
pass 'the service reads the journal namespace of the sync units'

# --- stop ---------------------------------------------------------------------------------------
restarts=$(inside systemctl show -P NRestarts "$unit")
before=$(inside grep -c '"level":"ERROR"' "$log" || true)
inside systemctl stop ratatoskr.target
until_true 'the stop of ratatoskr.target stops the service' \
  inside sh -c "[ \"\$(systemctl is-active $unit)\" = inactive ]"
result=$(inside systemctl show -P Result -P ExecMainStatus -P ExecMainCode "$unit" | tr '\n' ' ')
[[ $result == 'success 1 0 ' || $result == 'success 0 1 ' ]] || fail "the stop: $result"
[[ $restarts == 0 ]] || fail "the service restarted $restarts times"
inside test ! -e /run/ratatoskr-notes || fail '/run/ratatoskr-notes stays after the stop'
active "ratatoskr-notes-sync-bidi@$connection.service" || fail 'the sync unit stopped with the service'
[[ $(inside grep -c '"level":"ERROR"' "$log" || true) == "$before" ]] || fail 'the stop logs an error'
pass 'a clean stop: exit 0, no restart, no error, no runtime directory, and the sync unit continues'
# The start without the durable logs its absence, as it should.
errors=$(inside grep '"level":"ERROR"' "$log" | grep -v 'write_requests cannot be read' || true)
[[ -z $errors ]] || fail "errors in the log: $errors"
inside systemctl start "$unit"
until_true 'the service is ready again after a second start' ready
echo 'The units run under systemd 252: PASS'
