#!/usr/bin/env bash

set -Eeuo pipefail
umask 077

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
LAST_EXPORTED_FILE="$SCRIPT_DIR/last_exported.txt"

# Fixed cutoff for the initial bulk backup. The next midnight is exclusive
# so all fractional seconds in the final second of the day are included.
CUTOFF_UTC="2026-11-26T23:59:59Z"
CUTOFF_EXCLUSIVE="$(date -u -d "$CUTOFF_UTC + 1 second" '+%Y-%m-%dT%H:%M:%S')"
# The timestamp field stores strings. Leave the zone suffix off the query
# boundary so midnight itself is excluded with either Z or +00:00.
MONGO_QUERY="{\"timestamp\":{\"\$lt\":\"$CUTOFF_EXCLUSIVE\"}}"

die() {
    printf 'ERROR: %s\n' "$*" >&2
    exit 1
}

log() {
    printf '[%s] %s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$*"
}

for command_name in docker ssh scp sha256sum mktemp flock; do
    command -v "$command_name" >/dev/null 2>&1 || die "Required command not found: $command_name"
done

: "${REMOTE_SSH_TARGET:?Set REMOTE_SSH_TARGET in backup.conf (for example backup@example.org)}"

REMOTE_BACKUP_DIR="${REMOTE_BACKUP_DIR:-MongoDB_BACKUP_NO_DELETE}"
MONGO_COMPOSE_SERVICE="${MONGO_COMPOSE_SERVICE:-metrics-db}"
MONGO_BACKUP_URI="${MONGO_BACKUP_URI:-mongodb://metrics-db:27017,metrics-db-2:27017,metrics-db-3:27017/?replicaSet=rs0}"
SSH_IDENTITY_FILE="${SSH_IDENTITY_FILE:-$HOME/.ssh/id_rsa}"

# The remote path is deliberately restricted and always resolved below $HOME.
# This prevents the path from altering the remote shell commands below.
[[ "$REMOTE_BACKUP_DIR" =~ ^[A-Za-z0-9._/-]+$ ]] || die "REMOTE_BACKUP_DIR contains unsupported characters"
[[ "$REMOTE_BACKUP_DIR" != /* ]] || die "REMOTE_BACKUP_DIR must be relative to the remote user's home"
[[ "$REMOTE_BACKUP_DIR" != *'..'* ]] || die "REMOTE_BACKUP_DIR must not contain '..'"
[[ -r "$SSH_IDENTITY_FILE" ]] || die "SSH identity is not readable: $SSH_IDENTITY_FILE"

SSH_OPTIONS=(
    -i "$SSH_IDENTITY_FILE"
    -o BatchMode=yes
    -o ConnectTimeout=30
    -o StrictHostKeyChecking=accept-new
)

LOCK_FILE="${MONGO_BACKUP_LOCK_FILE:-/tmp/greendigit-mongodb-backup.lock}"
exec 9>"$LOCK_FILE"
flock -n 9 || die "Another MongoDB backup is already running"

if [[ -f "$LAST_EXPORTED_FILE" && "$(<"$LAST_EXPORTED_FILE")" == "$CUTOFF_UTC" ]]; then
    log "Backup already verified through $CUTOFF_UTC"
    exit 0
fi

STAGING_DIR="$(mktemp -d "${TMPDIR:-/tmp}/greendigit-mongodb-backup.XXXXXXXX")"
marker_tmp=""
cleanup() {
    if [[ -n "$marker_tmp" ]]; then
        rm -f -- "$marker_tmp"
    fi
    rm -rf -- "$STAGING_DIR"
}
trap cleanup EXIT

timestamp="$(date -u '+%Y%m%dT%H%M%SZ')"
archive_name="mongodb-${timestamp}.archive.gz"
checksum_name="${archive_name}.sha256"
manifest_name="${archive_name}.manifest.txt"
archive_path="$STAGING_DIR/$archive_name"
checksum_path="$STAGING_DIR/$checksum_name"
manifest_path="$STAGING_DIR/$manifest_name"

cd "$PROJECT_DIR"
docker compose config --services | grep -Fxq "$MONGO_COMPOSE_SERVICE" \
    || die "Docker Compose service does not exist: $MONGO_COMPOSE_SERVICE"
docker compose ps --status running --services | grep -Fxq "$MONGO_COMPOSE_SERVICE" \
    || die "Docker Compose service is not running: $MONGO_COMPOSE_SERVICE"

log "Creating a bulk archive of metricsdb.metrics through $CUTOFF_UTC"
docker compose exec -T "$MONGO_COMPOSE_SERVICE" \
    mongodump \
        --uri="$MONGO_BACKUP_URI" \
        --db=metricsdb \
        --collection=metrics \
        --query="$MONGO_QUERY" \
        --archive \
        --gzip >"$archive_path"

[[ -s "$archive_path" ]] || die "mongodump produced an empty archive"

(
    cd "$STAGING_DIR"
    sha256sum "$archive_name" >"$checksum_name"
    sha256sum -c "$checksum_name" >/dev/null
)

archive_bytes="$(wc -c <"$archive_path")"
archive_sha256="$(cut -d' ' -f1 <"$checksum_path")"
cat >"$manifest_path" <<EOF
created_utc=$timestamp
archive=$archive_name
bytes=$archive_bytes
sha256=$archive_sha256
source_compose_service=$MONGO_COMPOSE_SERVICE
namespace=metricsdb.metrics
exported_through_utc=$CUTOFF_UTC
EOF

log "Ensuring remote directory exists: $REMOTE_SSH_TARGET:~/$REMOTE_BACKUP_DIR"
ssh "${SSH_OPTIONS[@]}" "$REMOTE_SSH_TARGET" \
    "mkdir -p -- \"\$HOME/$REMOTE_BACKUP_DIR\" && chmod 700 -- \"\$HOME/$REMOTE_BACKUP_DIR\""

# Upload hidden partial files first. A backup only becomes visible under its final
# name after all bytes have arrived.
remote_partial_prefix="${archive_name}.part.$$"
log "Uploading archive and integrity metadata"
scp "${SSH_OPTIONS[@]}" -- \
    "$archive_path" \
    "$REMOTE_SSH_TARGET:$REMOTE_BACKUP_DIR/.$remote_partial_prefix"
scp "${SSH_OPTIONS[@]}" -- \
    "$checksum_path" \
    "$REMOTE_SSH_TARGET:$REMOTE_BACKUP_DIR/.${checksum_name}.part.$$"
scp "${SSH_OPTIONS[@]}" -- \
    "$manifest_path" \
    "$REMOTE_SSH_TARGET:$REMOTE_BACKUP_DIR/.${manifest_name}.part.$$"

log "Publishing backup and verifying its SHA-256 checksum on the remote server"
ssh "${SSH_OPTIONS[@]}" "$REMOTE_SSH_TARGET" "
    set -eu
    cd \"\$HOME/$REMOTE_BACKUP_DIR\"
    test ! -e '$archive_name'
    test ! -e '$checksum_name'
    test ! -e '$manifest_name'
    printf '%s  %s\\n' '$archive_sha256' '.$remote_partial_prefix' | sha256sum -c -
    mv -- '.${checksum_name}.part.$$' '$checksum_name'
    mv -- '.${manifest_name}.part.$$' '$manifest_name'
    mv -- '.$remote_partial_prefix' '$archive_name'
    sha256sum -c '$checksum_name'
"

marker_tmp="$(mktemp "$SCRIPT_DIR/.last_exported.XXXXXXXX")"
printf '%s\n' "$CUTOFF_UTC" >"$marker_tmp"
mv -- "$marker_tmp" "$LAST_EXPORTED_FILE"
marker_tmp=""
log "Updated last_exported.txt to $CUTOFF_UTC"
log "Backup completed: $REMOTE_SSH_TARGET:~/$REMOTE_BACKUP_DIR/$archive_name ($archive_bytes bytes)"

