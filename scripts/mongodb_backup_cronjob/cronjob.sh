#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_FILE="${MONGODB_BACKUP_CONFIG:-$SCRIPT_DIR/backup.conf}"
LOG_DIR="${MONGODB_BACKUP_LOG_DIR:-$SCRIPT_DIR/logs}"

mkdir -p -- "$LOG_DIR"
exec >>"$LOG_DIR/mongodb_backup.log" 2>&1

printf '\n===== MongoDB backup started at %s =====\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')"

if [[ ! -r "$CONFIG_FILE" ]]; then
    printf 'ERROR: Backup configuration is not readable: %s\n' "$CONFIG_FILE" >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
source "$CONFIG_FILE"
set +a

: "${REMOTE_SSH_TARGET:?Set REMOTE_SSH_TARGET in backup.conf}"
if [[ "$REMOTE_SSH_TARGET" != *@* ]]; then
    : "${MCA4_USER:?Set MCA4_USER in backup.conf}"
    export REMOTE_SSH_TARGET="$MCA4_USER@$REMOTE_SSH_TARGET"
fi

exec "$SCRIPT_DIR/mongodb_backup.sh"

