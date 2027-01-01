#!/usr/bin/env bash
# Encrypted PostgreSQL online backup (pg_dump -Fc) & ephemeral sandbox restore verification
# for Commercial Gateway (sub2api) (PLR-01 Decision 6.2 / US-21 / US-26).
#
# Fail-closed when BACKUP_ENCRYPTION_KEY_FILE is missing (zero plaintext archive written).
set -euo pipefail
umask 077

die() {
  printf '[sub2api-pg-backup] ERROR: %s\n' "$1" >&2
  exit "${2:-1}"
}

action=${1:-}
case "$action" in
  backup|verify) ;;
  *) die "usage: $0 <backup|verify <archive.dump.enc>>" 2 ;;
esac

BACKUP_OUTPUT_DIR=${BACKUP_OUTPUT_DIR:-/var/backups/sub2api-pg}
BACKUP_ENCRYPTION_KEY_FILE=${BACKUP_ENCRYPTION_KEY_FILE:-}
BACKUP_RETENTION_COUNT=${BACKUP_RETENTION_COUNT:-14}
BACKUP_OFFHOST_SYNC_CMD=${BACKUP_OFFHOST_SYNC_CMD:-}
BACKUP_TIMESTAMP=${BACKUP_TIMESTAMP:-$(date -u +%Y%m%dT%H%M%SZ)}
PG_DUMP_BIN=${PG_DUMP_BIN:-pg_dump}
PG_DUMP_ARGS=${PG_DUMP_ARGS:-}
PG_RESTORE_BIN=${PG_RESTORE_BIN:-pg_restore}
RESTORE_SANDBOX_PARENT=${RESTORE_SANDBOX_PARENT:-${TMPDIR:-/tmp}}

# Fail-closed key validation BEFORE any staging or output write
[[ -n "$BACKUP_ENCRYPTION_KEY_FILE" && -f "$BACKUP_ENCRYPTION_KEY_FILE" && -r "$BACKUP_ENCRYPTION_KEY_FILE" && -s "$BACKUP_ENCRYPTION_KEY_FILE" ]] \
  || die "fail-closed: BACKUP_ENCRYPTION_KEY_FILE is missing, unreadable, or empty" 2
command -v openssl >/dev/null 2>&1 || die "openssl is required" 2

hmac_sha256_file() {
  python3 - "$BACKUP_ENCRYPTION_KEY_FILE" "$1" <<'PY'
import hashlib, hmac, pathlib, sys
key = pathlib.Path(sys.argv[1]).read_bytes().strip()
mac = hmac.new(key, digestmod=hashlib.sha256)
with open(sys.argv[2], "rb") as f:
    for chunk in iter(lambda: f.read(65536), b""):
        mac.update(chunk)
print(mac.hexdigest())
PY
}

if [[ "$action" == "backup" ]]; then
  mkdir -p "$BACKUP_OUTPUT_DIR"
  chmod 0700 "$BACKUP_OUTPUT_DIR"
  WORK=$(mktemp -d "${TMPDIR:-/tmp}/sub2api-pg-work.XXXXXXXX")
  trap 'rm -rf -- "$WORK"' EXIT

  BASE="sub2api-pg-${BACKUP_TIMESTAMP}"
  PLAIN_DUMP="$WORK/${BASE}.dump"
  ENC_TMP="$WORK/${BASE}.dump.enc"
  MANIFEST_TMP="$WORK/${BASE}.manifest.sha256"

  # shellcheck disable=SC2086
  "$PG_DUMP_BIN" -Fc $PG_DUMP_ARGS -f "$PLAIN_DUMP"
  [[ -s "$PLAIN_DUMP" ]] || die "pg_dump produced empty archive"
  chmod 0600 "$PLAIN_DUMP"
  payload_sha=$(sha256sum "$PLAIN_DUMP" | awk '{print $1}')

  openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt -md sha256 \
    -in "$PLAIN_DUMP" -out "$ENC_TMP" -pass "file:$BACKUP_ENCRYPTION_KEY_FILE"
  rm -f -- "$PLAIN_DUMP"
  chmod 0600 "$ENC_TMP"

  cipher_sha=$(sha256sum "$ENC_TMP" | awk '{print $1}')
  cipher_hmac=$(hmac_sha256_file "$ENC_TMP")

  {
    printf 'archive=%s\n' "${BASE}.dump.enc"
    printf 'cipher_sha256=%s\n' "$cipher_sha"
    printf 'payload_sha256=%s\n' "$payload_sha"
    printf 'cipher_hmac_sha256=%s\n' "$cipher_hmac"
  } > "$MANIFEST_TMP"
  chmod 0600 "$MANIFEST_TMP"

  OUT_ENC="$BACKUP_OUTPUT_DIR/${BASE}.dump.enc"
  OUT_MANIFEST="$BACKUP_OUTPUT_DIR/${BASE}.manifest.sha256"
  mv -f -- "$ENC_TMP" "$OUT_ENC"
  mv -f -- "$MANIFEST_TMP" "$OUT_MANIFEST"

  if [[ "$BACKUP_RETENTION_COUNT" =~ ^[1-9][0-9]*$ ]]; then
    mapfile -t all_dumps < <(ls -1t "$BACKUP_OUTPUT_DIR"/sub2api-pg-*.dump.enc 2>/dev/null || true)
    if (( ${#all_dumps[@]} > BACKUP_RETENTION_COUNT )); then
      for old in "${all_dumps[@]:$BACKUP_RETENTION_COUNT}"; do
        rm -f -- "$old" "${old%.dump.enc}.manifest.sha256"
      done
    fi
  fi

  if [[ -n "$BACKUP_OFFHOST_SYNC_CMD" ]]; then
    "$BACKUP_OFFHOST_SYNC_CMD" "$OUT_ENC" "$OUT_MANIFEST"
  fi
  printf '[sub2api-pg-backup] SUCCESS archive=%s\n' "${BASE}.dump.enc"
  exit 0
fi

# verify mode
ENC_FILE=${2:-}
[[ -n "$ENC_FILE" && -r "$ENC_FILE" ]] || die "usage: $0 verify <archive.dump.enc>" 2
MANIFEST_FILE="${ENC_FILE%.dump.enc}.manifest.sha256"
[[ -r "$MANIFEST_FILE" ]] || die "missing manifest: $MANIFEST_FILE" 2

mkdir -p "$RESTORE_SANDBOX_PARENT"
SANDBOX=$(mktemp -d "${RESTORE_SANDBOX_PARENT}/sub2api-pg-verify.XXXXXXXX")
chmod 0700 "$SANDBOX"
trap 'rm -rf -- "$SANDBOX"' EXIT

mget() { awk -F= -v k="$1" '$1 == k { print substr($0, length(k) + 2); exit }' "$MANIFEST_FILE"; }
exp_cipher_sha=$(mget cipher_sha256)
exp_payload_sha=$(mget payload_sha256)
exp_hmac=$(mget cipher_hmac_sha256)

[[ "$(sha256sum "$ENC_FILE" | awk '{print $1}')" == "$exp_cipher_sha" ]] || die "ciphertext SHA-256 mismatch"
[[ "$(hmac_sha256_file "$ENC_FILE")" == "$exp_hmac" ]] || die "ciphertext HMAC-SHA256 mismatch"

PLAIN_OUT="$SANDBOX/restored.dump"
openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -md sha256 \
  -in "$ENC_FILE" -out "$PLAIN_OUT" -pass "file:$BACKUP_ENCRYPTION_KEY_FILE" \
  || die "openssl decryption failed"

[[ "$(sha256sum "$PLAIN_OUT" | awk '{print $1}')" == "$exp_payload_sha" ]] || die "decrypted payload SHA-256 mismatch"
head -c 5 "$PLAIN_OUT" | grep -q '^PGDMP$' || die "decrypted dump missing PGDMP custom-format header"
if [[ -x "$PG_RESTORE_BIN" ]] || command -v "$PG_RESTORE_BIN" >/dev/null 2>&1; then
  "$PG_RESTORE_BIN" --list "$PLAIN_OUT" | grep -q 'usage_logs' || die "pg_restore --list missing usage_logs"
fi
printf '[sub2api-pg-backup] PASS archive=%s\n' "$(basename -- "$ENC_FILE")"
