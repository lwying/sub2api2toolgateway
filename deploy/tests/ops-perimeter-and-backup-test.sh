#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
NGINX_GW_TMPL="$REPO_ROOT/deploy/nginx/commercial-gateway.conf.tmpl"
SYSCTL_TMPL="$REPO_ROOT/deploy/sysctl/99-sub2api-production.conf"
PG_BACKUP_SCRIPT="$REPO_ROOT/deploy/ops/sub2api-pg-backup.sh"

fail() {
  printf 'ops-perimeter-and-backup-test FAIL: %s\n' "$1" >&2
  exit 1
}

[ -f "$NGINX_GW_TMPL" ] || fail "missing $NGINX_GW_TMPL"
[ -f "$SYSCTL_TMPL" ] || fail "missing $SYSCTL_TMPL"
[ -f "$PG_BACKUP_SCRIPT" ] || fail "missing $PG_BACKUP_SCRIPT"

# 1. Verify Nginx Commercial Gateway edge template
grep -Fq 'proxy_set_header CF-Connecting-IP "";' "$NGINX_GW_TMPL" || fail "gateway nginx template must strip CF-Connecting-IP"
grep -Fq 'proxy_set_header X-Real-IP $remote_addr;' "$NGINX_GW_TMPL" || fail "gateway nginx template must set X-Real-IP from \$remote_addr"
grep -Fq 'proxy_set_header X-Forwarded-For $remote_addr;' "$NGINX_GW_TMPL" || fail "gateway nginx template must set X-Forwarded-For from \$remote_addr"
grep -Fq 'location /v1/' "$NGINX_GW_TMPL" || fail "gateway nginx template must protect /v1/"
grep -Fq 'limit_conn ' "$NGINX_GW_TMPL" || fail "gateway nginx template must configure limit_conn"
grep -Fq 'limit_req ' "$NGINX_GW_TMPL" || fail "gateway nginx template must configure limit_req"
grep -Fq 'client_header_timeout' "$NGINX_GW_TMPL" || fail "gateway nginx template must configure client_header_timeout"
grep -Fq 'client_body_timeout' "$NGINX_GW_TMPL" || fail "gateway nginx template must configure client_body_timeout"

# 2. Verify sysctl template
grep -Fq 'vm.overcommit_memory = 1' "$SYSCTL_TMPL" || fail "sysctl template must set vm.overcommit_memory = 1"

# 3. Verify sub2api-pg-backup.sh fail-closed + encrypt + mandatory MAC + sandbox restore verify
WORK=$(mktemp -d)
cleanup() {
  rm -rf -- "$WORK"
}
trap cleanup EXIT

OUT_DIR="$WORK/out"
SANDBOX_BASE="$WORK/sandbox"
STUB_BIN="$WORK/bin"
KEY_FILE="$WORK/pg.key"
mkdir -p "$OUT_DIR" "$SANDBOX_BASE" "$STUB_BIN"
printf '%s' 'sub2api-pg-backup-key-0123456789abcdef' > "$KEY_FILE"
chmod 0600 "$KEY_FILE"

cat > "$STUB_BIN/pg_dump" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    -f|--file) out="$2"; shift 2 ;;
    -f*) out="${1#-f}"; shift ;;
    *) shift ;;
  esac
done
payload=$'PGDMP\x01\x0e\x00\x04\x08\x01\x01\x01usage_logs users accounts\n'
if [ -n "$out" ]; then printf '%s' "$payload" > "$out"; else printf '%s' "$payload"; fi
SH
chmod 0755 "$STUB_BIN/pg_dump"

cat > "$STUB_BIN/pg_restore" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
file="${@: -1}"
head -c 5 "$file" | grep -q '^PGDMP$' || exit 1
printf '1; 0 0 TABLE public usage_logs postgres\n2; 0 0 TABLE public users postgres\n'
SH
chmod 0755 "$STUB_BIN/pg_restore"

# Fail closed when key is absent
set +e
BACKUP_OUTPUT_DIR="$OUT_DIR" \
PG_DUMP_BIN="$STUB_BIN/pg_dump" \
BACKUP_ENCRYPTION_KEY_FILE="$WORK/missing.key" \
bash "$PG_BACKUP_SCRIPT" backup >/dev/null 2>&1
rc=$?
set -e
[ "$rc" -ne 0 ] || fail "sub2api-pg-backup.sh must fail closed when encryption key is missing"
[ -z "$(ls -A "$OUT_DIR")" ] || fail "fail-closed backup left files in output dir"

# Encrypted backup
BACKUP_OUTPUT_DIR="$OUT_DIR" \
PG_DUMP_BIN="$STUB_BIN/pg_dump" \
BACKUP_ENCRYPTION_KEY_FILE="$KEY_FILE" \
bash "$PG_BACKUP_SCRIPT" backup >/dev/null

ENC_FILE=$(ls -1 "$OUT_DIR"/sub2api-pg-*.dump.enc | head -n 1)
MANIFEST_FILE="${ENC_FILE%.dump.enc}.manifest.sha256"
[ -f "$ENC_FILE" ] || fail "missing encrypted pg dump"
if grep -q 'PGDMP' "$ENC_FILE"; then
  fail "encrypted pg dump appears to contain plaintext PGDMP header"
fi

# Ephemeral sandbox restore verify
BACKUP_ENCRYPTION_KEY_FILE="$KEY_FILE" \
PG_RESTORE_BIN="$STUB_BIN/pg_restore" \
RESTORE_SANDBOX_PARENT="$SANDBOX_BASE" \
bash "$PG_BACKUP_SCRIPT" verify "$ENC_FILE" >/dev/null

[ -z "$(ls -A "$SANDBOX_BASE")" ] || fail "verify left behind ephemeral sandbox directory"

# Stripping cipher_hmac_sha256 MUST fail closed
STRIPPED_DIR="$WORK/stripped"
mkdir -p "$STRIPPED_DIR"
cp "$ENC_FILE" "$STRIPPED_DIR/test.dump.enc"
grep -v '^cipher_hmac_sha256=' "$MANIFEST_FILE" > "$STRIPPED_DIR/test.manifest.sha256"
set +e
BACKUP_ENCRYPTION_KEY_FILE="$KEY_FILE" \
PG_RESTORE_BIN="$STUB_BIN/pg_restore" \
RESTORE_SANDBOX_PARENT="$SANDBOX_BASE" \
bash "$PG_BACKUP_SCRIPT" verify "$STRIPPED_DIR/test.dump.enc" >/dev/null 2>&1
strip_rc=$?
set -e
[ "$strip_rc" -ne 0 ] || fail "stripping cipher_hmac_sha256 must fail closed"
[ -z "$(ls -A "$SANDBOX_BASE")" ] || fail "failed verify left behind ephemeral sandbox directory"

printf 'ops-perimeter-and-backup-test PASSED\n'
