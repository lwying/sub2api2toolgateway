# ToolGateway cell admission and recovery

ToolGateway is opt-in for Anthropic API-key accounts. The configured HTTPS Node Ingress origin, `extra.cell_id`, and Cell API key together identify the destination. The customer key is **not** the Cell key. A dedicated group has Cell members and no ordinary members. A mixed group sends new traffic to ordinary accounts; existing Cell routes stay pinned. No group fallback authorizes a Cell POST.

## Before enabling a Cell

1. Drain the old gateway and stop all writers that do not enforce session ownership. Apply the normal migrations. Admission is **empty by default**, including on upgrade. Older versions did not record authoritative native-history owners. Usage logs, an empty cache and missing billing records are not proof that a volume is clean.
2. Identify the specific node, Cell, bound key and history volume through the private administrative plane. Admit only a fresh/verified-empty volume, or one whose retained sessions have been authoritatively reconciled to the same customer ownership records. If that proof is unavailable, keep the account disabled and use a clean Cell. Do not remove old history to make a check pass. Do not register aliases of one Cell as separate destinations.
3. Explicitly register the **one reviewed account**, not its group or the whole installation, using either the Admin API/UI or the parameterized SQL below:

   - **Admin API / UI (recommended)**: After confirming the Cell's native history volume is fresh/empty or reconciled, an operator with full admin access may call `POST /api/v1/admin/accounts/:id/admit-cell` (or use the Admin UI's **Admit Cell** / 「确认准入」 confirmation flow shown on unadmitted ToolGateway accounts where `cell_admitted: false`). The endpoint requires full admin privileges (restricted scoped admin keys are rejected with `403`), is recorded in the admin audit log as `admin.accounts.admit_cell`, validates account eligibility and plaintext or sealed credentials inside a PostgreSQL transaction, upserts `tool_gateway_cell_admissions`, and returns `409 Conflict` if another account already holds the same target digest. Re-calling it when the current target digest is already admitted is idempotent (`already_admitted: true`); calling it after a reviewed key rotation updates the stored digest to the new key.
   - **Direct PostgreSQL SQL (break-glass / DB operator)**: In the parameterized SQL below, `$1` is that account's numeric ID. It supports both legacy plaintext rows (`credentials->>'api_key'`) and sealed rows (`credentials ? 'cell_key_ciphertext'` with a 64-hex `credentials->>'cell_target_digest'` and no plaintext `api_key`). The database computes the digest via `tool_gateway_target_digest(credentials, extra)` without returning credentials. Expect one affected row; zero means the account did not meet the eligibility predicate.

```sql
INSERT INTO tool_gateway_cell_admissions(account_id, target_digest, confirmed_at)
SELECT id, tool_gateway_target_digest(credentials, extra), now()
FROM accounts
WHERE id = $1 AND deleted_at IS NULL AND platform = 'anthropic' AND type = 'apikey'
  AND extra @> '{"tool_gateway_mode":true}'::jsonb
  AND coalesce(extra->>'cell_id','') <> ''
  AND coalesce(credentials->>'base_url','') <> ''
  AND (
    coalesce(credentials->>'api_key','') <> ''
    OR (
      credentials ? 'cell_key_ciphertext'
      AND NOT (credentials ? 'api_key')
      AND coalesce(credentials->>'cell_target_digest','') ~ '^[0-9a-f]{64}$'
    )
  )
ON CONFLICT (account_id) DO UPDATE
  SET target_digest = EXCLUDED.target_digest,
      confirmed_at = now();
```

   - **Fresh-empty-volume auto-admission boundaries**: During initial node sync (`POST /api/v1/admin/tool-gateway/cells/sync`), a cell item may set `fresh_empty_volume: true` to attest that a brand-new Cell was provisioned on a verified fresh/empty history volume. `sub2api` auto-inserts into `tool_gateway_cell_admissions` (`ON CONFLICT DO NOTHING`) **only** when **all** of the following hold simultaneously: (1) brand-new account creation (`matches == 0`), (2) `snapshot_only` is `false`, (3) a non-empty `api_key` is provided, and (4) `fresh_empty_volume` is `true`. Updates to existing accounts (`matches > 0`), credential/key rotations, backup restores, status-only snapshots, and offline export bundles **never** auto-admit and still require explicit operator reconciliation and admission.

Editing the origin, Cell ID or Cell key invalidates the match. Do not update an old route to point at a newly configured destination. Provision a separately verified account/Cell; a session pinned to the unavailable old destination must not follow it. A known same-Cell credential rotation still requires explicit reconciliation rather than silently treating a new key as equivalent.

## What persists

- Before a first POST goes out, PostgreSQL reserves the session digest and destination. The reservation is **not** a renewable route or a permanent customer claim. On a successful upstream response the gateway commits permanent customer ownership and the 30-day group route before exposing response content, then fills Redis. A first `count_tokens` refusal does not create either record. A committed route survives Redis eviction. There is no distributed SQL/Redis transaction.
- HTTP concurrency slots are distinct from Run occupancy. A `tool_use`, truncated stream, missing stop reason, or a lost Messages response does not immediately release the hold on the hot path or trigger failover. The admitted original session with a confirmed binding may continue on the same Cell. A successful terminal JSON response, an SSE terminal stop reason followed by `message_stop`, or an explicit Cell SSE `event: error` releases the matching POST fence (and for bound sub-scopes such as `auxiliary`/subagents, retains the parent hold while clearing only the sub-scope POST fence). Stateless side requests release their one-shot hold once the HTTP exchange finishes. To prevent abandoned `tool_wait` sessions, disconnected streams, or orphan posts from permanently exhausting a Cell's `max_scopes` capacity, the recurring `Prune()` worker reclaims stale holds under the per-session advisory lock once idle past bounded TTLs (`15m` provisional unconfirmed, `5m` already-`terminal_seen` with no fresh POST, `35m` active/`tool_wait` with no recent POST — exceeding AGW's `1900s` stream timeout and `10m` tool timeout) while leaving `tool_gateway_session_owners` and 30-day `tool_gateway_session_bindings` intact. Counting tokens never releases a Messages hold.
- For an unconfirmed first request with an unknown outcome, do not resend just because no lasting route exists. For outages, retire/drain the Cell, then use the private Node Admin/Cell controls to establish the exact run/owner outcome. If native history was created, reconcile its customer ownership **before** releasing a provisional hold. Do not infer termination from age, HTTP disconnect, or Redis TTL. If no authoritative outcome can be established, keep the hold and use a different clean Cell for a new conversation.
- After verified termination, an authorized operator may remove **only the inspected hold**, with the Cell offline and its admission disabled while reconciling. Match `account_id`, `target_digest` and `fence` exactly (e.g. `DELETE FROM tool_gateway_run_holds WHERE account_id=$1 AND target_digest=$2 AND fence=$3::uuid`); zero rows means the inspected state changed: stop, do not broaden the predicate. Leave `tool_gateway_session_owners` intact. Do not perform bulk releases or flush Redis. Re-admission requires the same checks above.

Rollback to an older binary removes these protections. Drain and disable the channels before rollback; keep the tables and volumes. A code merge or successful fixture test does not deploy, register, or qualify any real Cell.

## S3-07: registering and pausing nodes

A status-only item cannot change the account key, origin, membership, name or concurrency. A node reporting Ready does not clear an independently observed transport cooldown. `draining_inflight` and transient node/gateway readiness sync states (`gateway_unready`, `role_unhealthy`) suspend fresh scheduling; an already admitted Cell may finish the exact owner's already confirmed run hold while the Cell gateway continues to enforce its own fixed-exit and continuation fences. Hard blocks (`disabled`, `stopped`, `broken`, `isolation_failed`) reject all traffic. This does not admit another conversation or reassign a session.

Give every node a distinct, stable node ID and HTTPS origin. Duplicate origins or conflicting node identities are rejected, not merged. Before migration 256 resolve historical duplicate registrations manually with the Cell offline; the unique indexes deliberately fail on duplicates. Do not erase a binding or a hold to upgrade. Explicit registration or rotation requires the deployment's stable, operator-supplied TOTP encryption key (not an ephemeral development key). The sync writer seals the Cell API key using the existing AES-256-GCM mechanism; only the forwarding path opens it. Legacy plaintext rows are readable for compatibility and are sealed on the next explicit keyed registration; status-only traffic never rewrites credentials. Migrate each existing row with the same key before retiring its plaintext copy; safeguard older database backups separately. Stop before rolling back to a binary that cannot read sealed keys. Key rotation changes the target digest and requires explicit operator admission/reconciliation (`POST /api/v1/admin/accounts/:id/admit-cell` or manual SQL); existing-account updates and rotations never auto-admit even if `fresh_empty_volume` is set, and status-only/offline sync never authorizes traffic.

## EZL-01: Commercial Gateway deployment hygiene

ToolGateway channels never connect directly to Anthropic upstream; all business requests traverse `Node Ingress` with strict header allowlisting, disabled redirects, and `WithHTTPUpstreamPublicHostsOnly` unless explicitly opting into a named private Node Ingress IP via `SECURITY_URL_ALLOWLIST_ENABLED=true`, `SECURITY_URL_ALLOWLIST_ALLOW_PRIVATE_HOSTS=true`, and `SECURITY_URL_ALLOWLIST_UPSTREAM_HOSTS`. Production deployments must run `sub2api`, `postgres`, and `redis` with `TZ=UTC` (never a restricted host timezone such as `Asia/Shanghai`) and `SECURITY_URL_ALLOWLIST_ALLOW_INSECURE_HTTP=false`.

When deploying `sub2api` behind Nginx, Caddy, or another reverse proxy / load balancer, keep `security.trust_forwarded_ip_for_api_key_acl: false` (the default), strip untrusted `CF-Connecting-IP` at the edge proxy, and explicitly configure `server.trusted_proxies` to include both loopback and the Docker bridge gateway CIDR (for example `["127.0.0.1/32", "::1/128", "192.168.224.1/32"]`). Leaving `server.trusted_proxies` unset or omitting the Docker bridge gateway emits startup warnings and causes client IPs to collapse to the reverse proxy or bridge address; conversely, never configure an overly broad wildcard such as `0.0.0.0/0`, which allows untrusted callers to spoof `X-Forwarded-For` / `X-Real-IP`.
