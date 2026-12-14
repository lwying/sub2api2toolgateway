# ToolGateway cell admission and recovery

ToolGateway is opt-in for Anthropic API-key accounts. The configured HTTPS Node Ingress origin, `extra.cell_id`, and Cell API key together identify the destination. The customer key is **not** the Cell key. A dedicated group has Cell members and no ordinary members. A mixed group sends new traffic to ordinary accounts; existing Cell routes stay pinned. No group fallback authorizes a Cell POST.

## Before enabling a Cell

1. Drain the old gateway and stop all writers that do not enforce session ownership. Apply the normal migrations. Admission is **empty by default**, including on upgrade. Older versions did not record authoritative native-history owners. Usage logs, an empty cache and missing billing records are not proof that a volume is clean.
2. Identify the specific node, Cell, bound key and history volume through the private administrative plane. Admit only a fresh/verified-empty volume, or one whose retained sessions have been authoritatively reconciled to the same customer ownership records. If that proof is unavailable, keep the account disabled and use a clean Cell. Do not remove old history to make a check pass. Do not register aliases of one Cell as separate destinations.
3. As an authorized database operator, explicitly register the **one reviewed account**, not its group or the whole installation. In the parameterized SQL below, `$1` is that account's numeric ID. The database computes the digest without returning credentials. Expect one inserted row; zero means no new admission was made.

```sql
INSERT INTO tool_gateway_cell_admissions(account_id, target_digest)
SELECT id, tool_gateway_target_digest(credentials, extra)
FROM accounts
WHERE id = $1 AND deleted_at IS NULL AND platform = 'anthropic' AND type = 'apikey'
  AND extra @> '{"tool_gateway_mode":true}'::jsonb
  AND coalesce(extra->>'cell_id','') <> '' AND coalesce(credentials->>'api_key','') <> ''
  AND coalesce(credentials->>'base_url','') <> ''
ON CONFLICT DO NOTHING;
```

Editing the origin, Cell ID or Cell key invalidates the match. Do not update an old route to point at a newly configured destination. Provision a separately verified account/Cell; a session pinned to the unavailable old destination must not follow it. A known same-Cell credential rotation still requires explicit reconciliation rather than silently treating a new key as equivalent.

## What persists

- Before a first POST goes out, PostgreSQL reserves the session digest and destination. The reservation is **not** a renewable route or a permanent customer claim. On a successful upstream response the gateway commits permanent customer ownership and the 30-day group route before exposing response content, then fills Redis. A first `count_tokens` refusal does not create either record. A committed route survives Redis eviction. There is no distributed SQL/Redis transaction.
- HTTP concurrency slots are distinct from Run occupancy. A `tool_use`, truncated stream, missing stop reason, or a lost Messages response does not immediately release the hold on the hot path or trigger failover. The admitted original session with a confirmed binding may continue on the same Cell. A successful terminal JSON response, an SSE terminal stop reason followed by `message_stop`, or an explicit Cell SSE `event: error` releases the matching POST fence (and for bound sub-scopes such as `auxiliary`/subagents, retains the parent hold while clearing only the sub-scope POST fence). Stateless side requests release their one-shot hold once the HTTP exchange finishes. To prevent abandoned `tool_wait` sessions, disconnected streams, or orphan posts from permanently exhausting a Cell's `max_scopes` capacity, the recurring `Prune()` worker reclaims stale holds under the per-session advisory lock once idle past bounded TTLs (`15m` provisional unconfirmed, `5m` already-`terminal_seen` with no fresh POST, `35m` active/`tool_wait` with no recent POST — exceeding AGW's `1900s` stream timeout and `10m` tool timeout) while leaving `tool_gateway_session_owners` and 30-day `tool_gateway_session_bindings` intact. Counting tokens never releases a Messages hold.
- For an unconfirmed first request with an unknown outcome, do not resend just because no lasting route exists. For outages, retire/drain the Cell, then use the private Node Admin/Cell controls to establish the exact run/owner outcome. If native history was created, reconcile its customer ownership **before** releasing a provisional hold. Do not infer termination from age, HTTP disconnect, or Redis TTL. If no authoritative outcome can be established, keep the hold and use a different clean Cell for a new conversation.
- After verified termination, an authorized operator may remove **only the inspected hold**, with the Cell offline and its admission disabled while reconciling. Match `account_id`, `target_digest` and `fence` exactly (e.g. `DELETE FROM tool_gateway_run_holds WHERE account_id=$1 AND target_digest=$2 AND fence=$3::uuid`); zero rows means the inspected state changed: stop, do not broaden the predicate. Leave `tool_gateway_session_owners` intact. Do not perform bulk releases or flush Redis. Re-admission requires the same checks above.

Rollback to an older binary removes these protections. Drain and disable the channels before rollback; keep the tables and volumes. A code merge or successful fixture test does not deploy, register, or qualify any real Cell.

## S3-07: registering and pausing nodes

A status-only item cannot change the account key, origin, membership, name or concurrency. A node reporting Ready does not clear an independently observed transport cooldown. `draining_inflight` and transient node/gateway readiness sync states (`gateway_unready`, `role_unhealthy`) suspend fresh scheduling; an already admitted Cell may finish the exact owner's already confirmed run hold while the Cell gateway continues to enforce its own fixed-exit and continuation fences. Hard blocks (`disabled`, `stopped`, `broken`, `isolation_failed`) reject all traffic. This does not admit another conversation or reassign a session.

Give every node a distinct, stable node ID and HTTPS origin. Duplicate origins or conflicting node identities are rejected, not merged. Before migration 256 resolve historical duplicate registrations manually with the Cell offline; the unique indexes deliberately fail on duplicates. Do not erase a binding or a hold to upgrade. Explicit registration or rotation requires the deployment's stable, operator-supplied TOTP encryption key (not an ephemeral development key). The sync writer seals the Cell API key using the existing AES-256-GCM mechanism; only the forwarding path opens it. Legacy plaintext rows are readable for compatibility and are sealed on the next explicit keyed registration; status-only traffic never rewrites credentials. Migrate each existing row with the same key before retiring its plaintext copy; safeguard older database backups separately. Stop before rolling back to a binary that cannot read sealed keys. Key rotation changes the target digest and requires the existing independent admission/reconciliation process; channel registration never authorizes traffic by itself.

## EZL-01: Commercial Gateway deployment hygiene

ToolGateway channels never connect directly to Anthropic upstream; all business requests traverse `Node Ingress` with strict header allowlisting, disabled redirects, and `WithHTTPUpstreamPublicHostsOnly` unless explicitly opting into a named private Node Ingress IP via `SECURITY_URL_ALLOWLIST_ENABLED=true`, `SECURITY_URL_ALLOWLIST_ALLOW_PRIVATE_HOSTS=true`, and `SECURITY_URL_ALLOWLIST_UPSTREAM_HOSTS`. Production deployments must run `sub2api`, `postgres`, and `redis` with `TZ=UTC` (never a restricted host timezone such as `Asia/Shanghai`) and `SECURITY_URL_ALLOWLIST_ALLOW_INSECURE_HTTP=false`.
