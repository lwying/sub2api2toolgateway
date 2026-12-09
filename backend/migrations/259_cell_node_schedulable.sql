UPDATE accounts
SET extra = jsonb_set(extra, '{node_schedulable}', 'false'::jsonb, true),
    schedulable = true
WHERE extra->>'tool_gateway_mode' = 'true'
  AND schedulable = false
  AND NOT (extra ? 'node_schedulable')
  AND coalesce(extra->>'sync_reason', '') NOT IN ('', 'ready')
  AND NOT (auto_pause_on_expired AND expires_at IS NOT NULL AND expires_at <= now());
