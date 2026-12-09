ALTER TABLE tool_gateway_run_posts ADD COLUMN IF NOT EXISTS accepted BOOLEAN NOT NULL DEFAULT false;

UPDATE tool_gateway_run_posts AS p
SET accepted = true
FROM tool_gateway_run_holds AS h
WHERE p.account_id = h.account_id AND p.session_digest = h.session_digest
  AND p.fence = h.fence AND p.ordinal = h.accepted_order;
