-- Conflicting historical registrations require operator reconciliation. Do not
-- delete an account, move its sessions, or grant admission in this migration.
CREATE OR REPLACE FUNCTION tool_gateway_sync_origin(origin text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
 SELECT regexp_replace(lower(rtrim(origin,'/')), ':443$', '')
$$;
CREATE UNIQUE INDEX IF NOT EXISTS idx_tool_gateway_node_cell ON accounts
 ((extra->>'node_id'), (extra->>'cell_id')) WHERE deleted_at IS NULL AND platform='anthropic' AND type='apikey' AND extra @> '{"tool_gateway_mode":true}'::jsonb AND coalesce(extra->>'node_id','') <> '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_tool_gateway_origin_cell ON accounts
 ((tool_gateway_sync_origin(credentials->>'base_url')), (extra->>'cell_id')) WHERE deleted_at IS NULL AND platform='anthropic' AND type='apikey' AND extra @> '{"tool_gateway_mode":true}'::jsonb;

-- Same digest as 254 before and after sealing a legacy key. A genuine key
-- change still invalidates admission; the sender's Ready bit cannot grant it.
CREATE OR REPLACE FUNCTION tool_gateway_target_digest(credentials jsonb, extra jsonb) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT AS $$
 SELECT CASE WHEN credentials ? 'cell_key_ciphertext' AND NOT credentials ? 'api_key' THEN
   CASE WHEN credentials->>'cell_target_digest' ~ '^[0-9a-f]{64}$' THEN decode(credentials->>'cell_target_digest','hex') END
 ELSE sha256(convert_to(coalesce(credentials->>'base_url',''),'UTF8') || decode('00','hex') ||
             convert_to(coalesce(extra->>'cell_id',''),'UTF8') || decode('00','hex') ||
             convert_to(coalesce(credentials->>'api_key',''),'UTF8')) END
$$;
