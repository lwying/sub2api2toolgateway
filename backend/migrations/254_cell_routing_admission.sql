-- Empty by design on upgrade. Trusting old account rows or historical usage
-- is not evidence of clean/reconciled native history. See deploy/toolgateway.md.
-- The three UTF-8 fields are NUL-delimited (JSONB text cannot contain NUL).
-- Stock PostgreSQL sha256 requires no extension. Do not expose the key.
CREATE OR REPLACE FUNCTION tool_gateway_target_digest(credentials jsonb, extra jsonb) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT AS $$
 SELECT sha256(convert_to(coalesce(credentials->>'base_url',''),'UTF8') || decode('00','hex') ||
               convert_to(coalesce(extra->>'cell_id',''),'UTF8') || decode('00','hex') ||
               convert_to(coalesce(credentials->>'api_key',''),'UTF8'))
$$;
CREATE TABLE IF NOT EXISTS tool_gateway_cell_admissions (
    account_id BIGINT PRIMARY KEY,
    target_digest BYTEA NOT NULL UNIQUE CHECK (octet_length(target_digest)=32),
    confirmed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE tool_gateway_session_bindings ADD COLUMN IF NOT EXISTS target_digest BYTEA;
ALTER TABLE tool_gateway_session_bindings ALTER COLUMN session_id TYPE VARCHAR(256);
-- Only dedicated requests use the 256th byte. Other protocols retain their existing validator.
ALTER TABLE usage_logs ALTER COLUMN session_id TYPE VARCHAR(256);

-- One unbounded-in-time hold per real destination. Absence of a terminal
-- response is not permission to release it. Each authorized POST gets a fence.
CREATE TABLE IF NOT EXISTS tool_gateway_run_holds (
    account_id BIGINT PRIMARY KEY,
    target_digest BYTEA NOT NULL UNIQUE,
    group_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    session_digest BYTEA NOT NULL UNIQUE,
    fence UUID NOT NULL,
    fresh_hold BOOLEAN NOT NULL DEFAULT true,
    provisional BOOLEAN NOT NULL
);
