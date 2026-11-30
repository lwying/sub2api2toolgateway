-- Persist each dispatched POST separately. A refused overlap must not steal an
-- accepted POST's fence, and late output must not clear a later Run generation.
ALTER TABLE tool_gateway_run_holds ADD COLUMN IF NOT EXISTS accepted_order BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tool_gateway_run_holds ADD COLUMN IF NOT EXISTS terminal_seen BOOLEAN NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS tool_gateway_run_posts (
    ordinal BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    fence UUID NOT NULL UNIQUE,
    account_id BIGINT NOT NULL REFERENCES tool_gateway_run_holds(account_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_tool_gateway_run_posts_account ON tool_gateway_run_posts(account_id);
