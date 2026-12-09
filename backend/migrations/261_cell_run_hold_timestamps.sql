-- Track activity timestamps on ToolGateway run holds and in-flight POST fences
-- so Prune() can safely reclaim orphaned/abandoned holds without relaxing
-- single-request refusal/failover semantics on the hot path.
ALTER TABLE tool_gateway_run_holds
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

ALTER TABLE tool_gateway_run_posts
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS idx_tool_gateway_run_holds_updated_at
    ON tool_gateway_run_holds(updated_at);
