-- A group/session has one winner. Do not cascade-delete the route on account
-- removal: a missing bound Cell means unavailable, never silently reassign.
-- Native Cell history can outlive a route. Never expire or reassign this
-- minimal ownership record when pruning group-specific 30-day bindings.
CREATE TABLE IF NOT EXISTS tool_gateway_session_owners (
    session_digest BYTEA PRIMARY KEY CHECK (octet_length(session_digest) = 32),
    user_id BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS tool_gateway_session_bindings (
    group_id   BIGINT NOT NULL,
    session_id VARCHAR(255) NOT NULL,
    user_id    BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (group_id, session_id)
);
CREATE INDEX IF NOT EXISTS idx_tool_gateway_session_bindings_expires_at
    ON tool_gateway_session_bindings (expires_at);
