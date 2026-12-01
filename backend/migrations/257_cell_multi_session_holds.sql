-- Support multi-session scoped_sessions Cells (up to max_scopes concurrent session holds per Cell)
-- while preserving 1-hold-per-Cell default when accounts.extra->>'max_scopes' is absent.
ALTER TABLE tool_gateway_run_posts ADD COLUMN IF NOT EXISTS session_digest BYTEA;
UPDATE tool_gateway_run_posts p
SET session_digest = h.session_digest
FROM tool_gateway_run_holds h
WHERE p.session_digest IS NULL AND p.account_id = h.account_id;
DELETE FROM tool_gateway_run_posts WHERE session_digest IS NULL;
ALTER TABLE tool_gateway_run_posts ALTER COLUMN session_digest SET NOT NULL;

DO $$
DECLARE
    fk_name text;
    uq_name text;
    pk_cols int2[];
BEGIN
    FOR fk_name IN
        SELECT c.conname
        FROM pg_constraint c
        WHERE c.conrelid = 'tool_gateway_run_posts'::regclass
          AND c.contype = 'f'
          AND c.conname <> 'fk_tool_gateway_run_posts_hold'
    LOOP
        EXECUTE format('ALTER TABLE tool_gateway_run_posts DROP CONSTRAINT %I', fk_name);
    END LOOP;

    FOR uq_name IN
        SELECT c.conname
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
        WHERE c.conrelid = 'tool_gateway_run_holds'::regclass
          AND c.contype = 'u'
          AND array_length(c.conkey, 1) = 1
          AND a.attname = 'target_digest'
    LOOP
        EXECUTE format('ALTER TABLE tool_gateway_run_holds DROP CONSTRAINT %I', uq_name);
    END LOOP;

    SELECT c.conkey INTO pk_cols
    FROM pg_constraint c
    WHERE c.conrelid = 'tool_gateway_run_holds'::regclass
      AND c.contype = 'p';

    IF pk_cols IS NULL OR array_length(pk_cols, 1) <> 2 THEN
        IF EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conrelid = 'tool_gateway_run_posts'::regclass
              AND conname = 'fk_tool_gateway_run_posts_hold'
        ) THEN
            ALTER TABLE tool_gateway_run_posts DROP CONSTRAINT fk_tool_gateway_run_posts_hold;
        END IF;
        ALTER TABLE tool_gateway_run_holds DROP CONSTRAINT IF EXISTS tool_gateway_run_holds_pkey;
        ALTER TABLE tool_gateway_run_holds ADD CONSTRAINT tool_gateway_run_holds_pkey PRIMARY KEY (account_id, session_digest);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'tool_gateway_run_holds'::regclass
          AND conname = 'chk_tool_gateway_run_holds_target_digest_len'
    ) THEN
        ALTER TABLE tool_gateway_run_holds
            ADD CONSTRAINT chk_tool_gateway_run_holds_target_digest_len CHECK (octet_length(target_digest) = 32);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'tool_gateway_run_posts'::regclass
          AND conname = 'fk_tool_gateway_run_posts_hold'
    ) THEN
        ALTER TABLE tool_gateway_run_posts
            ADD CONSTRAINT fk_tool_gateway_run_posts_hold
            FOREIGN KEY (account_id, session_digest)
            REFERENCES tool_gateway_run_holds(account_id, session_digest)
            ON DELETE CASCADE;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_tool_gateway_run_posts_account_session ON tool_gateway_run_posts(account_id, session_digest);
