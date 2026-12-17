-- Add allowed_client_os JSONB column to groups table.
-- Empty array [] means unrestricted (all client operating systems allowed).
-- Non-empty array restricts requests for this group to canonical values: windows, macos, linux.
ALTER TABLE groups
ADD COLUMN IF NOT EXISTS allowed_client_os JSONB NOT NULL DEFAULT '[]'::jsonb;

COMMENT ON COLUMN groups.allowed_client_os IS '允许访问此分组的客户端操作系统白名单（空数组表示不限制）：windows, macos, linux';
