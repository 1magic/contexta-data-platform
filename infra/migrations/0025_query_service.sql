-- MPP 查询服务（ADR 0016）：查询任务状态、审计日志、专用只读角色。
--
-- contexta_query 是查询服务的 PG 身份：能读写自己的两张表，对 ops/gov/idx 只读，
-- 不能写其他业务表、不能 DDL、看不见 mig 账本。

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'contexta_query') THEN
        CREATE ROLE contexta_query LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '__QUERY_PASSWORD__';
    ELSE
        ALTER ROLE contexta_query WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '__QUERY_PASSWORD__';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE contexta TO contexta_query;
GRANT USAGE ON SCHEMA ops, gov, idx TO contexta_query;
GRANT SELECT ON ALL TABLES IN SCHEMA ops, gov, idx TO contexta_query;

CREATE TABLE IF NOT EXISTS ops.query_job (
    query_id   text PRIMARY KEY,
    sql        text NOT NULL,
    status     text NOT NULL DEFAULT 'submitted',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    row_count  bigint,
    result_size_bytes bigint,
    result_key text,
    error_message text,
    trace_id   text,
    user_id    text,
    client_ip  text,
    timeout_seconds int NOT NULL DEFAULT 60,
    max_rows   int NOT NULL DEFAULT 10000,
    result_jsonb jsonb
);

CREATE TABLE IF NOT EXISTS ops.query_audit_log (
    audit_id bigserial PRIMARY KEY,
    query_id text NOT NULL REFERENCES ops.query_job(query_id) ON DELETE CASCADE,
    event_at timestamptz NOT NULL DEFAULT now(),
    event_type text NOT NULL,
    details jsonb
);

-- 查询服务只操作自己的两张表
GRANT INSERT, UPDATE, SELECT ON ops.query_job TO contexta_query;
GRANT INSERT, SELECT ON ops.query_audit_log TO contexta_query;
GRANT USAGE, SELECT ON SEQUENCE ops.query_audit_log_audit_id_seq TO contexta_query;

CREATE INDEX IF NOT EXISTS query_job_status_created_idx ON ops.query_job(status, created_at DESC);
CREATE INDEX IF NOT EXISTS query_audit_log_query_id_idx ON ops.query_audit_log(query_id);

-- 未来新迁移在这些 schema 下建的表同样可被查询角色只读
ALTER DEFAULT PRIVILEGES IN SCHEMA ops, gov, idx GRANT SELECT ON TABLES TO contexta_query;
