-- 受限角色：把「结构归平台、数据归生产者」这句话变成数据库能强制执行的事实。
--
-- 这个角色是 data-model 的接入作业用的。它拿到的权限刻意只有三张表：
--   ops.ingest_state        SELECT/INSERT/UPDATE
--   ops.run_evidence        SELECT/INSERT/UPDATE
--   gov.contract_violation  SELECT/INSERT
-- 拿不到的东西（故意的）：
--   · 任何 DDL —— 迁移永远只有 data-platform 能跑
--   · 任何 DELETE —— 运行记录不许删，要清就归档
--   · idx 全部 —— 服务态索引跟数据侧无关
--
-- 别等出事了再补：第 3 天接入作业要记游标，那时才建角色就会被逼着给超级权限。

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'contexta_model') THEN
        CREATE ROLE contexta_model LOGIN PASSWORD '__MODEL_PASSWORD__';
    ELSE
        ALTER ROLE contexta_model WITH LOGIN PASSWORD '__MODEL_PASSWORD__';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE contexta TO contexta_model;

GRANT USAGE ON SCHEMA ops, gov TO contexta_model;
GRANT SELECT, INSERT, UPDATE ON ops.ingest_state        TO contexta_model;
GRANT SELECT, INSERT, UPDATE ON ops.run_evidence        TO contexta_model;
GRANT SELECT, INSERT         ON gov.contract_violation  TO contexta_model;
GRANT USAGE, SELECT          ON SEQUENCE gov.contract_violation_id_seq TO contexta_model;

-- 没有任何语句授予 idx / DDL / DELETE。这是白名单，不要改成默认放开。
