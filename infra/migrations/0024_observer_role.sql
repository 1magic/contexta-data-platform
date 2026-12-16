-- 只读观测角色（ADR 0015）：给 Grafana/观测脚本读取运行态，不允许写、DDL、看迁移账本。
--
-- 和 contexta_model 的关系：model 角色能写 ops 的三张表但没有 idx/发布表；
-- observer 正好相反：只读 ops/gov/idx，一条写权限都没有，也看不见 mig 记账表。
-- 不要为了「图省事」把 observer 塞进业务角色，或给 PUBLIC 放开。

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'contexta_observer') THEN
        CREATE ROLE contexta_observer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '__OBSERVER_PASSWORD__';
    ELSE
        ALTER ROLE contexta_observer WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '__OBSERVER_PASSWORD__';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE contexta TO contexta_observer;

GRANT USAGE ON SCHEMA ops, gov, idx TO contexta_observer;
GRANT SELECT ON ALL TABLES IN SCHEMA ops, gov, idx TO contexta_observer;

-- 未来新迁移在这些 schema 下建的表同样可被观测角色只读，不需要每次补 GRANT。
ALTER DEFAULT PRIVILEGES IN SCHEMA ops, gov, idx GRANT SELECT ON TABLES TO contexta_observer;

-- 明确不授予：mig schema（迁移账本）、任何 INSERT/UPDATE/DELETE/DDL。
