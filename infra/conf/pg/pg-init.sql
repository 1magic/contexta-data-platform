-- 组件私有库的一次性初始化。由 compose 里的 pg-init 服务在每次 `make up` 时执行，**必须幂等**。
--
-- 为什么不用 /docker-entrypoint-initdb.d：
--   那个目录只在**数据卷为空**的首次初始化时执行一次。本机 pg_data 卷早就初始化过了，
--   脚本放进去永远不会跑 —— 属于「看着配了、实际静默失效」，比报错难查得多。
--   一次性服务每次 up 都校验一遍，幂等，而且失败可见（容器非零退出）。
--
-- 为什么从「compose 的 entrypoint 里写 psql -c」改成单独一个 .sql 文件：
--   nessie 那一条的时候还行；再加一个库、一个角色、几条 GRANT 之后，
--   YAML 折叠标量 + bash 引号 + SQL 引号三层套在一起已经读不动了，
--   而且这个组合真的坏过一次（缩进更深 → 折叠标量保留真实换行 → bash 见行首 && 直接 syntax error）。
--   换成 psql -f：SQL 就是 SQL，不在 YAML 里数反斜杠，出错时报的也是行号。
--
-- 密码由 compose 传进来的 psql 变量 pwd 提供（`-v pwd=...` → 这里用 :'pwd' 引用），
-- 所以这个文件可以进版本库。改密码改 infra/.env 的 SQLMESH_DB_PASSWORD。

\set ON_ERROR_STOP on


-- ── 1. Nessie 的 version store 库 ────────────────────────────────────────────
-- Nessie 把 commit 图存这儿（objs / refs 两张表由它自己建）。
-- 默认 IN_MEMORY，容器一重启全部 tag / 全部 commit 历史全没。
--
-- CREATE DATABASE 不能出现在事务块里，也没有 IF NOT EXISTS 语法 ——
-- 只能用 psql 的 \gexec：先查再执行。这是不需要外部脚本的唯一写法。
SELECT 'CREATE DATABASE nessie'
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'nessie')\gexec


-- ── 2. SQLMesh 的 state 库 ───────────────────────────────────────────────────
-- 「计算的记忆」：决定下次谁要重跑。和 Iceberg 的 snapshot（数据的记忆）是两回事。
--
-- 为什么给它**独立的库**，而不是塞进 contexta 库的一个 schema：
--   · 边界强度不同。schema 级隔离靠「记得别 GRANT」，库级隔离靠「连不上」。
--     state 被业务角色改一下，后果不是报错而是**静默不重跑** —— 下游停在旧值谁都不知道。
--   · 可丢弃性不同。state 是可以整份丢掉的（这次就丢过两次：catalog 被清之后 state 还说「已部署」，
--     导致 bronze 视图根本不存在却毫无提示）。DROP DATABASE 比在业务库里 DROP SCHEMA 安全得多。
--   · 备份粒度不同。state 一份 pg_dump 就够，不该和业务数据捆在一起。
SELECT 'CREATE DATABASE sqlmesh'
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'sqlmesh')\gexec

-- PG 默认把 CONNECT 授予 PUBLIC —— 也就是**所有角色**都能连每一个库。
-- 不 revoke 的话，「业务角色读不到 state」只是没人去试，不是做不到。
REVOKE CONNECT ON DATABASE sqlmesh FROM PUBLIC;


-- ── 3. state 的专用角色 ──────────────────────────────────────────────────────
-- 它和 contexta_model 的权限方向**正好相反**，所以必须是两个角色：
--   contexta_model   能写业务表，绝不该能改 state（改 state = 让下游不重跑）
--   contexta_sqlmesh 能重建自己的记忆，绝不该能写业务表
-- 合成一个角色的那天，这个边界就没了。
SELECT 'CREATE ROLE contexta_sqlmesh LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE'
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'contexta_sqlmesh')\gexec

-- 每次 up 都同步一次密码：改 .env 之后不需要手工 ALTER，也不会出现
-- 「.env 改了但库里的密码还是旧的」这种对不上的状态。
ALTER ROLE contexta_sqlmesh WITH LOGIN PASSWORD :'pwd';

-- 只要两件事：进得去、能在这个库里建 schema。
-- SQLMesh 自己的迁移会 CREATE SCHEMA state 再建 5 张表 —— schema 归它，表归它。
-- 除此之外什么都没给：这个角色在 contexta 库上零权限（连 USAGE 都没有），
-- 这一条由 DoD（m8）反向验证，不靠自觉。
GRANT CONNECT, CREATE ON DATABASE sqlmesh TO contexta_sqlmesh;


-- ── 4. Dagster 的 run storage 库 ─────────────────────────────────────────────
-- 「控制面的记忆」：哪个 run 跑过、什么时候、结果如何、daemon 心跳。
-- 之前是 .dagster/history/runs.db（SQLite）：单进程能用，`dagster-webserver` +
-- `dagster-daemon` 两个进程同时打开同一个 SQLite 会锁争用甚至损坏文件。
-- 上 daemon 之前必须先换掉，这不是优化，是前置条件。
--
-- 和 sqlmesh 库一样给**独立库**：控制面的记忆整份可以丢（丢了只是看不到历史 run，
-- 数据面不受影响），DROP DATABASE 比在业务库里删一堆表干净。
--
-- 角色先建，库的 OWNER 直接给它：PG 15 起 public schema 归 pg_database_owner，
-- 只有库 owner 能在里面建表。用「建库 + 事后 GRANT public schema」也能通，
-- 但那需要 \c 切库、多一步、而且 GRANT 漏了就变成启动时才报错。
SELECT 'CREATE ROLE contexta_dagster LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE'
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'contexta_dagster')\gexec

ALTER ROLE contexta_dagster WITH LOGIN PASSWORD :'dag_pwd';

SELECT 'CREATE DATABASE dagster OWNER contexta_dagster'
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'dagster')\gexec

REVOKE CONNECT ON DATABASE dagster FROM PUBLIC;
GRANT CONNECT ON DATABASE dagster TO contexta_dagster;
