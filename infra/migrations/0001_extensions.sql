-- PG 侧扩展。原则：能用就用，不能用不阻塞启动。
--
-- 注意 pg_bigm（中文二元组检索）：pgvector/pgvector:pg16 这个镜像里**没有**，
-- 需要自己编译或在 P2 换成自建镜像。现在不装，避免迁移在第一行就失败；
-- 索引方案见架构文档「检索链路」，到时候是加一个镜像层，不是改这里的顺序。

CREATE EXTENSION IF NOT EXISTS pgcrypto;   -- gen_random_uuid / digest，用于 run_id、指纹
CREATE EXTENSION IF NOT EXISTS vector;     -- P1 建 chunk_embedding 的 HNSW 索引时用
