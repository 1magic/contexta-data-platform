-- 三个 schema 的分工，是「服务态」的全部边界。
--
--   ops  运行记录：谁在什么时候跑了什么、结果如何
--   gov  治理：PII 策略、契约违规、租户策略
--   idx  服务态索引：chunk 向量 / 词法 / 审计 / HITL
--
-- 这条边界的作用：PG 里的脏索引只可能是某次 build_index 干的，
-- Iceberg 里的脏数据只可能是某次 sqlmesh apply 干的，两边各有各的证据。

CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS gov;
CREATE SCHEMA IF NOT EXISTS idx;

COMMENT ON SCHEMA ops IS '运行记录。结构归 data-platform，data-model 只对其中 3 张表有受限写权限。';
COMMENT ON SCHEMA gov IS '治理：PII 策略、契约违规、租户策略。';
COMMENT ON SCHEMA idx IS '服务态索引。只由 data-platform 写，data-model 完全无权限。';
