-- Nessie 语义落地：版本锚点从「一个可寻址的整数」改成「引用名 + 不可变 commit hash」。
--
-- 为什么改（都在本机 Nessie 0.110.1 上验过，不是推断）：
--   · Nessie 的 Iceberg REST catalog 只返回**当前快照**，表历史在 Nessie 的 commit log 里；
--   · **hash 不能当引用名**：GET /iceberg/v1/<64位hash>/... → 400
--     "Reference name must start with a letter"；
--   · 于是「按 snapshot_id 直达历史」不存在，回放只能「换一个具名引用去读」。
--
-- 结论落成三句话：
--   ① 锚点是 (ref, hash) 二元组 —— hash 不可变、ref 可移动，只记一个都定位不回来；
--   ② snapshot_id 仍然写，但它只在「某个引用上下文内」有意义 → 降级为诊断值；
--   ③ 读历史前必须先有具名 tag / branch，所以「回滚前先打 tag」不是好习惯，是硬规矩。
--
-- 这次**只加列、不删列**：snapshot_id 还能帮你在一个 commit 里认出是哪个数据文件，
-- 删掉是纯损失。降级靠 COMMENT 表达，不靠 DROP COLUMN。

ALTER TABLE ops.ingest_state
    ADD COLUMN IF NOT EXISTS last_ref         text NOT NULL DEFAULT 'main',
    ADD COLUMN IF NOT EXISTS last_commit_hash text;

ALTER TABLE ops.run_evidence
    ADD COLUMN IF NOT EXISTS nessie_ref         text NOT NULL DEFAULT 'main',
    ADD COLUMN IF NOT EXISTS nessie_commit_hash text;

-- 约束写成 DO 块：ALTER TABLE ADD CONSTRAINT 没有 IF NOT EXISTS，
-- 而这个执行器是 autocommit、按语句生效，迁移必须可重入（见 migrate.py 的说明）。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ingest_state_last_hash_hex') THEN
        ALTER TABLE ops.ingest_state
            ADD CONSTRAINT ingest_state_last_hash_hex
            CHECK (last_commit_hash IS NULL OR last_commit_hash ~ '^[0-9a-f]{64}$');
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ingest_state_last_ref_name') THEN
        ALTER TABLE ops.ingest_state
            ADD CONSTRAINT ingest_state_last_ref_name
            CHECK (
                last_ref ~ '^[A-Za-z][A-Za-z0-9._/-]*$'
                AND last_ref !~ '[/.]$'
                AND position('..' in last_ref) = 0
            );
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_evidence_hash_hex') THEN
        ALTER TABLE ops.run_evidence
            ADD CONSTRAINT run_evidence_hash_hex
            CHECK (nessie_commit_hash IS NULL OR nessie_commit_hash ~ '^[0-9a-f]{64}$');
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'run_evidence_ref_name') THEN
        ALTER TABLE ops.run_evidence
            ADD CONSTRAINT run_evidence_ref_name
            CHECK (
                nessie_ref ~ '^[A-Za-z][A-Za-z0-9._/-]*$'
                AND nessie_ref !~ '[/.]$'
                AND position('..' in nessie_ref) = 0
            );
    END IF;
END
$$;

-- 引用名的规则不是我们自己定的，抄的 Nessie：字母开头，只能含字母数字和 . / _ -，
-- 不能以 / 或 . 结尾，不能含 '..'。约束里留个注释钉住来源，免得以后有人放宽它。

COMMENT ON COLUMN ops.ingest_state.last_ref IS
    'Nessie 引用名（branch/tag）。水位指向「这个引用的那一刻」，不是全局某一刻。';
COMMENT ON COLUMN ops.ingest_state.last_commit_hash IS
    '该引用的 commit hash（64 位 hex）。不可变；配合 last_ref 才能定位回读位置。';
COMMENT ON COLUMN ops.ingest_state.last_snapshot_id IS
    '诊断值：仅用于在该 commit 内定位数据文件，**不是回放地址**。回放用 last_ref + last_commit_hash。';

COMMENT ON COLUMN ops.run_evidence.nessie_ref IS
    '本次运行落盘后所在的 Nessie 引用。跨仓回查的锚点之一（另一半是 nessie_commit_hash）。';
COMMENT ON COLUMN ops.run_evidence.nessie_commit_hash IS
    '本次运行落盘后该引用的 commit hash。Nessie 的 commit 是全局的——一个 hash 描述的是'
    '「那一刻整个湖仓长什么样」，所以它还能回答「这批数据进来时，其他表是什么状态」。';
COMMENT ON COLUMN ops.run_evidence.snapshot_id IS
    '诊断值：仅用于在该 commit 内定位数据文件，**不是回放地址**。回放用 nessie_ref + nessie_commit_hash。';

-- 权限不用动：0004 授的是表级 SELECT/INSERT/UPDATE，新列自动在内。
-- 这也是那条白名单的额外好处——加列不会不小心开出新的写口子。
