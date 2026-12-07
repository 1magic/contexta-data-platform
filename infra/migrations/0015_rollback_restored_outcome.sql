-- 回滚账多了第五种结论：`restored`（续接）。
--
-- 原来那四种（complete / partial / refused / undone）都在描述同一件事：
-- **有人把一个版本从 A 退到 B**。它们共享一个隐含前提 —— B 是活的。
--
-- 而 `m17`（索引可重建性）要证明「旧批次里没有独占信息」，只能真 TRUNCATE
-- 三张索引表。清空那一刻，指针绑的那个批次就没了；而它**不可重建**：
-- 批次号 = hash(数据版本 : 语料指纹 : 编码器)，其中「数据版本」是 Nessie main，
-- 只要 raw 落过一批新数据它就是新的。
--
-- 于是每跑一次全量回归，服务就进入「自称有一版、检索什么都返回不了」的状态，
-- 而其余 29 项 DoD 全绿 —— 没有一个在看指针。这个状态在库里看起来完全正常。
--
-- 为什么单独一种 outcome，而不是复用 `complete`：
-- `complete` 带着「有个目标版本是活的」这个前提；续接恰恰相反 ——
-- 目标版本是被消灭之后**新造的**，它的评测证据是从上一版**继承**的（不是重评过）。
-- 混在一起，复盘时看到一条 complete 会以为有人主动回滚过。
ALTER TABLE ops.service_rollback
    DROP CONSTRAINT IF EXISTS service_rollback_outcome_ck;

ALTER TABLE ops.service_rollback
    ADD CONSTRAINT service_rollback_outcome_ck
        CHECK (outcome IN ('complete', 'partial', 'refused', 'undone', 'restored'));

COMMENT ON COLUMN ops.service_rollback.outcome IS
    'complete=三件都退 / partial=退了部分 / refused=一件没动 / undone=被后一次回滚撤销 / '
    'restored=没人退，指针绑的批次被索引重建销毁，续接到当前实际在服务的那一版';
