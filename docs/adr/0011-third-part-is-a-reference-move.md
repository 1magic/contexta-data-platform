# ADR 0011：回滚的第三件是「移动引用」，回收的前提是「退得回去」

- 状态：已采纳（2026-12-07）
- 影响范围：`data-platform/serve/nessie.py`（新，薄适配层）/ `serve/rollback.py`（加数据侧 + 补偿 + 回滚账）/ `serve/recycle.py`（新）/ `infra/migrations/0014_service_rollback.sql`（新）/ `verify/m25_rollback.py`（⑨ 重写、⑩ 新增）/ `verify/m26_recycle.py`（新）/ `data-model/lakehouse/catalog.py`（`assign_ref` 修 body）/ `data-platform/infra/Makefile`（29 → 30 项；`rollback` → `svc-rollback`）
- 相关：ADR 0009（退役而非删除）、ADR 0010（回滚是两道门）、`infra/README.md` 坑 68–73 / 待办 16 / 待办 33

## 背景

ADR 0010 之后，回滚能退两件：发布指针、索引批次。第三件（数据）当时记成「已知缺口」，
理由是：

> 索引行自带 `text` 和 char 区间，服务答得对，所以不需要退数据。

那句话不算错，但它把**能否做到**偷换成了**是否需要**。而「是否需要」应该由做出来之后的人判断，
不该由做不到的人宣布。这一轮把第三件补上，过程中有三个结论推翻了原来的假设。

---

## D1：表的历史在 Nessie 的 commit 里，不在 Iceberg 的 snapshot 里

动手前先做实验，三步全反直觉：

| 试的 | 结果 |
|---|---|
| `SELECT … FOR TIMESTAMP AS OF …` 查 `silver.doc_chunk` | `NOT_SUPPORTED: Views do not support versioning` —— 它是**视图** |
| 查物理表 `sqlmesh__silver.silver__doc_chunk__…` 的 `$snapshots` | **只有 1 条** |
| 把 Nessie main assign 到 30 个 commit 之前，再查同一句 SQL | `346` → **`339`**，视图定义一字未改 |

第二条是关键：SQLMesh 用 CREATE OR REPLACE 建表，每次重建都是一张新快照表，
Iceberg 自己那份历史被截断。而 Nessie 的 commit log 有两千多条，它记的是
「这张表 → 哪个 metadata 文件」的映射历史。

**所以：回滚数据 = 移动一个引用，不重写任何东西。** 这和 ADR 0009「退役而非删除」
是同一个思路，也是这个项目里少见的完全可逆的写操作。真要「重写数据」的话，
只追加的湖仓根本没有「退」这个动作，只有「再写一批修正」——那是另一个语义。

## D2：先 PG，后 Nessie —— 两个中间态不等价

三件套做不到原子（PG 和 Nessie 是两个存储），所以必然有一个中间态。两个方向的中间态：

    中间态 A（索引已退、数据未退）：旧索引 + 新数据 → 引用按 anchor_id 查新数据，
        只追加使得旧锚点还在 → 点得开。**可用。**

    中间态 B（索引未退、数据已退）：新索引 + 旧数据 → 新锚点不在旧数据里 →
        citations 全剔 → **拒答**。

所以顺序固定：PG（一个事务内改指针 + 索引批次）→ Nessie（assign）。反过来做的话，
只要 Nessie 那步慢几秒，服务就在拒答，而「回滚」这个词让人以为它本该是变好的过程。

**判据：拆不开的事务，要按「哪一半坏掉时服务还活着」来排序，不是按「哪一半看起来更重要」。**

## D3：回滚前必须打 tag，否则「可逆」是假的

`lakehouse/refs.py` 早就这么做了（`-y` 时自动打 `pre_rollback_*`），这一轮沿用。
原因一句话：**回滚之后原位置只剩一个 hash，而 hash 不能当 ref 用**（引用名得字母开头）。
不打 tag 的回滚，回程票当场作废。

这条也解释了为什么「回滚是三件、不是两件」：只退指针和索引的话，"回去"这件事
在 PG 里是两行 UPDATE，随时可反；一旦加上数据，反方向就必须靠 tag 或靠记 hash。

## D4：`assign_branch` 一直没有 body，所以 `make rollback` 从来没跑通过

打算复用时先去读 `lakehouse/catalog.py`，发现：

```python
_http("PUT", f"/v1/trees/{kind}/{name}?expectedHash={expected}&hash={to_hash}")   # 旧
```

body 是空的。Nessie 0.110.1 对它的回答是 `400 assignReference.assignTo: must not be null`。

也就是说 `make rollback HASH=…`（→ `refs rollback` → `assign_branch`）**一次都没成功执行过**。
它看起来一直有：命令在、帮助在、⚠️ 警告文案写得比谁都全，只有真正移动指针的那一行少了个 body。
平时没人走这条路，等到真需要回滚的那天才发现。

修法是把 `Reference` 放进 body、query 只留并发保护。教训有两条：

1. **复用不是把调用改个名字，得先证明被复用的那个真的跑得通。** 差点因为「它存在」就信了。
2. 报错说的 `assignTo must not be null` 会把人引向「在 body 里加 assignTo 字段」，
   于是往 `/v2` 上试、往 `{"assignTo": {...}}` 上试，全都不对 —— 因为缺的是 body 本身。
   **报错说的是它没收到东西，不说它收到了看不懂的东西。**

## D5：回收的判据不是「省空间」，是「删了还能重建」

语料 144 块，索引 428 行（3 倍）。删掉多余批次本身是好事，但「删掉还回得来」需要一个前提：
能从 manifest 的 `data_snapshot_id` 重建那一批。而重建要求「能按旧 commit 读数据」——
正是 D1 那件事。

所以这两件必须一起做，顺序也不能反：先有数据侧能退，回收才是删除而不是销毁。
反过来会有一个窗口：批次删了，而旧 commit 上的数据还读不到，那时「重建」只是一句话。

`suggest/plan` 的四类保护集各有理由：当前 ready（删了当场没索引）、指针指向的
（删了立刻 dangling）、最近 `keep` 个被顶掉的、以及**删完必须还剩至少 1 个可回目标**。
最后一条是硬约束：不满足就整批不删，不是一个一个删到刚好 ——
「删了 3 个才发现第 4 个不该删」的半途状态比不删更难收拾。

## D6：manifest 不删，索引批次可删

`ops.release_manifest` 是发布历史（账），`idx.chunk_lexical/embedding` 是可再生产物。
回收只删后者。于是会出现「manifest 在、批次不在」的行，`targets()` 把它列出来并标
`blocked_by = "manifest 指向的索引批次不在库里"` —— **它不消失**。

这条是 ADR 0009 的延伸：账留痕，服务可用，是两件不同的事。

## D7：回滚要记账，记的是每件单独的结果

新增 `ops.service_rollback`，`parts` 里逐件写 `ok / skipped / failed / compensated`。
不写一个总体的 `success` 布尔 —— 三件套会失败成各种半途的样子（数据退了索引没退、
索引退成功而数据 409），每一种的处置完全不同，压成一个布尔等于把处置权丢了。

`skipped` 也必须单独一类：「数据本来就在那个版本上」既不是成功也不是失败。
把它说成 ok，「三件都退了」这句话就失去意义；说成 failed，人会去修一件本来正确的事。

---

## 后果

- `make verify` 29 → **30 项**；`make svc-rollback ROLLBACK=check|list|history|to <rel>`；
  `make recycle RECYCLE=plan|apply`。**`rollback` 这个目标名归 data-model 的分支级回退**
  （同名时 Make 只 warning 一句就静默覆盖，见坑 71）。
- `state()` 多了 `parts`：`{pointer, index, data}`。`data_lag` 从「已知缺口」变成
  「一个可修的状态」——措辞跟着改，因为前者会被记进待办，后者会被敲命令。
- 仍然没做：**回滚不校验「数据文件还在」**。assign 只改引用，它不看 MinIO 里的文件是否被
  GC 掉。当前的防线是 `_probe_data()` 真查一次 Trino（查不出来就自动退回），
  但这只覆盖 `doc_chunk` / `evidence_anchor` 两张表。
- 仍然没做：`recycle.apply()` 是全库操作，DoD 跑它就是真回收 —— 不可逆（要恢复只能重建）。
  这在本地开发库上是可接受的，真上生产需要一个「只回收某时间之前」的开关。
