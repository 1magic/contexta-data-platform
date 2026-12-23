# 表清单（契约冻结）

> 版本：v1.0 · 2026-12-04
> 依据：`data-platform-build-plan-v1` §4.1（存储分权）/ §4.2（Iceberg 侧）/ §4.3（PG 侧）
> 状态：**已签字**。改动这份文件 = 改契约，按 ADR 流程走。

## 这份文件是什么

计划 P0 的出门条件之一是「9 + 11 张表清单签字」。签字的意思不是「我同意」，
而是：**从今往后，任何一张表的增删改名，都要先改这里**。

它同时是判断进度的尺子。没有它，每次问「做到哪了」都得重新考古一遍
——这已经发生过一次：2026-12-04 定位进度时，花了半小时翻代码才数清到底有几张表。

---

## 零、分权原则（唯一一句）

> **能被重算的放 PG，不能被重算的放 Iceberg。**

| | Iceberg（MinIO + Nessie） | PostgreSQL |
|---|---|---|
| 放什么 | raw / bronze / silver / gold 的全部明细与聚合 | 检索索引、运行状态、发布指针、审计、治理策略 |
| 是不是真相 | **是**。数据对不对，以它为准 | **不是**。索引可从 Iceberg 重建，状态可重放 |
| 谁写 | 仅 data-model（raw 由接入作业提交，其余由 SQLMesh 经 Trino 写） | 仅 data-platform（各服务按表受限写入） |
| 回滚方式 | 切 snapshot 或 branch | 切 release_pointer + 重建索引 |

推论（决定了后面所有争议的裁法）：**PG 里的表随时可以删库重建，Iceberg 里的不行。**
所以「要不要加一张 PG 表」永远比「要不要加一张 Iceberg 表」便宜——
但也正因为便宜，PG 侧最容易长出没人管的表。

---

## 一、Iceberg 侧（数据真相，9 张）

计划 §4.2 点名 9 张。下表第 5 列是本仓实际名字——**计划里的名字是示意名，不强制对齐**（见 ADR 0001-D1）。

| # | 计划表名 | 实际表名 | SQLMesh kind | 分区 | 写入者 | 状态 |
|---|---|---|---|---|---|---|
| 1 | `raw.raw_doc_asset` | `raw.doc_asset` | EXTERNAL | `ingest_date` | 接入作业（PyIceberg） | ✅ 已落地 |
| 2 | `raw.raw_record_event` | `raw.record_event` | EXTERNAL | `event_date` | 接入作业（PyIceberg） | ✅ 已落地 |
| 3 | `bronze.bronze_doc_asset` | `bronze.doc_asset` | FULL | — | SQLMesh | ✅ 已落地 |
| 4 | `bronze.bronze_record_event` | `bronze.record_event` | FULL | — | SQLMesh | ✅ 已落地 |
| 5 | `silver.silver_record_fact` | `silver.record_current` | INCREMENTAL_BY_UNIQUE_KEY | — | SQLMesh | ✅ 已落地（口径见 ADR 0001-D2） |
| 6 | `gold.gold_support_kpi` | — | FULL | `metric_date` | SQLMesh | ⬜ **待建**（不阻塞上层） |
| 7 | `silver.silver_knowledge_section` | — | FULL | `doc_date` | SQLMesh | ⬜ **待建**（等 P2 标题树） |
| 8 | `silver.silver_document_chunk` | `silver.doc_chunk` | FULL | — | SQLMesh | ✅ 已落地（窄版，见 ADR 0002-D4） |
| 9 | `silver.silver_evidence_anchor` | `silver.evidence_anchor` | FULL | —（未分区，ADR 0002-D5） | SQLMesh | ✅ 已落地 |

### 计划外的第 10 张：`bronze.doc_text`

计划里没有这张表，但它是必需的：整条链上原本没有任何一层存过**正文**
（raw / bronze / silver 全是元数据），没有正文就没有切片、没有索引、没有答案。

它落在 bronze 而不是新开 namespace 的理由：分层按「谁加工过」分，不按「谁写入」分。
字节解成可读文本，那就是 bronze 的语义。

它是 **EXTERNAL**——纯 SQL 算不出正文（要读 S3 字节、解 HTML、以后还要 OCR），
只能由 Python 作业写，SQLMesh 只声明只读。代价是 SQLMesh 看不见它的变化，
刷新必须由编排层 restate。

### `evidence_anchor` 为什么要独立成表（2026-12-04 已拆出）

它是**唯一一张不做就会让上层返工的表**，所以排在索引和 RAG 骨架之前先做完。

原来的 `silver.doc_chunk` 把锚点内联成一个字符串列：`object_uri#chars=0-186`。
这在 P1 够用，但它是错的终态——PDF 的正确锚点是**页码 + 坐标**，不是全局字符偏移；
而且一个 chunk 跨两页时需要**两个**锚点才谈得上完整定位，字符串单列在结构上表达不了 N:1。

如果先做 RAG API，API 就会按「锚点是字符串」来写。等 P2 换锚点形态，
要同时改四处：表结构、API 返回格式、索引里的 evidence 字段、评测集里
`evidence_id` 的格式。四处一起改，就是计划 §0.5 说的「回头重做」。

拆成独立表之后，locator 存 `{"kind":"chars","start":0,"end":186}`，
P2 加 `page` / `bbox` 只是**加一个 key，不改表结构**。

`silver.doc_chunk.anchor` 这一列保留但已标废弃，P2 拆完删——保留一个发布周期是为了不让
m9 的断言和产品改动同时发生，那会让人分不清「断言不严」还是「结构在变」。

---

## 二、PG 侧（服务态，可重建：计划 12 张 + 计划外 5 张）

计划 §4.3 标题写「11 张」，但清单逐行点名的实际是 12 张
（`pii_policy` 与 `tenant_policy` 被合写在了一行）。本文件按 12 张定稿，见 ADR 0001-D3。
第 13–17 行是计划外的：`idempotency_key` / `eval_report` / `chat_log` / `bad_case` /
`cdc_producer_state`。

| # | 表 | 关键列 | 写模式 | 落地 | 状态 |
|---|---|---|---|---|---|
| 1 | `ops.ingest_state` | source_id, partition_key, cursor_id, cursor_updated_at, cursor_token, last_batch_id, consecutive_failures | upsert | M1 | ✅ 已落地（CDC 源用 `cursor_token` 存落地对象 key） |
| 2 | `ops.run_evidence` | run_id, source_id, batch_id, stage, status, rows_*, snapshot_id, nessie_ref | append | M1 | ✅ 已落地 |
| 3 | `gov.contract_violation` | id, source_id, contract, failed_field, severity, payload | append | M1 | ✅ 已落地 |
| 4 | `gov.pii_policy` | level, action, role_matrix, retention | upsert | M1 | ⬜ 待建 |
| 5 | `gov.tenant_policy` | tenant_id, role_matrix, retention | upsert | M1 | ⬜ 待建 |
| 6 | `idx.chunk_embedding` | chunk_id, index_release_id, embedding_model, vec vector(1024) | append + 版本列 | M3 | ✅ 已落地（**P1 后补**；加 7 个定位列与 text 冗余，与词法表逐列对齐，见 ADR 0005-D6 / 0003-D4） |
| 7 | `idx.chunk_lexical` | chunk_id, text, text_bigm, normalized_idents, index_release_id | append + GIN | M3 | ✅ 已落地（**P1 先做**；去 text_bigm、加 4 个定位列，见 ADR 0003-D2/D4） |
| 8 | `idx.index_release` | index_release_id, data_release_id, embedding_model, chunk_count, state | append | M3 | ✅ 已落地（`ready` 全库唯一，见 ADR 0003-D3） |
| 9 | `ops.release_manifest` | release_id, digest, components(jsonb), data_snapshot_id, stages | append（不可变） | M4 | ✅ 已落地（**P2 先做**；`stages` 换成 `eval_report_id` + `redlines`——发布时就得写死回滚阈值，见 ADR 0006-D3） |
| 10 | `ops.release_pointer` | env, release_id, updated_by | upsert（原子切换） | M4 | ✅ 已落地（env 作主键，服务每请求现查，不缓存，见 ADR 0006-D4） |
| 11 | `ops.audit_event` | event_id, actor, role, action, object, evidence_refs, release_id, trace_id | append | M4 | ⬜ 待建 |
| 12 | `ops.hitl_task` | task_id, action, payload, trigger_reason, status, approved_by | upsert | M4 | ⬜ 待建 |
| 13 | `ops.idempotency_key` | key(PK), scope, request_hash, status, response | upsert（抢-执行-回填） | P1（计划外） | ✅ 已落地（ADR 0004） |
| 14 | `ops.eval_report` | eval_report_id, golden_set_size, metrics(jsonb), passed, index_release, embedding_model, judge_name, top_k, llm_name | append | P2（计划外） | ✅ 已落地（ADR 0006-D2。后四列是「尺子」：换编码器 / 换判据 / 换窗口 / 换生成侧，各自改变指标数值但指标名不变。`index_release` 是第五把尺子，见下） |
| 15 | `ops.chat_log` | trace_id(PK), question, answer, refused/degraded(+理由), cited_ids(jsonb), retrieval(jsonb), mode, release_id, origin, elapsed_ms, tokens | append（**不可改**） | P2（计划外） | ✅ 已落地（ADR 0007。`retrieval` 存当次检索快照 —— 没有它就无法证明「同一个问句当时返回了别的东西」） |
| 16 | `ops.bad_case` | bad_case_id(PK), trace_id(FK), source, severity, status, note | upsert（状态可流转） | P2（计划外） | ✅ 已落地（ADR 0007。`UNIQUE(trace_id, source)` 让规则每天扫一遍也不长重复行） |
| 17 | `ops.cdc_producer_state` | source_id(PK), log_file, log_pos, snapshot_done, updated_at | upsert | P2（计划外） | ✅ 已落地（CDC producer 的 binlog 位点，跨宿主机/容器共享；与 `ops.ingest_state.cursor_token` 是两层游标） |

### `ops.eval_report.index_release`：第五把尺子，也是第一把「量对象的尺子」

前四列（`embedding_model` / `judge_name` / `top_k` / `llm_name`）记的都是**用什么量**。
这一列记的是**量的是什么** —— 这份分数评的是哪一个索引批次。

前四次是同一个失效形态：对象没变、尺子换了，指标名不变、数值不可比，
于是门禁把「换尺子」报成「涨了 / 退步」。这一次方向相反：**尺子没变，对象变了**。

2026-12-09 实际撞上的那条链：

- 手上唯一一份不带 `:replay` 的干净报告（`eval_20261209_055356_hybrid@full`）
  是在数据 `d4d4dacd` 上跑出来的；
- 当天回归跑完（m10 真跑 `ingest_all`），数据前进到 `f8a5b425`，索引重建出新批次；
- 要发布的 manifest 钉的是**新批次**，而证据来自**旧数据**；
- 报告里没有任何一列能看出这件事 —— 「用 A 批次的证据发布 B 批次」查不出来，
  而它不报错、不红，`checklist` 也照样判「评测证据 ✓」。

可空而不是回填：历史报告确实不知道自己评的是哪个批次，回填是**猜**，
而这一列存在的意义就是「不猜」。`NULL` = 不知道。
真正的判据不是「这列有没有值」，是「这份报告能不能为这个批次作证」——
所以 `check_eval_evidence()` 只要求**新报告**有值，老报告缺了是事实，不是缺陷。

### 计划外的第 13 张：`ops.idempotency_key`（B9 要求，清单漏了）
计划 §6.6 的 B9 明文要求「`idempotency_key` 落库」，但 §4.3 的 12 张表里没有它的位置。
落到 `ops.idempotency_key`，理由见 ADR 0004：幂等是**唯一约束**问题，不是日志问题 ——
用 append 的 `ops.audit_event` 查重，唯一性只在代码里成立，并发下必穿帮。

这是**计划自身的缺口**，不是「顺手加一张表」：能力是计划点名的，落点计划没给。
所以补的动作仍然走契约流程（先改清单 → 再写迁移 → 再补 verify）。

### 计划外的第 15、16 行（表清单行号）：`ops.chat_log` 与 `ops.bad_case`

计划 C8 要求六指标「每条写清分母」，C10 要求「差评 / 拒答落库，带 trace_id 可回放」，
但 §4.3 的 12 张表里没有请求记录的位置 —— 第三次遇到「点了名字没给落点」
（前两次是 `idempotency_key` 和 `eval_report`）。

同理，CDC producer 的 binlog 位点（`ops.cdc_producer_state`）也是计划外的第 17 行：
它必须跨宿主机/容器共享，放本地文件会出现「宿主机跑一次、容器看不到位点」的双游标。

两张表分开而不是合成一张，理由是**性质不同**：

- `chat_log` 是**事实**，append-only。一次问答一行，写下去就不再改。
  能被改写的台账，读出来的每个结论都要打折扣；
- `bad_case` 是**待办**，有 `status` 要流转。它是「有人要动手」的清单，
  和「当时发生了什么」是两个问题。

合一张的后果：差评要 UPDATE 那行事实记录，于是「这次请求发生了什么」
和「后来谁对它有过意见」混在同一行 —— 时间不同、主体也不同（一个系统、一个人）。

`chat_log.retrieval` 这列值得单独说：它存当次检索到的块（`chunk_id` + 分数，**不含正文**）。
没有它，"用 trace_id 复现"能做到的极限是再跑一遍，而那证明的是「现在是这个结果」，
证明不了「当时是那个结果」。见 ADR 0007-D2 / D4。

### 计划外的第 14 张：`mig.schema_migration`

迁移自己的元表（version / checksum / applied_at）。计划不会列它，因为没有迁移机制
就没有「迁移」这件事本身。它必须在，但**谁都不许业务代码读它**。

### 计划外的第 15 项：`sqlmesh` schema（工具托管）

SQLMesh 的 state（模型指纹、快照、已执行区间、audits 历史）存在 PG 的 `sqlmesh`
schema 里。**不是我们设计的表，是工具托管的**——别手改、别写迁移，只做备份。

它带来一个约束：state 丢了等于失去增量水位，重跑会全量重算（能自愈但慢）。
这也是把 state 放 PG 而不是放文件的理由之一：`pg_dump` 的备份范围天然包含它。

---

## 三、现状汇总（2026-12-04）

| 侧 | 计划 | 已落地 | 待建 |
|---|---|---|---|
| Iceberg | 9 | 7（+ 1 计划外） | 2 |
| PG | 12 | 8（+ 4 计划外） | 4 |

**按落地里程碑拆：**

| 里程碑 | 要求的表 | 完成度 |
|---|---|---|
| M1（P0 地基） | raw×2 + ops/gov×5 | 5/7 |
| M2（P1 薄切） | bronze×2 + silver_record_fact + gold×1 | 3/4 |
| M3（P2 加深） | section + chunk + anchor + idx×3 | 5/6 |
| M4（P3 发布） | ops×4 | 2/4 |

**合计 15/21。**（2026-12-04 更正：之前记的 16 是数错了 —— 把计划外的
`idempotency_key` 算进了计划内。里程碑表逐项相加是 5+3+5+2 = 15，与清单对得上。
计划外的 4 张 PG 表（`idempotency_key` / `eval_report` / `chat_log` / `bad_case`）
不计入这个分母，它们各有自己的 ADR。）

一句话读法：**地基基本齐了，越往后越空。** M3 那 6 张里只剩一张欠着：
`knowledge_section` 等 P2 的标题树。

索引三张（`index_release` / `chunk_lexical` / `chunk_embedding`）都提前做了 ——
计划把它们排在 M3，但检索链路是 P1 的门。先做不返工的原因现在有了实证：
`chunk_embedding` 的定位列与词法表**逐列对齐**，批次账那套代码一行没改就复用了
（只在 `release_id` 的哈希里加了编码器名，见 ADR 0005-D5）。
如果当时把两张表设计成不同形状，加法就是「改批次账 + 改融合 + 改引用拼装」三处。

真正的欠账只有一处，而且已经在 2026-12-04 处理掉：`evidence_anchor` 已从 chunk 里拆出来。
它排在索引和 RAG 骨架之前做的理由只有一个 —— **上层一旦建在「锚点内联」的窄版形态上，
P2 就要连着改四处**。现在拆完了，上层可以放心建。

---

## 四、命名对照（计划名 ↔ 实际名）

只列有差异的。**没有差异的表不要往这张表里加**，否则它会变成第二份清单。

| 计划 | 实际 | 差异 | 裁法 |
|---|---|---|---|
| `raw.raw_doc_asset` | `raw.doc_asset` | 去掉了重复的 `raw_` 前缀 | 采用实际名（ADR 0001-D1） |
| `raw.raw_record_event` | `raw.record_event` | 同上 | 采用实际名 |
| `bronze.bronze_doc_asset` | `bronze.doc_asset` | 同上 | 采用实际名 |
| `bronze.bronze_record_event` | `bronze.record_event` | 同上 | 采用实际名 |
| `silver.silver_record_fact` | `silver.record_current` | 名不同 + 口径不同 | 采用实际名，补列待 gold 时评估（ADR 0001-D2） |
| `silver.silver_document_chunk` | `silver.doc_chunk` | 缺 section_id / tokens | **暂不补**，等消费者出现（ADR 0002-D4） |

命名规则（写进 ADR）：**namespace 已经表达了层，表名不再重复前缀。**
`raw.doc_asset` 而不是 `raw.raw_doc_asset`，`silver.doc_chunk` 而不是 `silver.silver_document_chunk`。

---

## 五、维护约定

- 加表：先改本文件 → 再写模型 / 迁移 → 再补 verify。**顺序不能反**，
  反了就会出现「库里有表、没人知道它算不算契约」。
- 删表：先在本文件标 `@deprecated(until=...)`，留一个发布周期，再删。
- 改列：`data-model` 改模型 → `data-platform` 读 `information_schema` 的地方会自动跟；
  但如果那一列被写死了（比如 m10 的 EXPECTED_ASSETS），verify 会红——**红了就改，别改回去**。
