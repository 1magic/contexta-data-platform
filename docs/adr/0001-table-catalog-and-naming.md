# ADR 0001：表清单冻结与命名规范

- **状态**：已采纳
- **日期**：2026-12-04
- **相关**：`docs/table-catalog.md`、ADR 0002（证据锚点）

## 背景

计划 P0 的出门条件是「9 + 11 张表清单签字、13 个 schema 里入湖那 7 个先落地、
asset key 命名写进 ADR」。前两项拖到现在才做，第三项一直没做。

拖出来的具体代价是可以量化的：2026-12-04 定位项目进度时，为了回答「到底有几张表、
做到哪一步」，翻了代码、Trino、PG 三处才数清——半小时。而没有 ADR 的后果更隐蔽：
同一个东西有两种叫法（计划叫 `raw_doc_asset`，代码叫 `doc_asset`），
每次对照计划都要在脑子里做一次映射，映射错了就会得出「这个还没做」的错误结论。

## 决策

### D1：namespace 已经表达层，表名不再重复前缀

**选定**：`raw.doc_asset`，而不是 `raw.raw_doc_asset`；`silver.doc_chunk`，而不是
`silver.silver_document_chunk`。

**理由**：`raw.raw_doc_asset` 里第一个 `raw` 是 namespace，第二个 `raw` 什么信息都没增加。
重复前缀在写 SQL 时是纯噪音（`select * from raw.raw_doc_asset`），
而在别名场景下会诱发简写混乱（`raw r` 还是 `r`？）。

**代价**：计划文档里的名字和实际名字对不上，需要一个映射表。这张表在
`docs/table-catalog.md` §四，而且明确规定**只列有差异的**——否则它会变成第二份清单，
两份迟早不同步。

**替代方案（未采纳）**：把代码改成计划的名字。不采纳的理由是收益为零、成本不为零：
改了要动模型名、契约引用、verify 断言、编排层 asset key，而 `raw.doc_asset`
在语义上和 `raw.raw_doc_asset` 完全等价。

### D2：保留 `silver.ticket_current`，不用计划里的 `silver.ticket_fact`

**选定**：表名保留 `ticket_current`；计划要求的关键列 `product_line` / `resolved_at`
在补 gold 指标时一并评估。

**理由**：`ticket_fact` 这个名字承诺了「事实表」的语义（一行一个业务事件、可累加），
而这实做的是一工单一行**当前态**（迟到事件不回写、重开只更新状态）。名字叫 fact
会让人以为可以按它做增量累加，那是错的。

**代价**：和计划文档的名称不一致，靠 §四的映射表兜。

**待办**：`gold_support_kpi` 需要按 `product_line` 分组，届时若 `ticket_current`
没有这一列，要么从事件 payload 里抽、要么在 silver 里补。**现在不做**——
gold 还没开始，现在补列等于猜它要什么。

### D3：PG 侧定稿为 12 张，不是 11 张

**选定**：`gov.pii_policy` 与 `gov.tenant_policy` 各算一张，总数 12。

**理由**：计划 §4.3 标题写「11 张」，但清单里把这两张策略表合写在了一行。
按「一张表一行」数，是 12。这不是计划的错，是计数口径没写清——正因如此才需要 ADR 定死，
否则以后每次数表都要吵一次「算 11 还是 12」。

**代价**：和计划标题的数字不一致。已在本 ADR 与表清单里双处标注，不留悬念。

另外两个计划外但不可省的：
- `mig.schema_migration`：迁移机制的元表，没有它就没有「迁移」这件事。
- `sqlmesh` schema：工具托管，不设计、不手改、不写迁移，只做备份。

### D4：bronze 用 `FULL`，偏离计划的 `INCREMENTAL_BY_TIME_RANGE`

**选定**：`bronze.doc_asset` / `bronze.ticket_event` 保持 `kind FULL`。

**理由**：bronze 干的活是「把 append-only 的 raw 收成一 asset 一行」——这是一个
**跨分区的状态收敛**（取 `ingested_at` 最新），不是「处理某个时间区间的增量」。

计划给的增量语义是按 `ingest_date` 分区推进，但「哪个版本最新」这件事没有时间边界：
一个迟到 3 天的旧版本接入时，它落在旧分区里，增量只跑新分区就永远收敛不到它。
要做对，增量实现必须额外维护「同一 asset 的历史版本」这份状态，而这份状态本身就等于全量。

Stage 0 的数据量（几万行）下，FULL 重算几秒钟。**用 FULL 换「任何时刻能重放出一样的结果」
是划算的**——这和 `silver.doc_chunk` 选 FULL 是同一个理由。

**代价**：数据量上去之后 FULL 会变慢。触发重估的条件写死在这里：**bronze 单表超过
50 万行，或单次重算超过 30 秒**，就回来重开这个 ADR。

## 后果

- 表清单成为唯一真相。改表先改它，顺序不能反（反了会出现「库里有表、没人知道它算不算契约」）。
- 命名差异被收敛到一张只有 6 行的映射表里，不再散落在对话和记忆里。
- `docs/table-catalog.md` §三 的「M1 6/7、M2 3/4、M3 1/6、M4 0/4」成为一个可对账的数字。
  它不要求立刻补齐，但要求**每次声称完成某阶段时，这个数字得对得上**。

## 未决

1. `gold_support_kpi` 的 `product_line` 从哪来（见 D2 的待办）。
2. 计划说「13 个 schema 里入湖那 7 个先落地」——这 7 个具体是哪 7 个，计划里没逐一列。
   目前的实际是 4 个 Iceberg namespace（raw / bronze / silver / gold，其中 gold 是空的）
   + 4 个 PG schema（gov / idx / mig / ops，其中 idx 是空的）。**这条我不自己编，
   留作下次和计划对表时一起定。**
