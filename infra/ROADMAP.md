# 下一阶段优化路线图

> 和手册一样：文件住在这里，讲的是**整个工作区**（两个仓）。理由同手册开头——根目录不是仓，
> 放那儿两个仓都不管它。
>
> 来源：**两类**外部对标——① agent 平台（Multica / Dify / DeepSeek Harness），
> ② 成熟大数据平台（DataWorks / Databricks / Microsoft Fabric）。
> 状态：**规划，未动手**。本文件不修改任何现有代码。
>
> **2026-12-09 精简**：原 O 组 / F 组逐项核查后，大部分是「原生已有」或「触发式」，
> 已从落地清单移出（去向见 §5）。
>
> **2026-12-10 优先级调整（本次）**：**平台能力优先，AI 能力后置。**
> 新增 **P0 · 大数据平台能力（B 组）** 和 **P2 · AI 友好能力（A 组 · 暂缓）**；
> 原 D 组四项保留，但从「最高优先」降为 **P1**。
> 排序依据是**依赖关系**，不是热度：AI 能力建立在「有真实数据、数据可度量」之上，
> 先做等于拿合成语料调参。

---

## 0. 它和手册「下一步」的区别

| | 手册 §下一步（36 条） | 这份 |
|---|---|---|
| 来源 | 从 Contexta 自己的计划推出来 | 从两类外部系统对标引入 |
| 回答什么 | 计划里剩下的做到哪了 | 计划里没有、外面已有的，要不要拿 |
| 现状 | 大部分已划掉；剩的卡在样本量和第二台机器 | B 组 / D 组未开始；A 组暂缓；其余已撤销或触发式 |
| 关系 | 地基 | 增量；不冲突、不覆盖 |

两份清单不要互相引用成一团：**手册管「计划内」，这份管「计划外」**。
做完一项，在这里划掉，同时在手册「当前状态」加一行——那时它就成了平台的事实。

---

## 1. 决策框架（三条不变量 + 一条核查口径）

任何优化项都不得越过：

1. **写入边界**：Iceberg 全部表归 `data-model`，PG 全部表归 `data-platform`。
   跨仓只过 catalog 表 + Dagster asset key。agent 运行时**不得**直接写 Iceberg。
2. **契约先行**：改表先改 `data-model/docs/table-catalog.md` + ADR，再改实现。
   顺序反了就是老毛病——改壳不改芯。
3. **发布门不自动化**：评测证据 + 人工批准是现在最值钱的机制。
   不做自动发布，不把 judge 交给 agent 循环。

**核查口径（2026-12-09 四次踩坑后固化）**：提出一个优化项之前，先查两件事——
**① 原生（SQLMesh / 自有机制）已经做到了哪一步？② 谁消费？**

| 查完的四种结局 | 怎么处理 |
|---|---|
| 原生已有 + 有消费者 | 只补消费入口，不重造（D-01 血缘端点） |
| 原生已有 + 无消费者 | 撤销（O-02 inbox / O-03 pipelines） |
| 原生没有 + 有消费者 | 落地（D-02 DQ / D-03 水位展示 / D-04 owner） |
| 原生没有 + 无消费者 | 触发式，只记触发条件（O 组其余 + F 组） |

**重心结论**：Contexta 是地基，dsh 是可选的上层交互，顺序不能反。
可复现、可审计的数据生产 Contexta 赢（契约冻结 + 逐字节可复现 + 回归门）；
探索性多步 agent 任务 dsh 赢（轨迹回放 + 技能扩展 + 人在环）。
一旦「真相」依赖会话事件流，前三者同时失效——所以 dsh 只走外围 MCP，不吸收运行时本体。

**成熟度结论**：Contexta 不是「功能少」，是**纵深不对**——
在写入边界 / 发布回滚 / 可复现证据上做到极致，但数据接入面、非结构化解析、治理落点、
可观测性，以及「数据本身的度量」几乎空白。
所以下一阶段先补 **B 组（平台能力）**，再补 **D 组（度量）**，AI 能力放 **P2**。

---

## 优先级总览（2026-12-10 调整）

| 优先级 | 组 | 主题 | 为什么在这个位置 |
|---|---|---|---|
| **P0** | B 组 | 大数据平台能力补齐 | 没有它，平台只能跑合成数据、只有明细没有治理 |
| **P1** | D 组 | 数据可度量（DQ / 新鲜度 / 血缘 / 字典） | P0 的「证明层」；只读、不碰写入边界 |
| **P2** | A 组 | AI 友好能力（rerank / 语义切分 / 生成质量 / agent） | 依赖 P0 的真实数据面和 P1 的度量；先做等于拿噪声调参 |
| **P3** | O/F 组 | 触发式 | 有真实消费者或条件出现再做（见 §5） |

一句话：**先把「数据平台」补齐，再谈「AI 友好」。**
现在能跑通 RAG，靠的是合成语料 + mock 编码器 + mock 生成；
真正决定「AI 是否友好」的，是数据接不接得进来、解得开、量得清、治得住。

---

## P0 · 大数据平台能力补齐（B 组 · 最高优先）

> 原则不变：先查原生 / 自有机制，再问谁消费。B 组每一项都必须有真实消费者，
> 不是「成熟平台有所以我们也要有」。共同约束：**不破坏写入边界**。

### B-01 非结构化解析扩面（PDF / DOCX / OCR）

**现状**：`parse/extract.py` 只认 text / markdown / html；pdf / docx 一律 `unsupported_format`。
**目标**：引入 `docling` 或 `unstructured` 做版面还原与表格抽取；`parser` 字段继续带版本号，
解析失败仍落一行 `parse_status`。
**判据**：一份真 PDF → `bronze.doc_text` 有正文且 `parse_status=ok`；
`evidence_anchor` 能落到页 / 坐标；坏文件仍留痕、可被数出来。
**不做**：自研 PDF 解析器；先只接一个库，不并行上两套。

### B-02 真实数据源连接器

**现状**：`sources/` 全是 `seed_*`，连接器只有 S3。
**目标**：把 `SourceSpec` 的连接器类型抽出来（S3 / JDBC / HTTP API / 文件上传），
凭据用 `credential_ref` 引用，**不写进 YAML**。
**判据**：新增一个非 S3 源只改 YAML + 一个 connector 实现，接入主链路不改；
secret 不出现在 data-model 的任何文件里。
**不做**：50+ 源广度；实时流式 CDC（红线，见 §4）。

**进展（2026-12-10）**：已落地 `s3` / `postgres` / `mysql`（业务库行 → `record_event`），
`credential_ref` 走 `CONTEXTA_CRED_*` 环境变量；**业务库 CDC 冷链路**（binlog → 落地 JSONL →
`raw.*_change` → silver 当前态）已落地，producer 位点存 `ops.cdc_producer_state`；
HTTP API / 文件上传待做。

### B-03 gold 层 + knowledge_section

**现状**：`gold.gold_support_kpi`、`silver.silver_knowledge_section` 待建（table-catalog #6 / #7）。
**目标**：按 `table-catalog.md` 落地。gold 提供业务聚合；section 提供标题树 / 段落结构。
**判据**：gold KPI 与 silver 明细对得上；按 section 能检索到块；两表都进 `make verify`。
**前置**：B-01（section 需要版面 / 标题信息）。

### B-04 治理落点（三张 PG 表 + 一次复核）

**现状**：`gov.pii_policy` / `gov.tenant_policy` / `ops.audit_event` 待建。
`ops.hitl_task` 在 `table-catalog.md` 里也标了待建，但 **§5.1 的 O-02 已裁定不新建**——
`ops.bad_case` 已经是唯一的待办表。这里按 ROADMAP 的裁定走，顺手把 table-catalog 的
那一行标成 `@deprecated`（或补一句「待办统一用 bad_case」），别让两份文档继续打架。

**目标**：先建这三张表 + 只读查询入口；策略执行与租户隔离可以后置。
**判据**：PII / 租户策略有地方存；审计事件可查；写权限仍只给 data-platform 的受限角色。
**不做**：完整 RBAC / ABAC / 租户隔离——那是 F-01 的触发式项（见 §5.2），这里只做落点。

### B-05 可观测性后端

**现状**：OTel 三段 span 已埋但**默认丢弃**；只有失败告警 webhook。
**目标**：接一个 OTel exporter（Tempo / Jaeger / OTLP 任选），加基础 metrics
（接入延迟、plan 时长、写入行数、失败率），dashboard 用现成 Grafana。
**判据**：一次 ingest 能在 trace 里看到三段 span；一个 plan 的时长能在 metrics 里查；
失败率能从 dashboard 看。
**不做**：自研监控平台；不把 metrics 写进业务库。

### B-06 部署稳态与备份恢复

**现状**：单机 compose；daemon 单实例；state 可重建但没有例行演练；14 张 0 行空壳物理表。
空壳表已有 `make tablegc`（plan/apply）与 `make verify-shell`；清理待本地栈可用时执行。
**目标**：先把部署机跑稳（重启自恢复、`pg_dump` + Nessie 元数据备份），
并执行空壳表清理。
**判据**：部署机重启后 daemon 自动恢复；一次备份能恢复到新环境；空壳表可枚举、可安全删除（`verify-shell` 通过）。
**触发**：单节点真跑不动时才上 k8s / 异步 worker（O-07 的触发条件不变）。

### B 组不做

- 自研解析器 / DQ 引擎 / 监控平台；
- 在 CI 里自动部署生产（保留人工发布门）；
- 为「平台感」加没人用的看板或目录 UI。

---

## 2. P1 · 数据可度量（D 组）

> 从原来的「最高优先」降为 P1：它们是 P0 的证明层，但前提是真实数据先接进来。
> 四项仍可并行，且全部只读、不碰写入边界。

| 编号 | 优化项 | 来源 | 碰哪层 | 前置 |
|---|---|---|---|---|
| D-01 | 列级血缘（复用 SQLMesh 原生） | Databricks UC / DataWorks 数据地图 | `serve` 只读端点现算；**不落库** | 无 |
| D-02 | 数据质量规则（复用 SQLMesh audit） | DataWorks DQ / Fabric Purview | 配 audit + 结果落 PG，**不造规则引擎** | 无（可借 D-01 端点看影响范围） |
| D-03 | 新鲜度水位 | Databricks SDP / DataWorks 运维中心 | 展示层；只读两个现成水位 | 无 |
| D-04 | 数据字典与 owner（复用模型描述） | DataWorks 数据地图 / Fabric OneLake | 读 SQLMesh 现成描述 + **只补 owner** | D-01（共用只读入口） |

四项共同约束：**只读，不碰写入边界**。设计前提是「只证明、不控制」——
一旦某项实现需要写业务库或 Iceberg，说明跑偏了，回去改设计，不是加权限。

### D-01 · 列级血缘

**现状（实测）**：SQLMesh 0.236.4 已有完整血缘——
`column_dependencies()` 现算列级依赖，web/LSP 层封装 `create_lineage_adjacency_list`
（递归、CTE、external 断链）和 `/api/lineage/{model}/{column}` 端点。
缺的只是 Contexta 自己的消费入口：compose 没起 `sqlmesh ui`/LSP，`serve/api.py` 无血缘路由。

**没有 CLI 子命令**（`sqlmesh --help` 29 项里没有 `lineage`），入口只有两处：Python 函数
`column_dependencies` / `lineage`，和 web/LSP 的 `GET /api/lineage/{model}/{column}`。
所以落地形态是「只读路由里调函数」，不是「跑一条命令」——想要现成命令得起 `sqlmesh ui`
容器反代它（多一个容器，白拿一个 UI）。

**能力边界（实测 2026-12-10）**：`Context.load()` **1.78 s**（9 个模型），单列现算 **0.02 s**，
同列第二次 0.000 s（`sqlmesh/core/lineage.py` 的进程内 `CACHE`），换一列 0.07 s。
把 Trino 和 SQLMesh 状态库**都指到死端口**，血缘照常出结果 —— 它只吃模型定义
（`.sql` + `external_models.yaml`），不查数据表、不碰 state。「无落库」在实测层面是三件事：
零新表、零迁移、零写入路径。

**关键认知**：现算输入只有「当前模型定义」，没有时间维度和运行状态。
能答「这列从哪来」，答不了「当时那版从哪来」「上游断没断」。**不要为此落库**。

**目标**：`serve/api.py` 加只读端点（如 `GET /lineage/{model}/{column}`），
直接调原生函数现算。零新表、零迁移、零 ADR。
端点内常驻一个 `Context`，模型文件 mtime 变了才重新 `load()` —— 否则每请求 1.8 s。

| 判据 | 怎么验 | 改坏什么会红 |
|---|---|---|
| silver 列反查到 bronze | `silver.doc_object.current_asset_id` **一跳**到 `"iceberg"."bronze"."doc_asset"."asset_id"`（原生只算直接上游，多跳自己递归） | 只返回表级依赖 |
| 复用原生计算 | 端点直接调 `column_dependencies` / `create_lineage_adjacency_list`，无解析器 | 另写解析逻辑 |
| EXTERNAL 断链如实呈现 | `silver.doc_chunk.object_uri` 追到 `bronze.doc_text` 止步并标注 | 假装全通 |
| 只读无写入 | 只读角色跑通；无新表无迁移；反事实：Trino 与状态库指到死端口仍应出结果 | 端点里出现 INSERT，或依赖查数据表 |
| 改模型列后重新 load 即变 | 改一个 SELECT 列 → **下一次 `load()` 后**再查，结果跟着变（实测：同 ctx 不 load 仍是旧值，load 一次即新值） | 永远不变；或非要重启进程才变 |

**不做**：不抄 UC 三级命名空间 / ABAC；不写血缘表、不建视图、不引导出器。
**触发式后继**：真有人问「上周那次发布这字段从哪来」或「上游断了哪些列受影响」，
才落带 `release_id` 锚点的快照表 + join `ops.ingest_state` 标 stale。现在的 `origin=api` 是 0 行。

### D-02 · 数据质量规则

**现状（实测）**：`core/audit/builtin.py` 有 **34 个**内置 audit——
`not_null_proportion` / `unique_values` / `unique_combination_of_columns` /
`number_of_rows` / `fewer_rows_than` / `accepted_range` / `z_score` / `kl_divergence` ……
`AuditResult` 自带 `count` / `skipped` / `blocking` 三态，不必自己发明。

**真缺三件**：① `transforms/models/*.sql` 一个 audit 都没配（能力存在≠机制在用）；
② 结果不落 PG（state 6 表无 audit 历史，scheduler 内存流转，跨编排查不到）；
③ schema 漂移是 plan 阶段的事、相对腰斩是跨 run 比较，都不是 audit 语义。

**目标**：模型里**配内置 audit**（null 率、唯一性）；schema drift 和行数腰斩写成
SQLMesh 自定义 audit（仍在 SQLMesh 内）；Contexta 只补证据层——
**把 `AuditResult` 落 PG + 接现有告警通道**。DQ 评数据本身，与 eval（评答案）分开。

| 判据 | 怎么验 | 改坏什么会红 |
|---|---|---|
| 原生 audit 真被配上 | 模型里出现 `not_null_proportion` / `unique_values`；坏数据触发 `count > 0` | 只在文档里说「SQLMesh 有 audit」 |
| 不造规则引擎 | 规则在模型 `AUDIT` 声明里，无第二套 DQ SQL；三态复用 `count`/`skipped` | 另写规则表 + 三态枚举 |
| 四类坏数据各有落点 | null / 重复 / 腰斩 / 列变化分别被抓（前两类内置，后两类自定义或 plan 信号） | 只做行数检查 |
| 跨编排可查 | apply 后 PG 有记录，两次编排之间仍能查 | 只在内存里流转 |
| 与评测集分开 | DQ 不进 `golden_v1.yaml`，eval 不读 DQ | 塞进 eval |
| 告警走现有通道 | 复用 `make alert-test` 的 webhook 分级 | 另建通知 |

**不做**：不做独立 DQ 规则表/引擎；不自动阻断发布——发布门仍由 eval gate + 人工批准把守，DQ 只报不拦。

### D-03 · 新鲜度水位

**现状（实测）**：缺的是**展示层，不是数据**。两个水位源已存在：
`ops.ingest_state.last_success_at` / `consecutive_failures`（迁移 0003，接入侧）和
SQLMesh `max_interval_end_per_model`（state_sync，转换侧）。
再建水位表就是第三个真相来源。

**目标**：`make freshness` 只读列出每个源的 `last_ingested_at` 与 lag，超阈值告警。
从两个现成源读，不新增写入路径、不新增表。

| 判据 | 怎么验 | 改坏什么会红 |
|---|---|---|
| 逐源可见 | 两个源只更新一个，视图只显示一个新鲜 | 只有一个全局戳 |
| 超阈值告警 | 人为回拨水位，告警触发 | 只显示不判 |
| 复用现有账 | 无新写入，只读两个现成源 | 另起状态表 |
| 时间口径区分 | `ingested_at` 与 `event_time` 分开，不被事件迟到误判为陈旧 | 混用两个时间 |

**不做**：实时流式新鲜度——当前批式接入，按 run 粒度足够。

### D-04 · 数据字典与 owner

**现状（实测）**：SQLMesh 模型自带 `description` / `column_descriptions`，已有真内容
（如 `doc_chunk.heading_level` 的说明）。**真缺只有一格**：`owner`——
`table-catalog.md` 没有，模型 `owner` 属性实测全 `None`。
描述和列说明不该重写第二份，应从模型定义（单一来源）读出来。

**目标**：owner 写进模型 meta（单一来源），补一个只读查询入口读现成描述。
与 D-01 共用端点，不建字典表、不建只读视图。

| 判据 | 怎么验 | 改坏什么会红 |
|---|---|---|
| 描述来自 SQLMesh 模型 | 查 `doc_chunk.heading_level` 返回模型里那句；改注释后随之变 | 另写一份 |
| 每张表有 owner | 扫模型清单，空则显示 unknown 不是空白 | 允许空 owner |
| owner 单一来源 | 改模型 meta 一次，查询入口随之更新 | 两处手工维护 |
| 只读可查 | 只读角色经端点能列字典 | 需要写权限 |
| 反事实：孤儿列被指出 | 造一列契约没写，字典报未知列 | 永远显示正常 |

**不做**：不建字典表 / PG 视图（等于复制）；不做术语树 / 数据类目——表数还没到。
**新鲜度口径同 D-01**：改模型 `description` / `owner` 后，下一次 `Context.load()` 生效。

---

## 3. 落地顺序与出门条件

```
P0（B 组）真实数据进得来、解得开、治得住
  B-01 解析扩面 → B-02 连接器 → B-03 gold / section
  B-04 治理落点 → B-05 可观测 → B-06 部署 / 备份
        │
        v
P1（D 组）数据可度量（只读，不碰写入边界）
  D-01 血缘 → D-02 DQ → D-03 新鲜度 → D-04 字典 owner
        │
        v
P2（A 组）AI 友好能力（暂缓）
  rerank / 语义切分 / 生成质量 / 真编码器 / 拒答稳定 / agent
```

**验收总口径**：
- 每条「改坏什么会红」要**真改坏一次**验证过，不靠注释声明。
- 不接受「已确认」式判据——每条都要有判据、证据、结论三样。
- 做完一项：本文件划掉、手册「当前状态」加一行、ADR 编号顺延。
- P1 四项必须用只读角色验过；P0 的写入仍遵守「谁写数据谁负责」，不新增第二个写入者。
- **P2 的启动条件**：P0 至少落地 3 项，且 P1 四项全绿。

---

## P2 · AI 友好能力（A 组 · 暂缓）

> 这些不是不做，是**排到数据面和度量之后**。理由很具体：
> 现在语料是合成的、编码器与生成默认 mock，调 rerank 和语义切分等于拿噪声调参。
> 等 B 组把真实数据接进来、D 组把数据量起来，再做才有判别力。

| 编号 | 项 | 现状 | 前置 |
|---|---|---|---|
| A-01 | rerank / 融合调优 | B13 未做，41 条样本不够 | B-01 / B-02（真实语料） |
| A-02 | 语义 / 标题树切分 | 现在按空行切（P1 薄切） | B-01 / B-03（版面 + section） |
| A-03 | 生成质量指标 | `gold_answer` 没进报告；`citation_accuracy` 名不副实（坑 101） | D-02（DQ 与 eval 分开） |
| A-04 | 真编码器常态化 | 默认 `mock-hash-v1`；`bge-m3` 要手动切 | B-02（真实数据） |
| A-05 | 拒答稳定性 | judge 模型边界会翻 1 条；误拒 3.03% ↔ 6.06% | A-03（生成质量指标） |
| A-06 | agent / 工具编排 | 只有 1 个固定只读工具；MCP / 沙箱 / 异步 worker 触发式 | B-04（治理）+ 真实任务 |

**共同出门条件**：每项都要有「改坏什么会红」的判据；不接受「跑通即通过」。

---

## 4. 明确不做（红线清单）

| 不做 | 原因 |
|---|---|
| 把 agent-loop 搬进 serving | 单轮确定性、fail-closed 引用校验、回归门全靠「没有隐式循环」 |
| 把 judge 交给 dsh | 需要确定性二分类 + fail-open + 200 次预算门 |
| 为省 token 上 PTC | judge 灰区判定已把 41 条压到约 0.02 元 |
| 抄 Dify 多向量库 profile | 打碎按内容算批次、逐字节可复现 |
| 抄 Multica 31 CLI 复用 + 看板 UI | 不是数据平台的问题域 |
| 任何形式的自动发布 | 保留评测证据门 + 人工批准 |
| 让 agent 运行时写 Iceberg | 两仓写入边界是最值钱的东西 |
| 实时流式 CDC | 证据锚点依赖 Nessie commit，流式会另立真相；当前只做冷链路微批（binlog → 落地文件 → 批式入湖），单开项目 |
| BI / 即席分析 | 已有五个现成界面（Swagger / Dagster / Trino / MinIO / Nessie） |
| 多写入引擎（同一张表两个引擎写） | 破坏两仓「谁写数据」的单一边界。注意口径：**计算**可以多引擎（见 §5.3），**写入**不行 |
| 50+ 数据源广度 | 加源只改 YAML 已够用 |
| 重造原生已有的轮子 | 四次踩坑固化，见 §1 核查口径 |
| 自研 PDF 解析器 / DQ 引擎 / 监控平台 | 成熟库与现成后端已够用，自研只会变成要长期维护的分叉 |
| 为「AI 友好」先做 rerank / 语义切分 | 真实语料与度量还没到位，先做等于拿合成数据调参（见 P2） |

---

## 5. 已撤销 / 触发式（不留 DoD，只留去向）

### 5.1 已撤销：核查后发现原生或自有机制已覆盖

| 原编号 | 原设想 | 撤销理由（实测） |
|---|---|---|
| O-02 | 新建 `ops.hitl_task` + `make inbox` | `ops.bad_case` 已是待办表：`status` / `source` / 去重约束 / `open`+`status`+`capture` CLI 全在。再建一张是第二个待办真相 |
| O-03 | `pipelines/*.yaml` + 编排从它生成 asset | `registry.list_sources()` 已从 YAML 动态生成 asset；m6 探针验过「加源只改 YAML」；`gate.yaml` 是门禁单一来源。**剩余**：只补一份 `pipelines/README.md` 步骤清单（顺手，不算机制） |
| O-04 | Provider/Tool manifest | `ToolSpec` 已有白名单 / `read_only` / 超时（`call_with_timeout`）；`get_provider(name)` 已实现 mock/failing/deepseek + 未知抛错。seam 已落地，manifest 字段没有第二个消费者 |

### 5.2 触发式：真有消费者/条件出现时才启动

| 原编号 | 项 | 触发条件 | 现在为什么不做 |
|---|---|---|---|
| O-01 | 模型所见即日志（prompt/evidence 全文进 `chat_log`） | 真有人要回放「当时模型看到什么」，或 dsh 对接落地 | `retrieval` 快照已支撑 `/replay` 四种结局判定；OTel 三段 span 已埋（默认丢弃）；`origin=api` 0 行。**原则先立**：写 ADR 一条——凡新增输入进模型，必须同步决定留不留痕，不留要写理由 |
| O-05 | MCP 暴露面 | 真有 agent 任务要干 | 无 mcp 依赖、无 agent 消费者；现有 8 条路由契约已稳 |
| O-06 | 沙箱 + 租户策略 | 开放任意工具调用之前 | 现在只有 `get_record` 一个固定只读工具，隔离成本大于收益 |
| O-07 | 异步 worker | 单节点 Dagster 真跑不动 | 现在单节点跑得动 |
| F-01 | 多租户隔离与策略执行 | 真实多租户用户 | 没有用户就没有治理对象。**落点表**已提前到 B-04，这里只差执行 |
| F-02 | 语义层 / 指标层 | 分析师要复用同一口径 | 只有 RAG 一个消费方，口径在契约和模型里 |
| F-03 | 资源配额与成本归因 | 第二个团队共享集群 | 单用户单集群，配额是空转机制 |
| F-04 | 数据服务 API 治理 | 外部消费者要调数据 API | 尚无外部消费者 |

**共同点**：这四项都是「让更多人用平台」或「将来可能要」的能力，不是「证明数据可信」。
手册那条「没有分母时门禁不会假装通过」是同一个道理——
机制建成但从来没被真正调用，比没有机制更坏，因为它让人以为有保护。

### 5.3 引擎拓扑：Spark 计算走独立作业，不进 SQLMesh 网关（2026-12-10 决策）

> **2026-12-14 标 superseded**：本节决策已被
> `data-model/docs/adr/0013-data-development-workflow.md` 与 `infra/WORKFLOW.md` 取代。
> 当前实现保留 SQLMesh Spark gateway（flex 模型），`sqlmesh_spark_compat.py` 是临时兼容层；
> 判断口径是“**SQLMesh 是模型层、Spark 是执行层**”，不以“是否独立作业”划线。
> 下面保留原文作为历史，不再作为行动依据。

**决策（历史）**：给 SQLMesh 加 Spark 网关这条路**放弃**。Spark 改为**独立作业写表 + EXTERNAL 声明**，
和 raw 层、`bronze.doc_text` 完全同一条路径——「能力决定归属」：纯 SQL 能算的交给 SQLMesh
白拿血缘与增量，算不出来的由作业写、SQLMesh 只声明只读。

三句话交代为什么：容器能跑 Spark **成立**；用 SQLMesh 模型跑 Spark **不成立**（上游一个适配器
bug，不是配置错）；打补丁能救，但救回来的是「一个要长期跟着上游升级维护的分叉」，
而 EXTERNAL 路径**一行补丁都不需要**，还是项目里已经跑了两层的成熟做法。

**已就绪（可信的部分）**：
- 镜像加 JRE 17 + pyspark 3.5.10，jar 只读挂载 `/spark-cache`。**这套运行时全部保留**：
  C 方案的 Spark 作业照样需要它们，只是不再由 SQLMesh 的网关配置驱动。
- `verify/probe_spark.py` 已改成**独立探针**：不再读 `config.yaml` 的网关配置，
  改为自带默认值 + 命令行覆盖（容器视角的地址由 `make verify-spark WHERE=container` 传入）。
- 顺带修掉一个**本来就存在**的坑：SQLMesh 的模型定义缓存默认写项目目录的 `.cache/`，
  容器里那是只读挂载 —— 模型没变时全是缓存命中、一切正常，模型一变就 `Errno 30` 把 plan 带走。
  现在容器里 `SQLMESH__CACHE_DIR=/tmp/sqlmesh-cache`，容器 plan 恢复可用。
- 另修 `run-daemon.sh` 的环境还原循环：`export` 只认合法标识符，名字带点的
  （`SQLMESH__…__SPARK.SQL.CATALOG.ICEBERG.URI`）会让脚本在 `set -e` 下直接退出 ——
  症状是 daemon 一起就崩、日志里刷同一条报错。
- 判据 `make verify-spark` / `make verify-spark WHERE=container` 五段全绿：
  java/pyspark、jar 存在、catalog 连得上、真读一张表、**真写一张 scratch 表并提交 snapshot**。
  也就是说「Spark 在容器里读写 Iceberg」这件事本身是成立的。

**影响是什么（2026-12-10 复查修正）**

上一版写「6 张 prod 表的行数全变 0」，并据此推断数据被清空。**这个推断是错的**，
错在把「读到 0 行」当成「数据没了」。复查证据：

| 空壳表（6 个模型各一张） | snapshots | files | 行数 |
|---|---|---|---|
| `sqlmesh__bronze.bronze__doc_asset__1095916582` | 0 | 0 | 0 |
| `sqlmesh__bronze.bronze__record_event__1053320659` | 0 | 0 | 0 |
| `sqlmesh__silver.silver__doc_object__2330482255` | 0 | 0 | 0 |
| `sqlmesh__silver.silver__doc_chunk__2337177128` | 0 | 0 | 0 |
| `sqlmesh__silver.silver__evidence_anchor__706298314` | 0 | 0 | 0 |
| `sqlmesh__silver.silver__record_current__1576029603` | 0 | 0 | 0 |

`snapshots=0` 且 `files=0` 意味着**从来没有任何一个字节被写进去**——不是「写了又删」，
删除会留 expiry/tombstone。表是 `CREATE TABLE` 建出来的骨架：schema 齐全、能查、返回 0 行。

所以真实影响是：**快照版本变化 → 建出新表名的空壳 → 视图指过去 → 生产读到 0 行。**
老物理表原地未动、数据完好。**坏掉的是指针，不是数据。**

复查时的生产行数（视图直读）：bronze.doc_asset 1029 / record_event 621 /
silver.doc_object 950 / doc_chunk 925 / evidence_anchor 925 / record_current 58。
其中 4 个比事件当天（1024 / 946 / 918 / 918）多，是期间新增数据与 plan 的结果，与本节结论无关。

**根因：七环，每环都跑代码验证过**

1. `engine_adapter/spark.py:359` —— `_get_data_objects` 发的是
   `SHOW TABLE EXTENDED IN {schema} LIKE '{pattern}'`。
2. Iceberg 表是 v2 表，这条语法**直接不支持**：`AnalysisException: SHOW TABLE EXTENDED
   is not supported for v2 tables`（Spark 3.5.10 实测）。
3. `spark.py:369-370` —— `except Exception: return []`，异常被吞成空列表，一声不吭。
4. `base.py:514` —— `replace_query` 里 `table_exists = get_data_object(...) is not None` 恒为 False。
5. `spark.py:57` —— `SUPPORTS_REPLACE_TABLE = False`，没有第二条路。
6. `base.py:554` —— `if supports_replace_table or not table_exists:` → 走 CTAS 分支。
7. CTAS 是 `CREATE TABLE IF NOT EXISTS … AS SELECT`（`exists` 默认 True）。evaluator 的
   `create()` 已经先建了空表，于是 Spark **跳过整个 SELECT**：实测 0.01 秒、不报错、表原封不动。

`kind: FULL` 的模型全走 `replace_query`，所以全中。增量模型的首次插入
（`is_first_insert`）同样走这条路；`INCREMENTAL_BY_TIME_RANGE` 的非首次插入不走，
**可能**不受影响（读代码推的，未验）。

**上游状态**：`~/Projects/git/sqlmesh` 的 `main` 分支 `spark.py:354-370` 与 0.236.4 完全一致，
**没修**。这不是升级能解决的问题。

**代价与一条方法论教训**

事件当天用 `--restate-model` 把 6 个模型全量重算，**结果正确，但代价完全不必要**。
当时只要查一下旧物理表还在不在，改视图指针就能恢复，成本差几个数量级。

犯的错是：看到 0 行就判定「数据丢失」，没区分「数据没了」和「指针指错了」——
在 Iceberg 上这是两件事，前者要重算，后者改个定义就回来。
**判据应该是 `snapshots` / `files` 的计数，不是 `COUNT(*)`。**

**遗留：14 张空壳表**

`sqlmesh__bronze` + `sqlmesh__silver` 共 34 张物理表，其中 **14 张是 0 行空壳**
（每个模型至少一张，`silver__doc_object` 有 7 张）。6 张与本次事件对得上，
其余 8 张来源待查（可能是调试期反复 plan 留下）。不占数据盘（0 file），但会积累元数据，
且**下次谁看到它们都会以为是数据**。清理入口已提供：`make tablegc`（默认只读，
`APPLY=1` 才删）；清理后 `make verify-shell` 断言未引用空壳=0、视图不指向空壳。

**补丁方案为什么没走（记录在案，别重复评估）**

根因已验证可修：只 patch `_get_data_objects` 一处，同一张空表、同一条查询，写入从
0 行 / 0 snapshot 变成 3 行 / 1 snapshot。修法思路与上游 Databricks 适配器一致
（`SHOW TABLES` + `SHOW VIEWS` 替代 `SHOW TABLE EXTENDED`）。但有三笔代价：

1. **要长期跟着上游升级**——SQLMesh 每次动 adapter 内部接口，补丁就得重新对一遍；
2. **有性能成本**——列对象从 1 条必失败的 SQL 变成 2 条真 SQL，实测 `get_data_object`
   0.18s → 3.24s，而 `replace_query` 调用时不带 `safe_to_cache`，摊不掉；
3. **上游无人在意**——`main` 分支同样未修，issue tracker 里也没人报过。

C 方案下这三笔一笔都不用付。**真到了必须回网关那天，补丁实现细节见本节根因部分。**

**这次落地删了什么**

| 位置 | 删掉的东西 |
|---|---|
| `data-model/transforms/config.yaml` | 整个 `spark:` 网关（含 17 项 config 与独立 `state_connection`） |
| `data-platform/infra/docker-compose.yml` | 5 个 `SQLMESH__GATEWAYS__SPARK__*` 覆盖，及解释它们为什么要这么写的长注释 |
| `orchestration/run-daemon.sh` | Spark 的 state 密码桥接 |
| `infra/Makefile` | `WITH_ENV` 里的 Spark 密码桥接 |

**留了但改了用途**：`make spark-setup`（下 jar）、`verify/probe_spark.py`（改成独立探针）、
`infra/requirements-dev.txt` 的 pyspark、`Dockerfile.daemon` 的 JRE——
这些装/验的是「这台机器能跑 Spark」，跟「Spark 在不在 SQLMesh 网关里」无关。

**一个踩到的坑**：删 `model_defaults.gateway: trino` 会触发 breaking change。
它看着和 `default_gateway: trino` 完全冗余，但**会被写进每个模型的 metadata**
（渲染出的 SQL 头部有一行 `gateway trino`），删掉后 SQLMesh 判定元数据变了，
要求重建视图 + 全量重算。配置的「冗余」不一定是冗余，它可能已经是落进快照的契约的一部分。

**当前状态**：单网关（trino），`make plan` 报 `No changes to plan`，
`make verify-spark` 五段全绿。**第一个 Spark 清洗作业已落地并通过对拍**（见下节）。

**第一个作业：`mig.clean_doc_asset`（2026-12-10）**

`raw.doc_asset` → `mig.doc_asset`，清洗逻辑与 `bronze.doc_asset` 等价
（`ROW_NUMBER() OVER (PARTITION BY source_id, asset_id ORDER BY ingested_at DESC)`）。
选它当第一个，唯一理由是**能对拍** —— 有 Trino 版的现成对照物。

| 判据 | 结果 |
|---|---|
| 行数 | raw 1029 → mig 1029（去重 0，raw 本身已幂等） |
| **内容** | 与 `bronze.doc_asset` 双向 `EXCEPT` 均为 **0 行** |
| 幂等 | 重复跑 `INSERT OVERWRITE`，行数不变 |
| 环境 | 宿主机 33s / 经 Dagster 56s / 容器 30s，三者都写成功 |

这一节之所以要写「内容对拍」而不是「跑通了」，是因为**「跑通了」在这条链路上是个
不可信的判据**：网关那次也是跑通的（进度条全绿、退出码 0、表也在），区别只是 0 行。
所以新作业的验收标准定为「与已知正确的对照物逐行一致」，不是「成功退出」。

**两个认知修正**（都是实测撞出来的，写下来免得下次重查）：

① **Iceberg `$snapshots` 恒为 1 条，是平台级现象**。`mig.doc_asset` 写了 5 次
（Nessie 里 5 条 commit 齐全），但 `$snapshots` 只有 1 行、`parent` 为空、
metadata 文件号永远是 `00000`。`raw.doc_asset`（被接入作业 append 过多次）完全一样，
所以这是 Nessie 的 Iceberg REST 实现每次 commit 重写 metadata 文件所致，与 Spark 无关。
**时间旅行查 Nessie commit 链，不查 `$snapshots`。**
② 因此 §5.3 根因部分那个判据依然成立，但要说准：写过 → `snapshots≥1` 且有 `$files`；
没写过 → **`snapshots=0` 且 `files=0`**。空壳表的特征是**两个 0**，不是「行数为 0」。

**第二个作业：`mig.clean_record_activity`（2026-12-10）—— 第一个 join**

从「单表去重」升级到「事件流 LEFT JOIN 记录当前态」。旧平台那批清洗脚本大多是这个形态
（流水 + 主档关联 + 派生），所以它比第一个更能代表真实迁移。

对拍这次是**两个独立维度**，比第一个作业更强：

| 对拍对象 | 比什么 | 抓什么错 |
|---|---|---|
| `raw.record_event`（13 列双向 EXCEPT） | join 有没有改变左侧 | 列被 CAST、别名覆盖、丢行 |
| `silver.record_current`（DISTINCT 后 9 列双向） | 聚合口径有没有漂 | `GROUP BY` 漏 `tenant_id` → 跨租户串单 |

| 判据 | 结果 |
|---|---|
| 行数 | raw 621 → 输出 621（LEFT JOIN 一记录一的维度不该改变行数） |
| 事件侧 | 双向 `EXCEPT` 均 **0 行** |
| 记录维度 | 双向 `EXCEPT` 均 **0 行**，覆盖 58 条记录 |
| 派生列 | `event_seq` 连续、`is_latest_event` 每记录恰好 1 条，违规 0 |
| 幂等 | 连跑三次（宿主机/经 Dagster/容器），每次都 621 行 |
| 环境 | 宿主机 35s / 经 Dagster 37s / 容器 41s |

**这一轮新学到的两件事：**

① **时间列两边显示差 8 小时，但存储无损**。Iceberg `timestamptz` 落 Spark 是 `timestamp`
（无时区，按会话时区 Asia/Shanghai 显示），Trino 按 UTC 显示。实测往返：Spark 写入后
Trino 读回原值。所以「存储安全、比对危险」—— 对拍必须在同一侧看，否则会误判成整体偏移。
`verify-mig` 统一走 Trino。

② **对拍脚本本身要有判别力自检**。一个永远绿的对拍比没有对拍更坏：如果两边 `SELECT`
都返回空集，`EXCEPT` 两个空集恒等于 0。所以 `m34_mig.py` 第七项**故意把 `event_count`
加 1**，必须比出差异（实测 58 行）—— 否则 ④ 那条 PASS 无效。
这是 m33 那条教训（恒真断言）在新场景里的再一次应用。

验收从「一个脚本」变成常设入口：`make verify-mig`（已挂进 `make verify` 总入口）。
它验的不是「作业跑过」，是「产出和独立来源逐行一致」—— 作业可以被绕过
（手工 `INSERT OVERWRITE`、改了 SQL 忘了跑），但产出骗不了人。

**红线措辞同步收紧**：§4 的「不做多引擎」改成「不做多**写入**引擎」——
多引擎计算本身不破坏单写者边界，真正危险的是「同一张表两个引擎写」。


