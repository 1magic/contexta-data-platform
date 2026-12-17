# Contexta

> **这份手册住在 `data-platform/infra/README.md`，但讲的是整个工作区**（`Contexta/`，它本身不是 git 仓）。
> 文中所有路径一律相对**工作区根**书写：`data-model/…`、`data-platform/…`、`.venv/…`。
> 它和 Makefile 放在一起，是因为两者回答同一个问题——**怎么把这一摊跑起来**。
>
> 它回答的是「**为什么这样做**」（坑、取舍、设计理由）。只想「**怎么用**」——入口、参数、
> 预期输出、出错先看哪——看 [`USAGE.md`](USAGE.md)，那份更短且按任务组织。
>
> **开发流程**（环境契约、变更生命周期、并发/回滚、P2/P3/P4 接口）见
> [`WORKFLOW.md`](WORKFLOW.md)。

企业级 AI 数据平台。两个仓，一条边界——**谁写数据，谁负责**：

| 仓 | 独占写 | 一句话 |
|---|---|---|
| `data-model` | Iceberg 全部表（raw 由接入写，bronze/silver/gold 由 SQLMesh 写） | 数据真相的生产者 |
| `data-platform` | PG 全部表（idx / ops / gov）+ 对外 API | 服务态的生产者 |

跨仓只穿过两样东西：**catalog 里的表** + **Dagster asset key**。代码、配置、镜像都不算依赖。
连配置文件都不共享：`data-model` 有自己的 `.env.example`，不去读 `data-platform/infra/.env`。

---

## 当前状态（2026-12-08）

| 阶段 | 状态 | 证据 |
|---|---|---|
| **G0 地基** | ✅ 通过 | Trino × Nessie(REST) 能建 schema / 表 / **view** / 读回；元数据真落进 MinIO |
| **raw 层** | ✅ 成立 | 结构对、写得进、**按 tag 真的读得回旧版本**、Trino 读得到同一份数据 |
| **PG 结构 + 权限边界** | ✅ 成立 | 迁移幂等；受限角色能写 3 张表、不能 DDL / DELETE / ALTER |
| **版本锚点决策** | ✅ 落定 | 锚点 = `(ref, commit hash)` 二元组；A 案（接受 Nessie 语义）已落地，见下文第三条边界 |
| **接入作业** | ✅ 成立 | 四段式（fetch→gate→land→record）跑通：门禁拦得住、重跑不重复、锚点读得回、失败不丢批 |
| **G1 薄切下游** | ✅ 成立 | SQLMesh 从 `raw` 产出 `bronze`：Trino 读得到、去重真的生效、无改动不重刷 |
| **silver 增量** | ✅ 成立 | `silver.doc_object` 一对象一行：口径对得上 bronze 最新态、upsert 只更新不追加、restate 不丢行 |
| **解析 + 切片** | ✅ 成立 | 正文第一次进湖仓：`bronze.doc_text` 解出 48 份、60 份 pdf/docx 明确标 `unsupported_format`、196 份历史版本标 `object_missing`（对象已被清理）；`silver.doc_chunk` 按空行切 132 块，**锚点按 char 区间截回原文逐字相同（132/132）**，`block_count` 与 chunk 行数逐份对得上，全量重算后 `chunk_id` 集合不变。编排侧 raw→bronze→parse→chunk 一条 run 走通 |
| **证据锚点** | ✅ 成立 | 锚点从 chunk 里拆成独立表 `silver.evidence_anchor`（locator 存 JSON）：147 个 chunk 全被覆盖、无孤儿锚点；`resolved` 是**算出来的不是标的**——区间偏移一位 / 长度减一 / 改成 0-based 三种改坏方式都全部失配；locator 结构受控（恰 3 个 key、kind=chars）；Python 独立解析 locator 回原文与 SQL 判定互为证据（147/147 逐字相同） |
| **词法索引** | ✅ 成立 | `idx.chunk_lexical` 158 块可检索，两个 GIN 都挂在 `gin_bigm_ops` 上：中文两字词索引返回的候选数**正好等于真命中数**（两万行实验里 200/200，堆块只读 3 个）；`pg_trgm` 在同样数据上索引返回**全部 20000 行**、规划器干脆放弃它；`E1042` 能命中 `E-1042` 且排在 `E10420` 之前；批次号由内容算出（重建两次同号同哈希），`data_release_id` 钉在 Nessie commit 上，切换后 `ready` 恰好一个 |
| **发布控制面** | ✅ 成立 | manifest 不可变 + 指针 upsert（**发布控制面这一层**的回滚 = 改指针，不改历史；但「改指针」只对了一半，索引批次是第二个读者 —— 见下一行的「索引回滚」）。**缺评测证据时拒绝生成** —— 而这条现在就在生效：本项目还没有标注评测集，所以 `make release` 会一直拒。拒绝理由分十种（空报告 / 没过 / 红线缺项 / 跨仓不一致…），因为对应十种不同的处置。跨仓配对：`data_snapshot` 取 Nessie main **此刻**的 commit，与索引批次钉的值不等即拒。指针每请求现查，DoD 断言的是「改前改后两次响应不同」——只断言「是新值」的话，启动时读一次的实现也会绿 |
| **向量索引** | ✅ 成立 | `vector(1024)` + HNSW（m=16 / ef_construction=64），与词法**同一个批次、同一个事务**。跨进程逐字节可复现（换 `PYTHONHASHSEED` 也一样 —— 用 `blake2b` 不用内置 `hash()`）；换编码器自动得到新批次、旧批次留作回滚；清空重灌后批次号与向量逐字节不变。**已知限制**：194 行时规划器不走 HNSW（顺序扫更快，这是对的），用 1 万条临时基准表证明该规模下会被选中：灌 1 万条 1.8 s / 建索引 14.5 s / 近邻查询 4.7 ms |
| **评测 runner** | ⚠️ 机制成立，数字未成 | 一条命令跑完 API，三态判分：`hit` / `miss` / **`unlabeled` 不进任何分母**（把「没标锚点」当「没命中」算，指标会随「今天标了几条」漂，而那个数字看起来完全正常）。无答案类占比 < 10% 直接拒收（计划 C3）。落库时 `golden_set_size` 只数已标注，否则等于用没判分的题证明「我评过了」。**实测得很硬的一条**：两个库里都不存在的问题 → 词法拒答 100% / 向量拒答 **0%** / 融合 100%，与前面那道门槛互为证据。**没成的是数字本身**：6 条样本 4 条没填锚点，三个指标只有一个算得出来（`refusal_accuracy=1.0`），`top_k_hit_rate` / `citation_accuracy` 是 `null` 不是 `0`。**2026-12-08 加了 dev/holdout 切分**（`--split`，哈希分层不随机，写死在 YAML 里）：调参只能在 dev（26 条），出结论只能看 holdout（15 条）一次 —— `holdout + fusion_kwargs` 在代码层直接拒收，`ops.eval_report.split` 让「这份验收集被看过几次」能 SELECT 出来。**15 条上 1 条 = 6.7pt**，所以它能回答「负增益是不是过拟合」，不能回答「调完有没有 +5pt」 |
| **标注辅助** | ⚠️ 工具成立，**卡在语料** | `serve/labelkit.py`：`make label` 摆候选、`make label-pick` 写回、`make label-check` 体检。**它不产出标注** —— 锚点必须是人看过原文认定的位置，用检索结果去标「检索该返回什么」等于让被考的人自己出题。它接手的是三件「机械、出错又不报错」的活：抄 16 位 hex、漏填同文副本（判分是交集，漏填 = 假 miss）、把 YAML 注释搞丢（`fill` 是文本手术，不是 `safe_dump`）。**副本问题已压住**：最大同文副本 22 → 2（退役 43 个探针资产），且探针正文现在带时间戳，不再随回归次数累加。**语料已换成真的（2026-12-07）**：15 篇运维手册 + `golden_v1.yaml` 41 条全标注，**先标注后检索**——所以这 41 条的锚点是人按内容挑的，不是「检索命中了什么就标什么」 |
| **语料体检 / 退役** | ✅ 机制成立，**空转记录已清** | `make corpus-check` 摆三个数：谁贡献了多少块、同文最多几份、**差额拆成 serving 与退役两笔**。`make retire` 生成退役建议（**只扫 `serving: false` 的源**），`make retire-undo` 撤销，`make retire-gc` 清空转记录。**退役不是删除**：raw/silver 一行不动，只是索引不收它们，所以「当时接进来了什么」这份账还在。2026-12-08 实测：服务视图 349 块 = 亚太 307 + 欧非 42，**探针 0 块**（`serving` 闸整源挡），差额 432 块**全部**来自探针源 —— 退役闸挡掉 **0**。这也意味着退役清单里 119 条记录**全是空转**（它们的作用域就是那个被 serving 挡掉的源），已 gc 清空，`prune-verify` 也从回归里换成了 `refresh-index`（坑 90）。**这两个数每跑一轮回归都会变，所以别信文档里的数，跑一次 `make corpus-check`** |
| **埋点** | ✅ 结构成立，span 能落地 | `retrieve / validate / generate` 三段 span + `rag.answer` 根 + `http.request` 入口。**三条路径三种形状**：正常四段齐；拒答只有 `retrieve`（**没有 `generate`**，这是「没证据不调模型」的结构证据）；降级四段齐但 `generate` 上标 `llm.degraded=true` 且 status **不是 ERROR**（降级是设计好的第二条路，标 ERROR 会让告警天天响；真故障才标，m22 有对照用例）。业务 `trace_id` 16 位（给人）与 OTel 32 位（给系统）并存，前者挂在**每一个** span 上。**span 现在有去处**：`CONTEXTA_OTEL_EXPORT=file|console|otlp`，默认仍是不导出（没有 collector，开了也只是往不存在的端口发，而那种失败静默）—— `file` 这一档不依赖新包，m22 第⑨组用干净子进程 + 对照组验「设了变量就落地、不设就不生成」。`/healthz` 的 `tracing` 改为三态（`off` / `on:discarded` / `on:file:…`）：`on` 本身不是答案 |
| **回归门** | ✅ 机制成立，**现在 pass** | `make gate` 拿上一版分数当基线，跌超阈值即 fail。三种结局必须分开：`pass` / `fail` / **`insufficient_evidence`**（没法比）—— 把第三种写成 pass 的后果不是当下的错，是长期的：基线一直 null、门禁天天绿，半年后所有人都以为「它在保护我们」，而它一次都没比过。**核心指标 `top_k_hit_rate` 不可比时整体不给 pass**（只看 `refusal_accuracy` 得出的 pass 一个字都没说检索质量，而大多数人只看颜色不看列名）。两个阈值缺一不可：`max_drop` 防跳水、`min_value` 防阴跌（只留前者，连续小幅下滑三个月后 95%→70% 全绿）。**2026-12-08 实测真结论是 `pass`**：41 条全标注，核心指标 0.6667，基线 0.697（跌 3.0pt < `max_drop` 5pt），且 ≥ `min_value` 0.65。此前那句「返回 3」记的是金标集 4/6 未标注、核心指标为 null 的时代 —— 那条记录留着，它说明的是「没有分母时门禁不会假装通过」。**2026-12-07 补一道口子**：没有基线时不再判 `insufficient_evidence`，改判**绝对下限**（`reason: "first_release"`）—— 原来那条路是个死锁：没有基线 → 不肯给结论 → 发布被拒 → 永远没有基线。「没法比」这一态必须留着，但它只适用于有基线而不可比，不适用于还没有基线 |
| **上线清单** | ⚠️ 机制成立，**1 项阻断** | `make checklist`：五项都带**判据 + 证据 + 结论**，不接受「已确认」这种字 —— 一个写着「数据对账：已确认」的清单，读者分不出「真对过」「以为对过」「没对但不想被问」。三态 `ok / warn / blocked`，**warn 是「现在判断不了」，不是「差不多通过」**。现在的真实结论：2 通过 / 2 待定 / 1 阻断（评测证据 blocked —— 一份报告都没有，`make release` 会拒）。它**故意不进 `make verify`**：它现在必然有阻断项，一个天天红的 DoD 只会教育所有人「红是正常的」 |
| **回滚三件套** | ✅ 成立 | `serve/rollback.py` + `serve/recycle.py` + `serve/nessie.py` + `make svc-rollback` / `make recycle` + `verify/m25`（73 条断言）+ `verify/m26`（35 条）+ `verify/m27`（13 条，发布态自洽）。**回滚窗口里有谁在写**（待办 35 / 坑 82）：`serve/writers.py` + `make svc-rollback ROLLBACK=writers`，五种状态分得开 —— `busy`（有 run 正在跑，**硬拒**）/ `queued`（排队中，还没写，不拒）/ `scheduled`（整点会来，不拒）/ `stale`（daemon 可能正在重启）/ `unknown`（读不到，**这一项没看成**，不拒）。回滚账里多一件 `window`，`result` 是 `ok` 或 `warn` —— **永远不是 failed**：窗口有写入者不是回滚失败，是回滚成功之后会被覆盖的风险，写成 failed 人会去修一件没坏的事。**两个读者之外还有第三个状态：指针指向的批次可以整个消失**（`m17` 真清空索引），那时服务「自称有一版、检索什么都返回不了」，而 30 项 DoD 全绿 —— 见坑 81。`m27` 负责让「悬空」在回归里是红的，`m17` 收尾则**把清空前的索引原样放回**（`serve/index_keep.py`，不再是「续接一个替代品」—— 续接修得了指针，修不了退路，见坑 83）。**写它之前，「superseded 批次是回滚的退路」是七处注释里的一句话，没有一行代码能把 ready 切回去。** 核心是「两个读者」：发布指针（`ops.release_pointer → manifest.components.index_release`）和检索（`idx.index_release WHERE state='ready'`）是两个独立的读者，只改一个**两边都不报错** —— 指针说 A 版、检索用 B 版。所以回滚必须一个事务同时写 `idx` 和 `ops`。**三件套**：指针 / 索引批次 / **数据版本（Nessie main）**。第三件的关键发现：**表的历史在 Nessie 的 commit 里，不在 Iceberg 的 snapshot 里** —— `silver.doc_chunk` 是**视图**（`FOR TIMESTAMP AS OF` 报 `NOT_SUPPORTED: Views do not support versioning`），物理表 `$snapshots` 只有 **1 条**（SQLMesh 用 CREATE OR REPLACE，每次重建都截断历史），而把 main assign 到 30 个 commit 之前，同一句 `count(*)` 从 346 变 **339**，视图定义一字未改。顺序「先 PG 后 Nessie」不是随便定的：两个中间态不等价（索引旧+数据新 = 旧锚点还在、引用点得开；索引新+数据旧 = 新锚点不在 → 引用全剔 → 拒答）。回滚前自动打 `pre_rollback_*` tag —— 不打的话回程票当场作废（**hash 不能当 ref 用**，引用名得字母开头）。**顺带修了一个一直没跑通的东西**：`lakehouse.catalog.assign_ref` 只发 query 不带 body，Nessie 回 400 `assignTo must not be null`，所以 `make rollback HASH=` **从来没成功执行过**（坑 69）。**回收（待办 16）的前提是「退得回去」**：语料 144 块却存了 428 行（3 倍），而删多余批次只有在「能从 manifest 的 data_snapshot 重建」时才是删除而不是销毁 —— 所以这两件事必须一起做，且顺序不能反。**2026-12-07 真跑过一遍**（发布 v1 `rel_20261207_065921_25ecfa` → 改一篇手册发 v2 `rel_20261207_070150_7a799f` → `svc-rollback to v1`）：`parts = {pointer: true, index: true, data: true}`、`data_lag=False`、检索真的返回回滚前的那段文字（`ramp 10,50,100` 而不是 v2 的 `5,25,100`）。**真跑暴露了三件单测造不出来的事**：① 文档改版后 v1/v2 两版内容同时进了索引（坑 75 的姊妹坑，修在 `doc_chunk` 只切 `current_asset_id`）；② 回滚完成 4 秒后 dagster 定时作业把 main 又写回去了，而回滚报告还写着 `complete`（坑 76）；③ SQLMesh 的**物理层和虚拟层可以不同步** —— `--restate-model` 只重跑物理层，视图可以一直指着旧表（坑 77）；④ **数据侧的探针原来只读元数据** —— `count(*)` 的物理输入是 0 B，文件全没了照样绿，现在补上「真读一列 + 逐个 HEAD」（坑 91）|
| **引用回收** | ⚠️ 机制成立，欠账 790 | `serve/refgc.py` + `make refgc` + `verify/m29`（32 条）。**先看量到的数**：Nessie 里 **792 个 tag**，790 个是接入锚点（`<源>.<batch>.<commit8>`），2 个是回程票，0 个发布锚点 —— 待办 10 写下时那句「还来得及定规矩」描述的是一个三周前才存在的世界。判据不是年龄，是**谁还指着它**：删 tag 不删数据（commit 在历史 DAG 里还在），删的是**可寻址性** —— `hash` 不能当 ref 用，所以「按那一批重读」只有具名引用做得到。保护集五类：`main` / `release_*` / 被 `run_evidence.detail->>'tag'` 指着 / **每个源最近 20 个** / 名字不认识的。**「每个源」这三个字是实测撞出来的**：全局取最近 20 个时，421 个 `seed_verify` 锚点会把四个生产源挤得一个不剩，而报告照样写着「保护了 20 个」。默认 `safe` 档实测可删 **0 个** —— 剩下 790 个全被证据链指着，这不是工具没干活，是**第一次把账算清**：`reclaimable_now` / `blocked_by_evidence` / `orphan_evidence` 三笔分开记，因为指向三个不同动作（删 / 定保留期 / 查事故）。第三笔是顺手量出来的：**32 条**证据指着但引用已经没了 —— 「拿 `detail->>'tag'` 读那一批」这条路在 822 次里**已经失败过 32 次**，而此前没有任何代码同时看「证据」和「引用」两边，所以它一直不可见。要动那 790 个得 `--tier aged`，代价写在删之前（`would_orphan_evidence`）——**保留期是要人做的决定，不是一条参数顺手做掉的** |
| **请求台账** | ✅ 机制成立，流量未成 | `ops.chat_log`（append-only，一次问答一行）+ `ops.bad_case`（待办，可流转）。**核心是快照**：每次检索的 `chunk_id`+分数存进 `retrieval` jsonb，所以「用 trace_id 复现当次检索」不是再跑一遍，而是逐条比 —— 四种 verdict 指向四个不同的人（检索没变 / 确定性坏了 / 批次换了 / 语料里真没有）。回放只跑到 `retrieve()` 不重答，变量减到一个：索引。`origin` 必填无默认（评测 60 条 + DoD 20 条 + 线上 200 条混着算 P95 得到的是第四个数）。**修掉了一条自己造的错**：DoD 走真接口，`_record()` 曾把 origin 写死 `api`，于是 33 行测试流量冒充线上流量、把 P95/覆盖率/成本一起拉偏且看起来完全正常。现在写入侧读 `CONTEXTA_RECORD_ORIGIN`（DoD 设成 `verify`），清理侧 `purge()` 硬拒 `api`，`make verify` 开头先清 verify。**没成的是流量**：`origin=api` 现在是 0 行 —— 这个项目还没有用户，而 0 比伪装成 33 更可信 |
| **混合检索** | ⚠️ 结构成立，**增益仍不成立** | RRF 融合（k=60，只看排名，分数不混用）。**向量路没有「没有」这个答案** —— 它永远返回 k 条，所以每路要过相关度门槛（bge-m3 下实测噪声上界 0.5415 / 真实下界 0.6407，门槛取 **0.58**，间隔 0.0991 是 mock 时期的近 3 倍；换编码器忘了重量，DoD 会红）。反事实：语料里不存在的概念 → 词法 0 条 / 向量 5 条 / **融合 0 条**，关掉门槛则 10 条。**2026-12-08 修了两处**：① 门槛下移到检索层（`rag._gate_by_top1`），让单路也能拒答 —— 原来「能不能说没有」是融合模式的专利，于是最准的那条路最会编；② 融合加统一表态（`rag._hybrid_verdict`），因为 `fuse()` 是 **OR 语义**（任一路过线就保留），而向量路永远有话说 → 词法路的拒绝能力被整个吃掉，8 条无答案题 7 条仍作答。修完 hybrid 拒答 **12.5% → 37.5%**（与词法打平），有答案误拒 **0/33**。命中率 dev lexical 38% / vector 86% / hybrid **81.8%**，holdout 25% / 75% / **83%** —— **两边方向相反，融合增益仍不成立**；`hybrid ≥ vector + 5pt` 的前置是换真嵌入，不是继续调参（坑 88 / 待办 36）。 |**未验**：计划的 `hybrid ≥ vector + 5pt` —— 语料是合成的、没有标注集，不假装能测 |
| **RAG 骨架** | ✅ 成立 | 一条命中三种结局，各自可区分：**正常**五字段齐全（`release_id` 等于当前 ready 批次、`evidence_ids` 与 citations 逐条对齐）；**降级**（provider 挂了）摆原文 + 引用、`degraded:true` 而不是拒答；**拒答**三种原因分得开（`no_hits` / `unanchorable` / `anchor_check_unavailable`）。引用真能回溯：每条按 locator 字符区间截回原文与 `quote` 对齐。三段反事实：索引里塞一条锚点不存在的行 → 拒答（塞之前是 `no_hits`，说明不是碰巧）；Trino 指到不存在的端口 → fail-closed 而不是放行；同幂等键发两次 → 库里 1 行且 `executed_at` 逐字节相同。G1 门通：`chat → retrieve → generate → citations` 一条链，假数据也带引用 |
| **编排** | ✅ 成立 | Dagster 把 raw → bronze → silver 串成依赖链：落了才触发、上游失败下游不跑、重跑不空转、传播只算一次。**每个源一条自己的链**（`raw_<source>`），可单独重跑 |
| **Nessie 持久化** | ✅ 已修 | version store 换 JDBC（PG `nessie` 库）；`docker restart` 后 13 个引用 / 37 行 / 41 条 commit 全在，按 tag 仍能读回 18 行 |
| **多源** | ✅ 成立 | 第二个源（欧非库）只加了一个 YAML：raw/bronze/silver 三层自动容纳、水位各走各的、缺省策略按源生效；跨源同内容不互相吃 |
| **第二张表** | ✅ 成立 | `record_event` 契约 + `raw.record_event` + `bronze.record_event`：门禁拦得住 3 类坏事件、**幂等键是业务键不是文件指纹**（重导出落 0 行）、旧表一行没动 |
| **state 换 PG** | ✅ 成立 | 计算的记忆从 duckdb 文件搬到 PG 独立库 `sqlmesh`（`contexta_sqlmesh` 角色独占）：把 `.state/` 整个挪走仍认得 prod 是最新的、业务角色连不上 state 库、state 角色碰不到业务表；数据行数 224/224/215/35 一字未变 |
| **记录事实表** | ✅ 成立 | `silver.record_current` 一记录一行：5 条事件收成 1 行、**迟到事件不回写当前态**（却前移创建时间）、关闭后重开会把 `closed_at` 变回 NULL、同号记录在 apac / emea 两租户下是两行、restate 后整表指纹不变 |
| **失败之后** | ✅ 成立 | 三类 asset 都挂了重试（3 次机会 / 30s 封顶）：注入失败的 run 里 `attempts=3`、`event_logs` 里 `STEP_UP_FOR_RETRY` 出现 2 次；失败 run 产出一条带 failing step + 原因的告警（落 `.dagster/alerts/failures.jsonl`，可推 webhook），成功 run 一条不发；通道挂了不抛异常也不丢记录。**地址要真生效得在 compose 里透传**（坑 87：daemon 容器读不到 `.env`，少了那一行「配了但发不出去」且不红）；`make alert-test` 真发一条自检，三种结果三个退出码 |
| **常驻** | ✅ 成立 | daemon 跑在容器里，`restart: unless-stopped`：从容器内部打死 PID 1 → 18 秒后自己回来（`RestartCount` 0→1）、心跳继续、仍连 PG；`docker stop` 之后**不**擅自拉起。容器里 run storage 仍是 PG（没退回 SQLite），`instigators` 里有 `ingest_all_hourly`。**2026-12-08 补上「容器里的 run 真跑得动」**（坑 92）：原先 compose 只配了 SQLMesh 网关那两条地址，而**直连 Trino 的步骤**（parse / 证据查询）读的是另外两个名字，且两个仓还不一样 —— 症状是宿主机 `make orchestrate` 全绿、容器整点 run 红在 `parse_doc_asset`，报 `Connection refused` 长得像数据问题。修后 run 384（容器内 `job launch`）11 个 step 全过、16:00 的 schedule 自己又跑了一次（run 385）也 SUCCESS；`m10 ⑧` 改成**从代码反推**该覆盖哪些变量（扫 `os.environ.get("X", "localhost")`），不再靠清单记忆 |
| **run storage 换 PG** | ✅ 成立 | 控制面的记忆从 `.dagster/history/runs.db` 搬到 PG 独立库 `dagster`（`contexta_dagster` 角色独占）：CLI 跑的 run 真的进库、`history/` 整个挪走仍列得出历史、四向权限互斥、本地 SQLite 不再被写。顺带修了两个真 bug，见「控制面：run storage 从 SQLite 搬到 PG」 |

**入口和这份手册都在 `data-platform/infra/`。** 从工作区根用 `make -C data-platform/infra <目标>`，
或先 `cd data-platform/infra`。命令一律写成短的 `make xxx`，下面省略 `-C` 前缀。

> 为什么都不放工作区根：根目录**不是一个仓**。放那儿等于两个仓都不管它——上一版的 Makefile、
> 依赖清单和这份 README 就一直是未入库状态，`pyyaml` 这种新依赖只记在磁盘上，clone 下来直接缺包。
> 现在它们跟 compose、迁移、`.env` 住在一起，属于同一个仓、同一次提交。

> **代价说清楚**：这份 Makefile 里会出现 `../data-model` 的路径，因为它要一条命令跑完端到端。
> 这是**编排**，不是**依赖**——两个仓的代码互不 import，也没有共享配置文件；只有 Makefile 需要
> 同时看见两边。单独 checkout `data-platform` 时，`make up / migrate / probe / verify-pg` 全部正常，
> 只有 data-model 那几个目标不可用（`make where` 会直接告诉你那个目录在不在）。
> 真到要拆的那天，`DATA_MODEL ?= ...` 指到别处即可，别去改一堆路径。

```bash
make env            # 建 .venv（一次）—— 两个仓共用一个解释器
make where          # 路径推导不对时先看这个：四个变量 + 存在性
make up             # 起 postgres / minio / nessie / trino + dagster-daemon（pg-init 建完私有库即退出）
make health         # 四项连通性

make probe          # G0：Trino × Nessie 能不能建 view
make test           # 契约测试：1 正 5 反

make migrate        # PG 迁移（只有 data-platform 能跑 DDL）
make raw            # 建 raw 表（data-model，幂等）

# ── 回归两档：日常跑 quick，收工跑全量 ─────────────────────────────────
make verify-quick   # 服务层 18 项，分钟级：改完代码先敲这个
make verify         # 三十四项全量：含三笔「等时钟 / 重建 / 1 万条」的慢账

make verify-pg      # DoD：结构 + 迁移幂等 + 权限边界
make verify-raw     # DoD：raw 层结构 / 写入 / 锚点 (ref,hash) / 跨引擎

make seed           # 造 20 份假文档进 landing 桶（2 份故意坏的）
make seed-corpus    # 把 seeds/corpus/*.md 的**真实运维手册**推进 landing 桶（15 份，每份十几段）
                    #   ONLY=03 只推一份；和 --tag 互斥（tag 会造新对象，v2 会和 v1 并存）
make ingest         # 跑一次接入：make ingest [SRC=...] [BATCH=...] [FULL=1]
make sources        # 注册表里有哪些源
make verify-ingest  # DoD：门禁 / 幂等 / 锚点 / 提交式推进 / 失败可见 / 跨引擎
make verify-multi   # DoD：多源共存 / 水位隔离 / 缺省按源 / 跨源同内容不互吃
make verify-record  # DoD：加一张表（结构 / 门禁 / 业务键幂等 / bronze 对齐 / 旧表不动）
make verify-record-silver  # DoD：记录事实表（生命周期 / 迟到事件 / 重开 / 跨租户不合并 / 重建安全）
make verify-state   # DoD：state 在 PG 独立库 / 跨进程记得住 / 双向权限边界 / 不混库
make verify-run-storage  # DoD：run 在 PG / CLI 的 run 进库 / 本地 SQLite 已退休 / 四向权限
make verify-schedule  # DoD：定时真会跑（定义 / 存储不退化 / 心跳进 PG / tick 产生 run / asset 集合对）
make verify-retry-alert  # DoD：失败之后会怎样（重试真发生 / 失败产告警 / 成功不产 / webhook 真发出 / 通道挂了不炸 / daemon 真能读到地址）
make alert-test      # 告警通道自检：真发一条假告警（没配退 2 / 发失败退 1 / 成功退 0）
make verify-daemon   # DoD：常驻真常驻（容器在跑 / 打死自动回来 / 人为停不擅自起来 / 心跳进 PG）
make race-probe     # 取证（不是 DoD）：多个 plan 同时跑会怎样；跑在 state 克隆库上，不碰真库

make plan           # SQLMesh 只出计划不落库：看它打算做什么
make transform      # 重算 bronze（数据进了 raw 之后必须显式触发）；会连带重算 silver
make verify-bronze  # DoD：稳定名字 / 口径 / 去重 / 无改动不重刷
make verify-silver  # DoD：当前态 / 一对象一行 / upsert 只更新不追加 / 重建不丢行
make parse          # 解析正文（字节 → bronze.doc_text）并重切（→ silver.doc_chunk）
make verify-parse   # DoD：失败可见 / 块数同口径 / 锚点逐字回指 / chunk_id 稳定
make verify-anchor  # DoD：双向覆盖 / resolved 有判别力 / locator 结构受控 / 跨实现取证

make index          # 建两路索引：silver.doc_chunk → idx.chunk_lexical + idx.chunk_embedding（语料没变就空转）
make index-force    # 强制重建（改了抽取 / 规范化逻辑 / 换了编码器之后用）
                    # 换编码器不是只跑这一条 —— 九个量会一起失效，见 infra/EMBEDDING_SWITCH.md
make index-stats    # 看批次账：哪批 ready、从哪版数据建的、多少块、用的哪个编码器
make verify-index   # DoD：opclass 对 / bigm 真的缩小候选 / 中文查得到 / 代码查得准 / 可重建 / 与数据配对
make verify-vector  # DoD：维度与 HNSW 参数 / 两路对齐 / 跨进程确定性 / 换模型=新批次 / 1 万条基线
make verify-hybrid  # DoD：RRF 不凭空造 / 两路都中优先 / 噪声门槛 / 顺序无关 / 门槛是量出来的
make verify-rebuild # DoD：真 TRUNCATE 再重灌，检索结果逐条一致（B14）—— 中间那步「必须查不到」最要紧

make release        # 发一次版：组件齐全 + 有评测证据 + 红线达标才写 manifest；不达标直接拒
make release-current  # 现在指针指向哪个 manifest
make release-switch REL=rmf_xxx  # 只改发布指针（不动历史）；真要回滚请用 make svc-rollback，三件一起退
make verify-release # DoD：缺评测证据拒发 / 假证据也拒 / 跨仓配对 / 改指针不重启即生效

make eval           # 跑一遍评测：make eval [MODE=hybrid] [K=5]；CMP=1 三路对比
make eval-split SPLIT=dev   # 按切分跑：dev 调参 / holdout 出结论（只跑一次）/ full 全量
make tune GRID=quick        # 调融合参数：**只在 dev 上搜**，报分布不报冠军
make label          # 列未标注 case 的候选锚点（只读）：make label [CASE=e-001] [K=5]
make label-pick CASE=e-001 ANCHORS=anc_xxx  # 写入标注（同文副本自动整组，保留注释）
make label-check    # 标注体检：锚点在不在当前批次 / 同文副本填全没 / 语料有重复吗
make verify-eval    # DoD：三态判分 / 未标注不进分母 / 引用对得上 / 拒答能区分 / 报告可被 release 引用
make verify-labelkit # DoD：fill 是文本手术不吞注释 / 拒写不存在的锚点 / 同文副本整组写

make corpus-check   # 语料体检：谁贡献了多少块 / 同文最多几份 / 差额拆成 serving 与退役两笔（退出码 1 = 要人看）
make retire         # 预览要退役的同文副本（只扫 serving: false 的源）：make retire [KEEP=1] [APPLY=1]
make retire-list    # 看退役清单（asset / 理由 / 谁退的）
make retire-undo ASSET=doc_xxx  # 撤销退役，下次 make index 生效
make retire-gc      # 清空转的退役记录（作用在 serving:false 源上的）；加 APPLY=1 才删
make prune-verify   # 手动按批次退探针（不进回归：探针隔离已由 serving 闸负责，见坑 90）
make verify-retire  # DoD：退役真的不进索引 / 可撤销 / 只扫测试源 / 理由必填

make svc-rollback   # 三件套体检：指针与索引是否互指、数据在哪一版（一致 0 / drifted 或悬空 4）
make rollback ROLLBACK=list   # 可回的目标：能回的列出，不能回的带理由（不是不出现）
make svc-rollback ROLLBACK="to rel_xxx"     # 真回滚：指针 + 索引批次 + 数据版本三件一起退
make svc-rollback ROLLBACK="to rel_xxx" --no-data  # 只退两件（数据留在原地）
make svc-rollback ROLLBACK=history          # 回滚账：谁在什么时候把什么退到了哪里
make svc-rollback ROLLBACK="align-data"     # 数据被写入者推走了？把它指回指针钉的那一版（只动数据，不碰指针/索引）
make svc-rollback ROLLBACK="restore"        # 指针悬空（它指的批次被重建销毁了）？续接到此刻真实在服务的那一版
make svc-rollback ROLLBACK="restore" --dry-run  # 只说会续接成什么，不写库
make recycle        # 回收预演：哪些批次能删、删了还剩几个可回目标（只读）
make recycle RECYCLE=apply KEEP=1           # 真删（保护当前 ready / 指针批次 / 最近 KEEP 个）
make recycle RECYCLE=apply BEFORE=2026-12-01  # 只回收这批之前建的（上生产必须先有这个开关）
make verify-rollback # DoD：两个读者一起动 / 三件套 / 四条拒绝不留半成品 / 检索真的换了批次
make verify-recycle  # DoD：plan 只读 / 删干净 / 账留痕 / 没有可回目标时整批不删

make refgc           # 引用回收预演：哪些 tag 能删、为什么留、欠多少账（只读）
make refgc REFGC=apply BEFORE=2026-12-01      # 真删（要有范围；默认 safe 档只删没人指着的）
make refgc REFGC=apply TIER=aged BEFORE=2026-12-01  # 连过期证据一起过（代价会先算给你看）
make refgc REFGC=audit               # 只看欠账：证据指着但引用已经没了的那些
make verify-refgc    # DoD：分类是纯函数 / keep 按源分组 / 证据挡住 / 真删只删计划里的
make verify-split    # DoD：切分声明式 / holdout 不许调参 / 门槛作用域 / 单路能拒答

make ledger         # 三个新指标：make ledger [ORIGIN=api] [WINDOW=7 days]
make badcases       # 还没处理的坏例（按严重度倒序）
make sweep          # 按规则扫一遍台账捞坏例：make sweep [ORIGIN=api]（幂等，每天扫一次不会长重复行）
make replay TID=xxx # 用 trace_id 复现当次检索，四种 verdict 见正文
make purge-verify   # 清掉 verify 来源的台账（api 一律拒清：线上台账是证据，不是缓存）
make verify-ledger  # DoD：快照带得住 / 回放真在比 / 捞取幂等 / 指标分母说得清 / 接口层真在记

make gate           # 回归门：退出码 0 过 / 1 没过 / 2 配置坏 / 3 没法比（不能并到 0 里）
make verify-gate    # DoD：坏配置≠没过 / 没法比是第三种状态 / 阴跌要拦 / 阈值真在起作用
make verify-trace   # DoD：三段 span 结构 / 父子关系 / trace_id 全链路 / 降级≠ERROR / 无 SDK 退化 / 导出真落地
make checklist      # 上线清单：五项各带判据+证据+结论，退出码 2 = 有阻断项（现在就是）

make orchestrate    # 跑一次编排链 raw → bronze → silver（落盘即触发，silver 由上游传播带下去）
make dagster        # 起 Dagster UI（http://localhost:3000）：看 asset 图 / run 历史（自带 daemon）
make daemon-up      # 起常驻服务（容器，restart: unless-stopped）—— 日常就用这个
make daemon-down    # 停常驻服务（停着就不会自己回来，这是刻意的）
make daemon-logs    # 跟常驻服务的日志
make dagster-daemon # 前台跑 daemon（排障用；**别和容器那个同时开**，同一个整点会被 tick 两次）
make daemon-status  # 调度活着没：查 PG 里的心跳与 tick —— 别看进程名
make schedule-off   # 关掉定时（再 make schedule-on 打开）
make verify-orchestration  # DoD：依赖真 / 落库即触发 / 失败不下传 / 空转被拦住 / 传播不重算

make refs           # 有哪些 branch / tag
make refs-log N=20  # 最近 20 个 commit（message 里能看出是哪张表被动了）
make tag NAME=xxx   # 打 tag —— 回滚前、发版时、想回看某一点时
make rollback HASH=xxx YES=1   # ⚠️ 分支级回退，该分支上所有表一起回去

make verify-quick   # 日常回归：服务层 18 项（实测 165 秒），改完代码先敲这个
make verify         # 三十四项全量（实测 700 秒上下），收工/夜间跑
```

---

## 回归怎么跑：两档，以及为什么**不**分片并行

`make verify` 一度是「一条命令跑完就完事」，但没人知道 11 分钟花在哪 —— 而且**猜错过一次**：
原以为 `m13` 重建索引三次是最大头，实测 31 秒；真正的大头是每个 DoD 自己那 3–4 次
SQLMesh `plan`。所以先量，再拆。

实测（2026-12-07，同一台机器，两次全量 658s / 710s —— **差 8% 是机器冷热与负载，不是代码**，
所以只作相对参考）：

| 档 | 项数 | 耗时 | 用途 |
|---|---|---|---|
| `make verify-quick` | 17 | **175s** | 改完代码立刻知道破没破 |
| `make verify` | 33 | **690–760s** | 提交前 / 收工 / 夜间 |

quick 档的头 76 秒是 `verify-parse`（要三次 SQLMesh plan：bronze 收敛 → doc_object
→ doc_chunk），剩下的都在 10 秒上下。**不是「宽松版」** —— 少掉的那 16 项，
每一项都在 `VERIFY_ALL` 里列着，quick 开头会打一行「18 项」提醒你这不是全量。

全量比 quick 多出来的 8 分钟，主要是三笔**改了代码也不会变**的开销：

- **等真实时钟**：`verify-schedule` 硬等一次 cron tick（容器 temp 覆盖成每分钟），实测 ~83 秒；
- **真清空重建**：`verify-rebuild` 把 `idx.*` 清空再重灌（这项意外地便宜，2.5 秒）；
- **1 万条基准**：`verify-vector` ⑨ 灌 1 万条建 HNSW，**22 秒**，改成 `SLOW=1` 才跑；
- **三路全量评测**：`verify-hybrid` ⑦ 跑 41×3 次问答，和 `verify-eval` 同源，改成 `EVAL=1` 才跑。

后两笔默认关闭，但**跳过不是通过**：脚本会打印「未跑」那一行，小计里也会写明
「另有 1 组**未跑**」。一个「少跑了一组还是绿」的 DoD，比一个红的更危险。

**为什么不 `make -j`**：这 34 项共享同一套 ready 索引批次、发布指针、Nessie 引用、
唯一的 dagster 并发位。并行会互相踩，而且踩出来的红长得像功能坏了 ——
坑 78（两条断言争同一个全局量）和坑 80（上一轮漏杀的进程堵死本轮的队列）都是这么长出来的。
**回归的价值在串行、可解释，不在快。** 要快，快的办法是「别重复跑同一件事」，不是「一起跑」。

**跑完全量之后，`make checklist` 会显示「回滚可用 = 阻断」，这不是回归把自己跑坏了。**
`verify-schedule`（m10）会真跑一次 `ingest_all` job：数据前进 → `build_index` 建新批次 →
`ready` 换成新的，而**发布指针只在人发版时才动** → `drifted`。

这恰恰是**生产的常态**：每小时 job 跑一次，索引就前进一次，指针落后是正常的。
所以清单判 blocked 的口径是对的 —— 它的语义是「上线前得让发布版本和实际在跑的一致」，
不是「你坏了」。上线前跑一次 `make release` 就回到 `consistent`。

**要记住的区分**：`dangling`（指针指的批次**不存在**，服务在骗人）是真故障；
`drifted`（索引比指针新）是活着的系统本来的样子。两者在坑 78 / 坑 81 里各占一半，
处置完全不同 —— 所以它们从来不该是同一个红。

---

## 这一层的四条边界

### 1. 结构归平台，数据归生产者

`ops` / `gov` / `idx` 三个 schema 的 DDL **永远只有 `data-platform` 能跑**（`infra/migrations/`）。
但接入作业必须记游标、记运行证据、记坏数据——所以 `data-model` 通过受限角色 `contexta_model`
对这 3 张表有写权限：`ops.ingest_state`、`ops.run_evidence`、`gov.contract_violation`。

它**拿不到**：任何 DDL、任何 DELETE、`idx` 全部、迁移记账表 `mig.*`。
`make verify-pg` 会逐条验证「越界真的写不进」，不是只验证「该写的写得进」——否则给多了权限也照样全绿。

同一条边界还有一半：**SQLMesh 的 state 也不该被业务角色碰**（它是「计算的记忆」，
被改了不会报错，只会静默不重跑）。所以 state 住在 PG 的独立库 `sqlmesh`，
由 `contexta_sqlmesh` 独占 —— 两个角色的权限方向正好相反，`make verify-state` 两侧都量。

### 2. 迁移只增不改

`data-platform/infra/migrate.py` 会比对**已应用迁移文件的 checksum**。改历史迁移直接报错退出（码 6）。
理由很实在：改了历史迁移，别人的库和你的库就悄悄长得不一样了。

checksum 算在**模板原文**上（不是执行前渲染出来的 SQL）——否则密码一进哈希，
轮换密码就会伪装成「有人改了历史迁移」。见坑 18。

### 3. 版本锚点 = `(ref, commit hash)` 二元组，不是 Iceberg snapshot

**Nessie 的 Iceberg REST catalog 只返回当前快照**，表历史存在 Nessie 自己的 commit log 里。
这是设计不是缺陷（官方文档 *Time travel with Iceberg REST*）。于是：

- 「按 `snapshot_id` 回放历史」这条路在 Nessie 下**不存在**，`snapshot_id` 降级为**诊断值**
  （它能帮你在一个 commit 里认出是哪个数据文件，仅此而已）；
- 回放方式只有一个：**换一个具名的引用去读** —— `load_table(..., ref="some_tag")`；
- **hash 不能当引用名**：`GET /iceberg/v1/<64位hash>/...` 会被拒（400 *Reference name must
  start with a letter*）。所以 hash 只能**记着**，不能**读着**。

推论（都是硬规矩，不是建议）：

1. **锚点必须记两个字段**：`nessie_ref` + `nessie_commit_hash`。只记 hash 不知道从哪读，
   只记 ref 不知道读的是哪一刻。落在 `ops.ingest_state` / `ops.run_evidence`（迁移 0005）。
2. **回滚前先打 tag**。指针一移，原位置只剩 hash，读不回来。`make rollback` 会自动先打
   `pre_rollback_<ts>`，就是为了这条。
3. **回滚是分支级的**，不是「撤一批数据」。它把该分支上**所有表**拉回那一刻。
   只想撤一张表，正确做法是写一批补偿数据。
4. **hash 是全局的**：一个 commit 描述的是「那一刻整个湖仓长什么样」，不是「我那批数据」。
   按批追溯仍以 `ingest_batch_id` 为准；hash 给出的是坐标，顺带还能回答
   「这批数据进来时别的表是什么状态」。

`make verify-raw` 的第 ③ 项用三条断言把这个语义钉死：
ⓐ hash 当引用前缀必须 400；ⓑ tag 读旧版本 2 行、main 读新版本 3 行；
ⓒ 两个引用的 `current_snapshot_id` 不同。任一反转，说明 catalog 行为变了，回来重审设计。

### 4. Nessie 的价值是「全局引用」，不是「存元数据指针」

三层要分清，混起来就会问出「换了 version store 是不是就不用 Nessie 了」：

| 层 | 是什么 | 换 JDBC 后 |
|---|---|---|
| Catalog 服务 | Nessie 的 REST 端点：回答「这张表当前指向哪个 metadata.json」、做 commit 冲突检测、维护 branch/tag | **不变**，Trino / Spark / PyIceberg 照样连 `/iceberg/` |
| version store | Nessie 自己的**记忆介质**——commit 图和 refs 存哪儿 | `IN_MEMORY` → PG |
| 对象存储 | MinIO 里的 metadata.json / manifest / parquet | **不变** |

version store 是 Nessie 的硬盘，catalog 是 Nessie 的岗位。**换硬盘不等于辞掉岗位。**

真要「不要 Nessie」，得换 catalog 实现本身（Iceberg 自带 JDBC catalog、Polaris 等），
代价是丢掉**跨表原子提交**和**全局引用**：Iceberg 规范里的分支/标签是**表级**的，
没有「整个湖仓在某一刻长什么样」这个概念。而本项目的时间旅行、按批打 tag、rollback、
编排回查全部长在全局引用上——换掉等于把这几样一起重写。

**实现要点**（2026-12-03 落地）：commit 图存 PG 的 `nessie` 库，两张表 `objs` / `refs`，
`refs.prev_ptr` 就是 commit 链的前驱指针。Nessie 不存表数据，只存「谁指向谁」——
所以 **PG 卷和 MinIO 桶两个都得在**，少一个就残。

**边界**：它解决的是「容器重启不丢」，**不是**「删了能恢复」。`make clean` 连 PG 卷一起删，照样归零。

---

## 接入作业：一个源，四段，两条纪律

```
fetch  →  gate  →  land  →  record
取清单    过契约   落湖仓   写证据 + 推水位
```

| 段 | 干什么 | 不干什么 |
|---|---|---|
| fetch | 列对象、读 Content-Type/自定义元数据、**自己算 sha256** | 不搬内容（raw 存引用，不存文件）、不拿 ETag 冒充指纹 |
| gate | 翻译成契约报文 + JSON Schema 校验，坏的写 `gov.contract_violation` | 不给 `owner` 补缺省；不给 `pii` 藏默认值 |
| land | 一批一次 append，幂等靠 `(source_id, object_sha256)`，写完立刻取 hash 打 tag | 不分多次 append（会让"这批落全没有"变成猜谜） |
| record | 四段各留一条 `ops.run_evidence`，成功后推水位 | **不在落盘之前推水位** |

**纪律一：先落盘，后推水位。** 反过来 = 进程一被杀，这批永远不来，系统还以为跑过了。
`make verify-ingest` 专门在 record 前人为炸三次，断言 `last_success_at` 和 `last_commit_hash` 都不动。

**纪律二：每段都必须留下证据。** 开始写 `started`，结束改成 `succeeded / skipped / failed`。
半路 kill 留下的那条 `started` 就是线索 —— 没有它，你只知道"少数据了"，不知道少在哪一步。

**加第二个源的成本 = 写一个 `data-model/sources/<id>.yaml`。** 结构、契约、代码都不用动。


---

## 第二个源：把「只改 YAML」这句话拿去验

这句话放在文档里很体面，但它是个**可证伪的断言**，所以真做了一个源来验
（`sources/seed_s3_emea.yaml`：欧非库，同契约、不同 prefix、`lang: en`、`pii: none`）。

结论分三层，**前一层成立，后两层才是真相**：

### 成立的部分（不用改代码）

| 验证 | 结果 |
|---|---|
| 注册表认出新源 | `make sources` 直接列出来，含它自己的缺省策略 |
| 接入跑通 | 20 取 → 18 过 → 18 落，四段式一行没改 |
| 水位隔离 | `ops.ingest_state` 主键是 `(source_id, partition_key)`，接 B 时 A 的游标纹丝不动 |
| raw 共存 | 同一张 `raw.doc_asset` 装三个源，`source_id` 区分，互不覆盖 |
| 下游自动容纳 | `bronze` / `silver` 里直接出现新源，**一行 SQL 没改** |
| 缺省按源生效 | emea 是 `en`，apac 是 `zh`，各按自己的 YAML |

### 破点一：造数工具把第一个源的特征写死了

`make_seed.upload()` 里原本是 `"lang": "zh"`、标题写死「亚太资料库」。
结果欧非源造出来的文档叫「亚太资料库 第 01 号文档」，语言全是 `zh`。

问题在于**这看起来像「defaults 没生效」**。真相是 gate 的取值顺序：

```python
lang = obj.meta.get("lang") or spec.defaults.get("lang")
```

对象元数据优先。造数工具往元数据里塞了 `zh`，defaults 永远轮不到。
**是造数工具把自己的假设当成了源的事实**，不是配置链路坏了。

修法是让 `label` / `lang` / `pii` 都从 `spec.defaults` 派生。改完还要反向验一次：
重造 apac 的 20 份，`make ingest` 必须落 **0 行**（18 份全部指纹重复）——
证明这次重构没有悄悄改掉老源的字节。

### 破点二（真 bug）：bronze 跨源合并，一份文档会凭空消失

`asset_id = doc_<sha256[:16]>` 是**内容指纹**，契约原话：「同一份文件重复接入必须得到同一个 id」。
所以两个源提供同一份文件时，算出来的 `asset_id` **完全一样** —— 这符合契约。

但 bronze 原来按 `PARTITION BY asset_id` 去重，等于**跨源合并**：

```
raw   : apac/xxx.pdf (doc_170eeb78…) + emea/xxx.pdf (doc_170eeb78…)   ← 2 行
bronze: 只剩 emea 那一行                                              ← 1 行，apac 没了
silver: 同样只剩 emea
```

后接入的源把先接入的顶掉，那份文档从 bronze 和 silver 里**凭空消失，且不报错**。
单源时期永远碰不到；加第二个源以后，也只在「两个源恰好提供同一份文件」时发作——
而真实环境里这太常见了（法务模板、标准合同、公共数据集，多个业务方各存一份）。

修法：分区键改成 `(source_id, asset_id)` —— **每个源内部对内容去重，跨源各算各的**。
`m6` 的 ④ 是这条的回归钉子，`m3` 的 ⑤ 则反过来验「同一批里同内容只落一行」。

### 破点三：DoD 断言自己假设了单源

`m3` 原来的口径是「bronze 行数 == raw 里 distinct `asset_id` 数」，去重样本是
「两个源各塞一份同内容，断言 bronze 只剩一行」—— **这条断言本身在鼓励跨源合并**。
它一直绿着，因为它在验的正是那个 bug。

现在拆成两条互不重叠的：

| 场景 | 谁验 | 期望 |
|---|---|---|
| 同一个源、同一批、两个路径、同内容 | `m3` ⑤ | raw 只落 1 行（land 批内幂等），bronze 1 行 |
| 两个源、同内容 | `m6` ④ | raw 2 行、bronze 2 行、silver 2 个对象，**谁都不许吃谁** |

顺带查出 `land.append()` 的批内幂等有漏：`seen` 是批前一次性算的，批内不更新，
所以同一批里两个同内容对象会都落盘。是 `m2` 的「指纹数 == 行数」断言把它抓出来的
（当时只有那条断言盯着这个维度）。

### 所以准确的说法是

> 加一个**同契约的源**，数据面只改 YAML；但**去重粒度和 DoD 口径必须已经按 (源, 内容) 想过**，
> 否则新源进来会静默吃掉老源的数据。

控制面那件事**已经做了（2026-12-03）**：每个源现在是自己的一个 asset（`raw_<source_id>`），
详见「编排层」那节的「按源拆 asset」。

---

## 第二张表：把「加一张表」拆开看

第二个**契约**（`record_event`）加完了。它存在的意义不是「多一个业务表」，而是把
**「加一个源」和「加一张表」彻底分开** —— 前者只改 YAML，后者一定要动代码。

```
                       加一个源          加一张表
契约（json schema）        ✗               ✔ 新写
raw 表定义（结构+幂等键）   ✗               ✔ 新写
报文翻译器（契约→行）       ✗               ✔ 新写
SQLMesh 模型               ✗               ✔ 新写
源 YAML                    ✔ 新写           ✔ 新写
```

### 四处改动，一处都不能省

`lakehouse/raw_tables.py` 原来写着「写契约 + 加一条 `RAW_TABLES` 记录，**不需要改任何逻辑代码**」。
那句话是**错的**，加第二张表时原形毕露：

| 当时的样子 | 为什么必须改 |
|---|---|
| `land.py` 里 `TABLE = "doc_asset"` 硬编码 | 它是「唯一写湖仓的地方」，却写死了目标表 |
| `land._to_arrow()` 一行行手写 `r["object"]["uri"]` | 报文拍平规则和表结构绑在一起，换表就废 |
| `gate.build_record()` 只认文档元数据 | 事件本体在正文 JSON 里，得读对象内容 |
| `fetch` 只返回元数据、不返回字节 | 文档表不用读正文，事件表非读不可 |

改完之后 land 一行业务字段都不认识了，它只做四件事：取表定义 → 翻译 → 判重 → append。
但那句「零代码」的承诺**没有**也不可能成立 —— 最小成本是「一条表记录 + 一个翻译器」。
真话应该这么写：

> 加一张表 = 契约 + 一条 `RAW_TABLES` 记录 + 一个 `rows.FLATTENERS` 函数 + 一个源 YAML，
> 外加一个 SQLMesh 模型。**不用改 run / land / Dagster 的主流程** —— 改的是数据，不是流程。

### 两张表在三个地方是**故意相反**的

加表时最容易犯的错，是照着第一张表抄。这三处抄了就出事：

| | `raw.doc_asset` | `raw.record_event` |
|---|---|---|
| **幂等键** | `(source_id, object_sha256)` 内容指纹 | `(source_id, event_id)` 业务键 |
| **分区轴** | `days(ingested_at)` 接入时间 | `days(occurred_at)` 事件时间 |
| **要不要读正文** | 不用（元数据够） | 要（事件本体在 JSON 里） |

**幂等键**这一条最贵。「同一份文件重复接入必须得到同一个 id」对文档成立，对事件是**反的**：
上游重新导出同一批事件（换缩进、多一个信封字段），字节变了、sha 变了，但事件没变。
拿 sha 判重 → 同一事件落两行 → 按天对账重复计数，**而且完全静默**。
所以 `event_id` 由 `(record_id, event_type, occurred_at)` 派生，且**不采信**上游自带的 id
（那不可复算）。`m7` ②③ 就是拿「重导出」这件事把它钉住的。

**分区轴**这一条反直觉但重要：文档源的时间会迟到、补录、乱序，接入时间才是单调的；
事件流要按天对账，迟到事件必须落进**它本来属于的那一天**，否则「12 月 2 日的 KPI」
会因为上游补录被改写两次。分区是数据归属，不是物理写入顺序。

### 这张表证明了什么

- `raw.record_event` / `bronze.record_event` 建起来且口径对（`m7` ①④）
- 3 类坏事件各自拦在正确字段：缺 `tenant_id` / `event_type` 不在白名单 / **正文不是 JSON**
  （最后一条验的是「坏一条不炸一批」——翻译失败判违规，不中断整批）
- 重导出同一批事件 → 落 0 行、重复跳过 5 行（`m7` ③）
- **旧表一行没动**：`raw.doc_asset` / `bronze.doc_asset` 行数前后一致（`m7` ⑤）
- Trino 读得到（`m7` ⑥）

最后那条不是客套：这次把 `land` 从 80 行硬编码改成契约驱动，**改的正是文档表那条路**。
没有这条断言，改坏了要等下一个 DoD 才发作。

> 没做的部分说清楚：`record_event` 只到 bronze，**没有 silver**。
> 事件流的事实表是「按 record 主键 upsert 的当前态」，口径要用哪几个事件类型合成一条记录，
> 是业务决策 —— 那是 gold/指标那轮的事，不该在这一步顺手定。`definitions.py` 的
> `CONTRACTS` 里 `record_event: {"silver": None}` 就是把这个「暂时没有」写成显式配置。

---

## transform 层：SQLMesh 在这里干什么

```
raw.doc_asset  ── SQLMesh (FULL) ──▶  bronze.doc_asset  ──▶  Trino / 下游读
（接入作业写）                         （一 asset 一行）

raw.record_event ── SQLMesh (FULL) ──▶  bronze.record_event ──▶  Trino / 下游读
（同上；一 event 一行，按 (源, event_id) 收重复接入）
```

bronze 只做两件事：把 append-only 的 raw 收成「一个 asset 一行」，把类型固化下来。
不改名、不拼业务字段、不算指标——那是 silver 的事，改动频繁，不该污染这一层。
去重按 `ingested_at` 取最新（不是 `source_updated_at`：源侧时间会迟到、补录、乱序）。

两条硬约束 + 一条流水线事实，都是踩出来的：

### 1. 写入的唯一点是 catalog，不是引擎

这一节之前的标题是「Trino 是唯一写入 gateway」——那是错的，已改正。错在哪：

- 那个 `.properties` 只管 Trino 自己，**对 Spark 没有任何约束力**。Spark 配一句
  `spark.sql.catalog.ctx.type=rest` 加同一个 Nessie URI 就能写同一批表；
- 「维护」（compaction、重写 manifest）**本身就是写操作**，一样要 commit 新快照。
  把 Spark 划成「只做维护、不算 gateway」，等于说只有改业务数据才算写——Iceberg 层面没这个区别。

真正的硬约束只有一条：

> **所有写入引擎（Trino / Spark / PyIceberg）必须指向同一个 Nessie。**
> Iceberg 的并发安全靠 catalog 的 commit 冲突检测，不靠「只有一台引擎」。
> 唯一会出事的情况是**两个 catalog 指向同一批 S3 路径**（比如一个走 Nessie、一个走 HMS）——
> 那时 manifest 互相打架，数据文件被对方当孤儿删掉。

引擎分工是可改的策略，不是铁律：

| 用途 | 现在 | 计划 |
|---|---|---|
| 即席查询 | Trino | Trino |
| 业务变换（bronze / silver 的增量 merge） | Trino（实测可行） | 够用，不急着换 |
| 大重建 / 宽表 join / 存储治理 | 未做 | Spark |

SQLMesh 当前走 `sqlmesh → Trino → Iceberg REST → Nessie`，多一跳网络换来的是：
表结构和视图能力跟人手工查的一致，data-model 里不用再养一套 S3 凭据。

#### 1.1 Trino 484 的能力边界（实测 2026-12-03）

| 能力 | 结果 |
|---|---|
| 物理表 `MERGE INTO` | 可用，生成 position delete files（merge-on-read） |
| `ALTER TABLE … EXECUTE optimize` | 可用 |
| `ALTER TABLE … EXECUTE expire_snapshots` | **失败**：`GC is disabled (deleting files may corrupt other tables)` |
| `ALTER TABLE … CREATE BRANCH / TAG` | 语法不支持（parser 层直接拒） |
| 视图上 `UPDATE / DELETE / MERGE` | 不支持 |

三条推论：

1. **快照 GC 是真受限，换 Spark 也救不了**。原因是 Nessie 保留全局历史、同一个数据文件
   可能被多个 branch/tag 共享，没有引擎敢单独删。存储治理将来必须是一个**独立的运维作业**
   （Nessie 自己的 GC 工具），不能挂在日常写入链路上。
2. **分支/标签不依赖引擎 DDL**。我们直接打 Nessie REST（`lakehouse/refs.py`），
   所以「Trino 没有 branch DDL」对我们零影响——这是把 ref 管理放在 catalog 层顺带赚到的。
3. **`bronze.doc_asset` 是视图**，对它 UPDATE / DELETE / MERGE 会失败。改数据只能走 SQLMesh
   （它写的是 `sqlmesh__bronze.*` 物理表）。

#### 1.2 将来接 Spark 要做的事

Spark 用标准 Iceberg REST 协议就能连，不需要 Nessie 插件：

- `spark.sql.catalog.ctx.type = rest`，uri 与 Trino 的 `iceberg.rest-catalog.uri` **同值**；
- S3 凭据走 S3A（`fs.s3a.endpoint` / `path.style.access`），跟 Trino 的 `fs.native-s3`
  是两套配置，值必须一致——这是最容易只配一半的地方；
- `nessie-spark-extensions` **只在需要 branch/tag DDL 和 commit 元数据时**才装，纯读写不用；
  它跟 Spark 版本强绑定，版本对齐本身就是个坑。


### 2. bronze 对外是视图，物理表带版本号

```
bronze.doc_asset                              ← VIEW，下游只认这个名字
sqlmesh__bronze.bronze__doc_asset__995983642  ← BASE TABLE，真正存数据
```

每次变更生成新的物理表 + 把视图指过去；回滚 = 把视图指回去，旧表还在。
**推论：读 bronze 一律经 Trino / SQLMesh，不要用 pyiceberg 直连。**
物理表名带着快照版本号，没人应该去猜它。

### 3. FULL 模型不会自己重跑 —— 外部表的变化 SQLMesh 看不见

`raw` 是 **EXTERNAL** 表：SQLMesh 只知道它长什么样（列定义），不知道它里面多了几行。
所以 raw 进了新数据后跑 `sqlmesh plan --auto-apply`，会得到 `No changes to plan`，**一行都不刷**。

这是设计，不是缺陷：它让「什么时候重算」变成显式决策，而不是赌它自动跑。
现在的做法是 `make transform`（`--restate-model bronze.doc_asset` 强制重算）；
将来交给编排层——**Dagster 的 asset 依赖**（raw 的 asset 完成 → 触发 bronze）。
真正的自动化应该在编排层做，不该让模型自己轮询上游。

> 这条也顺带解释了为什么 `verify-bronze` 第一步是先触发 transform、再对口径：
> 反过来会得到一个必然失败的假断言。**数据进了 raw 而没人触发 transform，bronze 就是旧的。**

**状态库 = 计算的记忆**（决定下次谁要重跑），和 Iceberg 的 snapshot（数据的记忆）不是一回事。
现在放 PG 的独立库 `sqlmesh`（`state` schema），由 `contexta_sqlmesh` 角色独占 ——
库和角色都在 `conf/pg/pg-init.sql` 里建，`make up` 时幂等执行。

为什么不放 duckdb 文件了（原来就是 `.state/contexta.duckdb`）：它是**单文件单进程**的。
state 的本质是**共享记忆** —— CLI 跑一次 plan、编排层跑一次、以后还有 scheduler，
三者必须看见同一份记忆；放文件里这件事只能靠「别同时跑」回避。
换成 PG 之后还有一个立刻能测的性质：**把 `.state/` 整个挪走，SQLMesh 照样认得 prod 是最新的**
（duckdb 时代这一步会直接报 `Environment 'prod' must exist`）。`verify-state` 第 ③ 组钉的就是它。

### 4. silver：从「内容版本」到「对象当前态」

这一步最容易做错的地方，是没分清 bronze 和 silver 各自的主键是什么：

| | bronze.doc_asset | silver.doc_object |
|---|---|---|
| 主键 | `asset_id` = `doc_` + `sha256[:16]` —— **内容指纹** | `(source_id, object_uri)` —— **业务对象** |
| 回答 | 「有过哪些内容版本」 | 「现在有哪些文档、各自长什么样」 |
| 形态 | append-only 流水，同对象可多行 | 一对象一行，改了内容就更新那行 |
| 模型 | `FULL` | `INCREMENTAL_BY_UNIQUE_KEY` |

同一个文档改了内容 → 新 `asset_id` → bronze 多一行；silver 里还是那一行，只是 `current_asset_id` 变了。
`verify-silver` 的第 ④ 组就是造这个场景：同一个 S3 路径先写 v1 再覆盖成 v2，
断言 bronze 攒到 2 个版本、silver 仍是 1 行、且那行的内容版本换成了新的。

**为什么 silver 能上增量、bronze 不能**：bronze 的语义是「每个 asset_id 取最新一次接入」，
跨全表——新来一批也得重扫全部历史才能确认自己是更新的那个。silver 是 upsert，
新批次没碰到的对象原样不动（MERGE 规则三）。这里的收益不是「读得少」（结果集本来就小），
而是**写变成 upsert**：表结构、主键、下游依赖都稳定。

#### 「只读新行」试了两个方案，都不成立

**方案一：时间窗口** `WHERE ingested_at BETWEEN @start_tstz AND @end_tstz` → 跑出 0 行。
不在 SQL，在时钟：SQLMesh 的 interval 只推进到**已结束**的周期。今天进来的数据属于今天
这个还没结束的 interval，plan 到不了，`sqlmesh run` 也拒绝（`No models are ready to run`，
下次 `2026-12-04 08:00`）。结果是「当前态表」要等到第二天才看得见今天的数据。
附带踩到：`@start_ts` / `@start_tstz` 渲染出来**都是 varchar**（26 / 32 字符），
跟 `timestamp with time zone` 比较会被 Trino 拒；而且分隔符是**空格不是 T**
（`'2026-12-02 23:59:59.999999+00:00'`），所以 `from_iso8601_timestamp()` 反而报 malformed。
真要按窗口过滤，正确写法是 `CAST(@start_tstz AS TIMESTAMP WITH TIME ZONE)`。

**方案二：自引用水位** `WHERE ingested_at > (SELECT max(current_ingested_at) FROM @this_model)`
→ **会丢数据**。实测：表先有 34 行，新来 18 行，重跑之后表里只剩 18 行。
根因是 backfill 时 `@this_model` 解析成**逻辑视图**，指向的还是**旧**物理表 ——
水位读到旧表的 `06:31:58`，只捞出 18 行新数据，写进**新**的空物理表，旧的 34 行
留在已经被切走的旧表里。
教训：`INCREMENTAL_BY_UNIQUE_KEY` 非幂等（官方文档明说不支持 partial restatement，
restate 一律全表重建），**任何存在模型自己表里的「已处理到哪儿」都会在重建时失效**。
增量进度只能存在调度器的 state 里，不能存在数据表里。

#### 所以：读全量，写入 upsert

当前是「一对象一行」的投影，结果集和源表同量级，读全量没有性能问题，
换来一个更要紧的性质：**幂等**。不管 snapshot 重建、restate、还是换区间重跑，
结果永远等于「bronze 里每个对象的最新一行」。宁可多读，不能算错。

**什么时候该加窗口**：等 bronze 涨到「全量扫一次要几分钟」的量级，再按调度周期加窗口，
并接受「数据可见延迟一个周期」。那是容量问题、不是正确性问题——现在加只会换来一个会丢数据的隐患。

`verify-silver` 的第 ⑤ 组是这条的**回归测试**：它 restate 之后断言行数没塌、
逐对象内容版本仍对得上。谁要是哪天又把水位方案加回来，这组会红。

---

## 解析与切片：正文第一次进湖仓

到 `silver.doc_object` 为止，整条链搬的全是**元数据**：uri、sha256、size、content_type、title。
正文一直在 S3 里躺着，没有任何一层读过它。这不是漏洞，是刻意的边界（`ingest/fetch.py` 开头第 1 条
「只取元数据，不取内容」），但**链子到这里就断了**——没有正文，就没有切片；没有切片，就没有索引、
没有检索、没有答案。计划里 P1 的出门条件正是「raw → chunk → 索引 → answer 全通」。

### 落点：`bronze.doc_text`，而且是 EXTERNAL

同一层里两张表两个写入者，听起来别扭，但这是「能力决定归属」：

| 表 | 谁来算 | 为什么 |
|---|---|---|
| `bronze.doc_asset` | SQLMesh | 纯 SQL 能算（ROW_NUMBER 取每个 asset 最新一次）。交给 SQLMesh，白拿血缘和增量 |
| `bronze.doc_text` | **解析作业**（`python -m parse.run`） | 纯 SQL **算不出来**：要读 S3 字节、解 HTML，P2 还要 OCR。SQLMesh 在 `external_models.yaml` 里只声明、只读 |

这和 raw 两张表的处理方式完全一样（计划 §4.2 原话：「raw 表是 EXTERNAL——由 Dagster 写，
SQLMesh 只声明、只读」），区别只是这一层的名字叫 bronze。代价必须写在这儿：
**SQLMesh 看不见 `doc_text` 的内容变化**，所以切片不会自己刷新，必须由编排层的
`parse_doc_asset → silver_doc_chunk` 那条边 restate。这和「bronze 看不见 raw 的变化」是同一个问题，
解法也一样。

### 四种「没解出来」，各说各的话

只落成功的行，是最容易犯的错：「这 20 份文档去哪了」立刻变成只能翻日志回答的问题。
所以失败也落一行，但**不合并成一个 error**——它们的处置方式完全不同：

| `parse_status` | 含义 | 该做什么 |
|---|---|---|
| `ok` | 解出来了 | — |
| `unsupported_format` | P1 只认 markdown / text / html；pdf、docx 明确拒绝 | P2 上 docling 做版面还原 |
| `object_missing` | 对象已经不在 S3 上（历史版本被清理、验证造数跑完就删） | 去找源重接，不是修代码 |
| `content_mismatch` | 对象还在，但字节和接入时记录的 sha256 对不上 | **数据事故信号**：同一个 uri 被覆盖过 |
| `empty` / `error` | 归一化后为空 / 读失败解码失败 | 前者看源，后者修代码 |

`content_mismatch` 是这次顺手补的一道闸：不校验的话，我们会拿**现在**的字节去给**旧**的 asset_id
造文本，于是 chunk 挂在一个「说自己是 A 版、实际是 B 版内容」的资产下面——而且不报错。

当前真实分布：`ok` 48、`unsupported_format` 60、`object_missing` 196。
196 这个数不是坏消息，是**历史版本的对象已经被验证脚本清理了**，它被如实数出来而不是静默吞掉。

### 为什么解析作业走 Trino，而不是 PyIceberg

因为 `bronze.doc_asset` 在 Nessie 里**不是表，是视图**：SQLMesh 把物理表写成
`sqlmesh__bronze.bronze__doc_asset__<指纹>`，再建一个同名视图指过去。所以：

- `catalog.list_tables(('bronze',))` 只看得见 `doc_text`（我们这张真表）
- Trino 里 `SHOW TABLES` 却看得见 `doc_asset`（视图）
- PyIceberg 只能 load 表、不能 load 视图，直接调会得到
  `NoSuchTableException: Table does not exist: bronze.doc_asset` —— **而表明明是有的**

去读 `sqlmesh__bronze.*__<指纹>` 也能行，但那是内部实现：模型一改指纹就变，解析作业会突然读不到表。
走 Trino 读视图是走公开的那一面。

### 切片为什么按空行，为什么存 char 区间，为什么是 FULL

- **按空行**：P1 只求通。计划把「结构感知切片 + 证据锚点」放在 P2，现在就做标题树切分的代价是
  具体的——Stage 0 的假数据是一句话一份文档，拿它调「标题层级正确率」等于拿噪声调参。
  先按空行切，索引/检索/拒答立刻能真跑起来，P2 换切法只换这一张模型。
- **存 char 区间**：`anchor = <object_uri>#chars=<start>-<end>`。「锚点可解析率 100%」是 P2 的硬指标，
  它此刻就得成立。只存段序号的话，切分规则一变（P2 换标题树）旧锚点全部失效；char 区间换切法也指得回去。
  验证脚本第 ⑤ 组就是拿 `substr(原文, char_start+1, char_count)` 和 chunk 正文逐字比，**132/132 相同**。
- **FULL 不是增量**：切片的正确性依赖「整篇文档一起看」。增量补切片会在文档更新时留下新旧混排的 chunk
  ——同一份文档既有旧切法的块、又有新切法的块，两种切法的 char 区间互相对不上。
  几十份文档全量重算几秒钟，用 FULL 换「任何时刻都能重放出一样的结果」是划算的。

### 两处实现必须同口径（这是全链路最易悄悄分叉的地方）

解析层用 Python 算 `block_count`，SQLMesh 用 `split(text, chr(10)||chr(10))` 切块。
两边一旦不一致，就变成「这份文档应该有 5 块、实际 3 块」——**不会报错**，也没人会主动去查。
所以 `verify-parse` 第 ④ 组是逐份文档比对这两个数，不是只看总数。

同理，`chunk_id` 里绑了内容（`asset_id + 块序号 + 块内容` 的 md5）。
切法一改 id 就该变、没改就不许变——变了说明评测集里的引用会静默指错。第 ⑥ 组 restate 一次切片，
断言前后 id 集合**逐条相同**。

### 编排侧怎么接

```
raw_<source> → bronze_doc_asset → silver_doc_object → parse_doc_asset → silver_doc_chunk
```

- `parse_doc_asset` **即使上游 bronze 这次跳过了也照跑**：跑一次的成本只是扫一遍已解析指纹，
  而且它带自愈能力（上次崩了一半、某个格式后来支持了，这次都会补上）。幂等由 asset_id 保证。
- `silver_doc_chunk` **只在本次解析真写了新行时才 restate**：FULL 模型重算等于整表重建，
  文档量上来之后每小时重算一次是纯浪费。

---

## 证据锚点：`resolved` 必须是算出来的，不是标的

`silver.doc_chunk` 里原本有一列 `anchor`：`object_uri#chars=0-186`。拿它去原文截，
能逐字截回来，`verify-parse` 的 132/132 就是这么过的。

**但它是错的终态，错在两处。**

**第一处**：字符偏移不是所有格式的正确锚点。markdown / html 归一化成纯文本之后全局偏移是对的；
PDF 不是——它的正确锚点是**页码 + 页面坐标**。「第 186 个字符」取决于提取器怎么排的阅读顺序，
换个提取器就变了。

**第二处**：**一个 chunk 可能需要多个锚点**。一个 chunk 跨 PDF 两页时需要两个（每页一个 bbox），
才谈得上完整定位。字符串单列在结构上表达不了 N:1——真要表达只能塞 JSON 数组进字符串，
那就是在 VARCHAR 里重新发明 jsonb。

所以拆成 `silver.evidence_anchor`：一个 chunk 一个（P1）或多个（P2）锚点。

```
anchor_id  chunk_id      kind   locator                              resolved  object_uri
anc_8f2a…  chk_b371…     chars  {"kind":"chars","start":40,"end":47}  true      s3://…
```

`resolved` 是这张表存在的理由：**此刻这个锚点能不能解析回原文**。
它不是一个状态标记，是一个每轮重算都会重新算一遍的判断题。

### 为什么 locator 是 VARCHAR，而不是计划里写的 jsonb

计划 §4.3 写 `locator(jsonb)`——**那是 PG 的语法，而这张表在 Iceberg 上**。
Iceberg 的类型系统里没有 json，只有 string / struct / list / map。

三个选项，选了第三个：

| 方案 | 为什么不用 |
|---|---|
| PG 的 `jsonb` | 这张表不在 PG。PG 只放服务态，明细在 Iceberg |
| Iceberg `struct` | 类型安全，但 P2 加 `page`/`bbox` 就得 `ALTER TABLE`，违背「加 key 不改表结构」的初衷 |
| Iceberg `string` | 存 JSON 文本。采用 |

代价是没有类型安全：写错 key（`"strat"`）不报错，只会静默变成「解析不了」。用两道闸兜住：
写入侧只有 `silver/evidence_anchor.sql` 一个模型，以及 verify 里断言 key 集合。
**没有闸的裸 JSON 才是坑。**

### 最难的一条：证明 `resolved` 不是装饰

`resolved` 的定义是可执行的：按 locator 的区间截回原文，逐字相同。原文就在
`bronze.doc_text`（归一化正文）里，所以纯 SQL 算得出来，不用回 S3。

跑出来 147/147 全是 true。**问题恰恰在这里：全 true 很可能是它根本没在检查什么。**

所以 `verify-anchor` 第 ④ 组做了三个反事实——把区间故意改坏，看它会不会失败：

| 改坏方式 | 仍然匹配 |
|---|---|
| 起点偏移 +1（`char_start + 2`） | **0 / 147** |
| 长度减一（`char_count - 1`） | **0 / 147** |
| 改成 0-based（用 `char_start`，不加 1） | **0 / 147** |

第三条是顺手捡的，但它最值钱：它证明 `substr(…, char_start + 1, …)` 里那个 `+1`
**是被验证过的，不是习惯写法**。如果两种写法都过，说明这批数据里根本分不出 1-based 和 0-based，
那 `resolved` 的判别力就是假的。

### 再跨一次实现

第 ⑦ 组不用 SQL：Python 拿 `json.loads(locator)` 解出 start/end，再 `doc_text[start:end]` 切片，
和 chunk 正文逐字比。147/147 一致。

两种语言对「字符索引」各有隐含约定（Python 左闭右开、Trino 1-based + 长度），
**两边都错成一样的概率，比一边错低得多**。

---

## 词法索引：中文查得到，而且索引真的在干活

P1 的出门条件是「raw → chunk → **索引** → answer 全通」。这是第三截。

两个数据存储在这里第一次接上：正文和锚点在 Iceberg，索引在 PG。
接的方式不是「同步两张表」，是**从属**——`idx` 里的东西全部可由一次 build 重新长出来，
所以它带批次号、可整批丢弃、可回滚。

```bash
make index          # 语料没变就空转
make index-stats    # 哪批 ready、从哪版数据建的、多少块
make verify-index
```

### 为什么必须给 pg_bigm 编一个镜像

`pg_bigm` 不在 Debian / PGDG 的包里，只能源码编译。为一个扩展自建镜像不是随手决定，
判据只有一条：**两个字的中文查询词，索引能不能缩小候选。**

这张表是 `verify/m13` 第②组实测出来的（两万行、200 条真命中、「重启」在词中间）：

| 索引 | 规划器选择 | 索引返回的候选 | 读的堆块 | 耗时 |
|---|---|---|---|---|
| `gin_bigm_ops` | Bitmap Index Scan | **200**（= 真命中数） | 3 | 0.078 ms |
| `gin_trgm_ops`（强制走） | Bitmap Index Scan | **20000**（= 全表） | 229 | 11.5 ms |
| `gin_trgm_ops`（自由选择） | Seq Scan | — | 全表 | 1.9 ms |

要看清 `pg_trgm` 是**怎么**失效的，不能只看「有没有用上索引」：它的索引用得起来，
只不过**吐回全部行**。原因是它给中文抽出来的是哈希值
（`show_trgm('重启')` → `{0x3c9a2b, 0x95850a, 0xcfc7d1}`），不是字面子串；
两个字生成的三个三元组全带词边界填充，命中不了「网关重启之后」这种词中间的用法。

**这一条纠正了我自己的第一版判断**：我原本写的是「pg_trgm 凑不出完整三元组所以用不上索引」。
实测发现它用得上——只是没缩小任何东西。两种说法导出的结论一样，但只有后者能被断言住
（断言「索引返回的行数 == 全表行数」），前者只能靠嘴说。

### 索引的形态：三处不照计划做

计划 §4.3 写的是 `chunk_id, text, text_bigm, normalized_idents, index_release_id`。落地改了三条，
每条都记在 ADR 0003：

| 改动 | 理由 |
|---|---|
| 不建 `text_bigm` 列 | GIN 直接挂原 text 列就行。多一列等于正文存两份，换不来任何查询能力 |
| 加 `object_uri` / `anchor_id` / char 区间 | **服务的读路径不能依赖第二个存储**：命中之后立刻要拼引用，那一步要是去查 Iceberg，Iceberg 一慢接口就慢、一挂接口就挂 |
| 主键 `(index_release_id, chunk_id)` | 新旧两批要能共存（回滚用）。代价是查询必须带批次过滤 —— 用「`ready` 全库唯一」的部分索引兜住 |

第三条那个唯一索引不是洁癖：两个索引同时服务时，一半请求读到旧块一半读到新块，
**两边都不报错**，只是答案无法复现。

### `ILIKE` 那个坑：结果全对，索引全废

`gin_bigm_ops` 只支持 `~~`（LIKE）和 `=`，**不支持 `~~*`（ILIKE）**。

第一版 `search()` 写的是 `ILIKE`（想着顺便支持大小写不敏感）。症状是完美的：
查询返回正确结果、没有任何报错、日志干净——只是**每次全表扫**，语料一万块和一百万块一样慢。
是 DoD 第⑤组的 `EXPLAIN` 把它逼出来的。

现在第⑤组留着一条反向断言：**`ILIKE` 必须用不上索引**。将来谁为了「顺手支持大小写不敏感」
改回去，测试当场红。

代价是正文匹配大小写敏感。可以接受，因为标识符走另一条路（`normalized_idents` 构建时已全小写），
而标识符恰是对大小写最敏感的那类检索；中文没有大小写。

### `E1042` 与 `E10420`：精确性在排序上，不在召回上

`normalized_idents` 存成 ` e1042 e10420 `（去分隔符、前后留空格）：

- 去分隔符 → `E-1042` / `E1042` / `E_1042` 落同一个 token。用户不会记得有没有那个横杠。
- 前后留空格 → 查询模式是 `LIKE '% e1042 %'`，精确到整词。

但**召回仍然包含 E10420**：它的正文里有子串 `E1042`。词法检索不假装能做语义排除。
它必须做对的是排序：标识符命中记 2 分、正文命中记 1 分，于是含 `E-1042` 的块排前面，
含 `E10420` 的块跟在后面。DoD 第⑦组断言的就是这个顺序，而不是「E10420 不许出现」——
后者只有靠撒谎才能做到。

### 批次号为什么不是 uuid

`lxi_ + md5(data_release_id : 语料指纹)[:16]`。

B14 说「索引必须可重建」。如果批次号带 uuid 或时间戳，「重建一次」和「什么也没发生」
在账面上永远是两件事，这条要求就只能靠人相信。现在它是可断言的：同样的输入 → 同样批次号
→ 同样内容哈希（第⑧组）。顺带一个好处：语料没变时重跑是空转，不会每跑一次多一批垃圾。

`data_release_id` 钉的是构建时的 **Nessie main commit hash**，不是 SQLMesh 的 model fingerprint
——fingerprint 描述模型定义，模型没改但数据 restate 过，它一样。这里要回答的是
「索引读到的到底是哪一版数据」。

---

## 记录事实表：同一套问题，换了个「流水」

`silver.doc_object` 做完之后，「事件流 → 记录当前态」是同一道题换了个形状：
**流水都是流水，当前态都是当前态**。所以它和上面那一节是**同构的**，
差别只在两个地方 —— 主键是什么、以及「当前状态」由哪条事件说了算。

| | bronze.record_event | silver.record_current |
|---|---|---|
| 主键 | `(source_id, event_id)`，`event_id` 由 `(记录号, 事件类型, 发生时间)` 派生 | `(source_id, tenant_id, record_id)` |
| 回答 | 「发生过哪些事件」 | 「这条记录现在什么状态」 |
| 形态 | append-only 流水，一记录多行 | 一记录一行，新事件进来就更新那行 |
| 模型 | `FULL` | `INCREMENTAL_BY_UNIQUE_KEY` |

### 「哪几种事件合成一条记录」= 全部四种，口径只有一条

这条口径是真要拍板的业务问题（README 里挂了很久的那个）。最后定的是：

> **当前态只由 `occurred_at` 最大的那条事件决定。**

不是「`record_created` 说了算」，也不是「最后一个 `record_closed` 说了算」——
后者会让「关闭之后又收到一条评论」的记录永远显示已关闭，而那正是业务看板上最常见的卡点。

排序键写全三档：`occurred_at DESC, ingested_at DESC, event_id DESC`。
第二档管「同一时刻的两条不同事件」（补录撞车），第三档是**必须有的最终 tie-break**：
少了它 `ROW_NUMBER` 结果不稳定，restate 一次当前态就可能翻转 —— 那会让 DoD 时绿时红，
比直接错更难查。

### 主键为什么是三层

- `tenant_id`：契约只说 `record_id` 是 `REC-\d{6}`，**没承诺全局唯一**。跨租户串数是这个项目
  最贵的一类事故，所以租户进键 —— 宁可多一行，不许合并。
- `source_id`：沿用 bronze 那条用血换来的原则「跨源不合并」（见「第二个源」那节的破点二）。
  两个记录系统里的同号记录是两条记录，和 `silver.doc_object` 带 `source_id` 是同一个道理。

为了**真能验到**这一条，加了第二个记录源 `sources/seed_record_emea.yaml`：
造数用的 `record_id` 和 apac 完全一样，`tenant_id` 是 `emea`。加它只改了一个 YAML ——
因为契约已经在了，这正好又把「同一个契约下加源只改配置」验了一遍。

### `created_at` / `closed_at` 允许 NULL，而且 NULL 是有意义的

- `created_at` **只**取真的存在 `record_created` 事件的最早时间。没有就是 NULL。
  不拿 `min(occurred_at)` 冒充 —— 那会把「创建事件漏采了」粉饰成「它有创建时间」，
  而漏采本来就是要被看见的事。
- `closed_at` **只在当前处于终态时才填**，取最晚一条「关闭类」事件的时间；
  后来又来了把状态改回 `open` 的事件，这一格自动变回 NULL。
  「关闭类」= `event_type = 'record_closed'` **或** `payload.status ∈ (resolved, closed)`。
  为什么不只看 `event_type`：记录系统里 `status` 是业务真相、`event_type` 是动作类型，
  一次 `record_updated` 也可能直接把状态改成 resolved。
- `pii` **只升不降**：一条记录只要有一条事件是 `high`，整条记录按 `high` 对待。
  降级必须是显式动作，不能因为「最后一条恰好是条评论」就自动降下来。

### 迟到事件：这才是这张表不能「只读新行」的原因

文档那边不走增量是为了**幂等**；事件这边还多一条硬理由：

> 迟到事件按**到达顺序**看是新的，按**业务时间**看是旧的。

补录一条 `occurred_at` 在十天前的事件，它**不该**改写当前态，但必须进 `event_count`、
也可能把 `created_at` 前移。只有整组重算才能同时满足这两条。用「只读新行」的增量做，
迟到事件会被当成新状态写进去 —— 拿十天前的状态覆盖今天的状态，而且完全静默（表里永远有值）。

`verify-record-silver` 的第 ④ 组就是造这个场景：5 条事件跑完（状态 closed、创建 09:00），
再补一条 08:00 的 `record_created`，断言 `created_at` 前移到 08:00、`event_count` 从 5 变 6，
而**状态 / 优先级 / 处理人 / 最后事件时间 / 关闭时间一格都没动**。

### `verify-record-silver` 九组断言

`m8_record_silver.py`（data-model 仓的编号），19 项：

| 组 | 断言 | 为什么值得单独一组 |
|---|---|---|
| ① | 对外开放是稳定 VIEW，物理表在 `sqlmesh__silver` | 下游只认名字，不认带版本号的物理表 |
| ② | 造一个记录的完整生命周期（5 条事件，时间戳写死） | 时间戳写死 → `event_id` 稳定 → 每次跑都落 0 行，断言可以反复做 |
| ③ | 5 条事件 → 1 行，8 格逐格比对 | 状态取自最后一条、创建取最早 created、关闭取关闭那条 |
| ④ | **迟到事件**：创建时间前移，当前态一格不动 | 见上一节，这是「必须读全量」的唯一理由 |
| ⑤ | **重开**：关闭后再来事件 → `closed_at` 回 NULL | 防止「关闭时间一旦写上就永远留着」 |
| ⑥ | **跨租户不合并**：同号记录 apac / emea 各一行 | 租户不进键时表看着一切正常，只是把两家合成了一张 |
| ⑦ | 全表逐行：`current_event_id` == bronze 里该记录最晚那条（双向 EXCEPT） | 参照答案用另一条路径手写 SQL 算，不 import 模型定义 |
| ⑧ | 一记录一行（主键唯一） | |
| ⑨ | restate 后整表指纹不变；`silver.doc_object` 一行没动 | 增量模型重建必须幂等；加表不许动老表 |

探针记录号**每轮换一个**（`REC-900000 + epoch 秒 % 100000`）：事件是 append-only 的，
上一轮写进去的 7 条删不掉；固定号会让「第二轮跑到第 ③ 组时已经是 7 条事件、状态还被 ⑤ 改过」——
第一版就是这么红的。这和 `verify-silver` 每轮换一个对象路径是同一个办法。

---

## state：从 duckdb 文件搬到 PG

SQLMesh 的 state 是「**计算的记忆**」——决定下次谁要重跑。它和 Iceberg 的 snapshot
（数据的记忆）是两份独立的东西，所以搬家的时候数据一行都没动，但「记忆」要从零重建。

### 为什么非换不可

duckdb 那个 `.state/contexta.duckdb` 是**单文件单进程**。它只能证明「一台机器、一个进程」跑得通，
而 state 的本质是**共享记忆**：`make plan` 一次、编排层再 plan 一次、以后还有 scheduler，
三者必须看见同一份记忆。放文件里这件事永远只能靠「别同时跑」来回避 —— 而「别同时跑」
是纪律，不是结构。SQLMesh 每次启动都在警告 duckdb 不推荐用于生产，就是这个意思。

### 换了什么（四个地方）

| 改哪 | 改成什么 |
|---|---|
| `conf/pg/pg-init.sql` | 建 `sqlmesh` 库 + `contexta_sqlmesh` 角色；`REVOKE CONNECT ... FROM PUBLIC` |
| `transforms/config.yaml` | `state_connection.type: postgres`，库 `sqlmesh`，`state_schema: state` |
| `requirements-dev.txt` | 加 `psycopg2-binary`（理由见坑 17，不是重复依赖） |
| `infra/.env` | `SQLMESH_DB_PASSWORD`；`make up` 时 pg-init 会把库里的密码同步成这个值 |

那个 `REVOKE` 是关键：「业务角色读不到 state」如果靠「记得别 GRANT」，它就是没人去试而已。
撤掉 PUBLIC 的 CONNECT 之后，`contexta_model` 连 `sqlmesh` 库是**数据库级拒绝**：

```
FATAL:  permission denied for database "sqlmesh"
```

反过来也要拦。这两个角色的权限方向是**相反**的，所以不能合成一个：

| 角色 | 能 | 绝不能 |
|---|---|---|
| `contexta_model`（接入作业） | 写 `ops` / `gov` 三张表 | 改 state —— 改了等于让下游**静默不重跑** |
| `contexta_sqlmesh`（state） | 在自己的库里建 schema / 建表（重建记忆的能力） | 碰业务表 —— 读、写、DDL 全拒 |

`verify-state` 的第 ④⑤ 组把两侧都量了：只验「能写」等于没验，只验「拒绝」也不行 ——
把权限收得太紧，将来真需要重建记忆时反而建不了，所以还反过来断言它**能**在自己库里建表。

### 换的时候会丢什么

记忆清零。三个模型全部当「从没跑过」重新 backfill 一遍：

```
bronze.doc_asset      [full refresh (224 rows)]
bronze.record_event   [full refresh (35 rows)]
silver.doc_object     [insert/update rows (215 rows)]
```

**数据侧一行没变**（224 / 224 / 215 / 35 与切换前逐一对齐）。这就是「state 和 catalog 是两份记忆」
的实证：换掉记忆、不碰数据，结果必须收敛到同一处。要是 backfill 之后行数变了，
说明模型本身不幂等 —— 那是模型的 bug，不是搬家的 bug。

顺带复习坑 10：**全新 state 下直接 `--restate-model` 会报 `Environment 'prod' must exist`**。
bootstrap 的顺序永远是：先一次**普通** `plan prod --auto-apply` 把环境建出来，再谈 restate。

### 怎么证明真的换了（而不是只改了配置）

改配置是最容易糊弄的一步。`verify-state` 的第 ③ 组用的是唯一一个**配置伪造不出来**的证据：

```bash
mv transforms/.state /tmp/xxx      # 本地 state 文件整个挪走
sqlmesh plan prod --no-prompts     # → **No changes to plan: project files match the `prod` environment**
```

duckdb 时代这一步会硬错（`Environment 'prod' must exist`），因为记忆就在那个文件里。
现在还认得，说明它读的是 PG。同时 duckdb 文件的 mtime 停在切换那一刻 —— 它真的不再被写。

### 密码怎么走（这里有个「改壳不改芯」的坑）

`config.yaml` 里写的是**开发默认值**，目的是让裸 `sqlmesh` 命令也能跑。生产覆盖靠环境变量，
而 SQLMesh 认的名字是 `SQLMESH__` + 配置路径（双下划线分隔）：

```
SQLMESH__GATEWAYS__TRINO__STATE_CONNECTION__PASSWORD
```

注意 `trino` 是**网关名**，不是引擎名 —— 这一串跟着 config.yaml 里的 `gateways.trino` 走，改网关名就得改它。

所以我们 `.env` 里那个友好的 `SQLMESH_DB_PASSWORD` **必须显式桥接过去**，否则会出现最难查的一种状态：
改了 `.env`、pg-init 把库里的密码也改了、SQLMesh 还在用 config.yaml 里的默认值。
桥接在 Makefile 的 `WITH_ENV` 里，一行 `export`，注释写了为什么不能删。

（顺便记一个 shell 的坑：`WITH_ENV` 结尾必须是 `... || true;`，不能是 `:`。
Makefile 里 `@$(WITH_ENV) $(PY) xxx` 是拼接成一行执行的，以 `:` 结尾会变成
`: /path/python xxx` —— `:` 是内建命令、忽略所有参数，**整条命令被吞掉，而且不报错**。）


---

## 编排层：Dagster 把整条链串起来



```
raw_doc_asset  ──▶  bronze_doc_asset  ──▶  silver_doc_object
四段式接入            SQLMesh plan           SQLMesh DAG 传播
                      --restate-model        （不重复跑，只作证）
```

它存在的唯一理由，就是上一节那条流水线事实：**FULL 模型看不见外部表的变化**。
没有编排的时候，「数据进来了，去重算 bronze」靠人记得执行 `make transform` ——
漏一次，下游读到旧数据，而且**不报错**。

### silver 为什么不是第三个「独立执行」

加 silver 时最容易做错的一步，是给它在编排层也配一次 `--restate-model silver.doc_object`。
那样能跑通，但**算了两遍**。实测输出写得很直白：

```
$ sqlmesh plan prod --restate-model bronze.doc_asset
Models selected for restatement:
This causes backfill of the model itself as well as affected downstream models
└── bronze.doc_asset

**Models needing backfill:**
* `bronze.doc_asset`: [full refresh]
* `silver.doc_object`: [2026-11-01 - 2026-12-02]      ← 自己带上了
[1/1] bronze.doc_asset   [full refresh (98 rows)]
[1/1] silver.doc_object  [insert/update rows (96 rows)]   ← 同一次 plan 里算的
```

`--restate-model` 的语义是「重算这个模型**以及所有受影响的下游**」。
一次 plan 就把两级都算完了。

所以编排层上的 `silver_doc_object` 干的是三件别的事：

| 它做什么 | 为什么需要 |
|---|---|
| 在 asset 图里占位 | gold 将来要连它，不能在图里凭空长出一条边 |
| 作证传播真的发生了 | 证据取自 bronze 那次 plan 的输出，不额外查库 |
| 兜底 | 上游没报传播时自己跑一次**普通** plan 让状态收敛 |

**「确认它发生了」和「让它发生」是两件事**，编排层做前者。
这也意味着这个 asset 不能是空壳 —— 空壳会让编排图说谎。所以它有真输出（传播行数）
和真失败路径（plan 退出码非 0）。

兜底那条路径有个硬约束：**普通 plan 是幂等的，不是无条件重算**。已经对齐时它输出
`No changes to plan`，只有真漂移才补算。要是这里图省事写成无条件 restate，
「silver 本来就已经对了」和「silver 真错了」就被混成同一件事，真问题反而显不出来。
m4 的 ⑥ 专门测这条：兜底跑完必须**没有**重算任何数据。

### 三个决定

**1. Dagster 跑在宿主机，不进容器 —— 这是开发期取舍，不是架构决定。**
（原先写的理由是「代码全按 `localhost` 配，进容器要做两套 endpoint 解析」，**这条不成立**：
`catalog.py` 早就留了 `CONTEXTA_CATALOG_URI` / `S3_ENDPOINT` 环境变量口子，真要搬进容器改两个值就行。
真实理由见下一小节。）

**2. Dagster 不碰 Iceberg，只触发。**
它读 PG 的证据表、调 SQLMesh，自己不写一行数据。写入权仍在 data-model 手里，
两仓定界没变。也正因如此，它属于 data-platform 而不是 data-model。

**3. 下游靠「本批落了几行」决定跑不跑，不靠猜。**
这个数字不从 ingest 的返回值拿（`run()` 只回退出码），而是回查 `ops.run_evidence`。
那张表本来就是「写给别的系统看的证据」，编排层当它的第一个读者正合适。
好处很实际：raw 没新数据时 bronze 一行都不动，不是「跑了但没变化」——
后者会让 Nessie 里堆一串内容完全相同的 commit。

### 它跑在哪：「不在 docker」≠「不在平台里」

把平台拆成两层，这个位置问题就清楚了：

| | 数据面 | 控制面 |
|---|---|---|
| 谁 | Trino / Nessie / MinIO / PG | Dagster / SQLMesh state |
| 干什么 | 存、算 | 决定「什么时候、按什么顺序」 |
| 挂了的后果 | 读写停摆 | 暂时没人自动触发，手动跑照样通 |
| 现在跑在 | docker | 笔记本 |
| 部署时跑在 | 集群 | 集群 |

真实理由三条，都是「值不值」，不是「能不能」：

1. **改得勤**：`definitions.py` 一天改好几轮，容器化把反馈从 2 秒变成 2 分钟；
2. **它得吃两个仓的代码**：import `data-model` 的模块、调 `sqlmesh` CLI、读 `transforms/` 的配置。
   塞进镜像 = 把 `.venv` + 两个仓一起打进去（或 bind mount 整个工作区），两种都比直接跑重；
3. **它没有要保护的运行时状态**。数据面那些（Trino / Nessie / MinIO / PG）挂了是事故；
   Dagster 挂了重启就行，`.dagster/` 里的运行记录可重建。

换地方部署时它**必须在容器里**，而且是独立部署单元：`dagster-webserver`（UI + API）
+ `dagster-daemon`（schedule / sensor / 重试）+ PG 当 run storage，官方有镜像和 helm chart。
**职责一字不改，只是从笔记本搬进集群。**

搬家只改三处，全是配置级，不是重写：endpoint 从 `localhost` 换服务名；SQLMesh state
从 duckdb 换 PG（**已经换了**，见「state：从 duckdb 文件搬到 PG」，不用等到上云）；
Dagster run storage 从本地 `.dagster/` 换 PG。

### 这层是可以换掉的

它只做两件事：读 PG 证据、调 SQLMesh。业务逻辑在 `ingest.run` 和模型文件里。
换成 Airflow / Prefect / Argo / 甚至 cron + 一个脚本，业务代码一行不用动。
这是有意留的余地——**编排层一旦塞满业务判断，就锁死在某个工具上了**。

反过来，什么时候**可以不要编排器**：如果永远手动 `make orchestrate`。一旦要定时、失败重试、
「上游没数据下游别跑」这类语义，就得有一个。

### 按源拆 asset：源是**身份**，不是参数

第一版是「一个 `raw_doc_asset` + 一个 `source` 配置项」。能跑，但控制面是瞎的：
UI 里看到的是同一个 asset 被物化了 N 次，分不出哪个源跑过、哪天跑过，也不能「只重跑 emea」。

现在每个源长一个 asset，名字就叫 `raw_<source_id>`：

```
raw_seed_s3_apac  ┐
raw_seed_s3_emea  ├─▶ bronze_doc_asset ─▶ silver_doc_object      （契约 doc_asset）
raw_seed_verify   ┘
raw_seed_record_apac ─▶ bronze_record_event                        （契约 record_event）
```

两个决定：

- **raw 按源拆**（源是实体，配置项表达不了身份）；
- **bronze 按契约拆**（bronze 是「一张表」，两个源写的是同一张表 —— 按源拆会变成两个 asset
  抢一张表的物化权，谁先跑谁覆盖，那是 bug 不是设计）。

那么 `sources/*.yaml` 加一个文件，Dagster 里就自动多一个节点：asset 是工厂生成
（`_make_raw_asset(source_id)`），源清单从注册表读。**加源仍然只改 YAML。**

#### 扇入的坑：`get_latest_materialization_event()` 给的是**全局**最近一次

Dagster 的 asset 形参是静态的（`def bronze(raw_a, raw_b)`），源的数量是配置的，两者对不上。
可选的三种做法里选了「`deps` + 从 instance 查上游 metadata」，最省又最直接：

| 做法 | 问题 |
|---|---|
| 每个源写死一个形参 | 加源要改代码，「只改 YAML」当场作废 |
| `context.instance` 查上游 metadata | ✔ 选它 |
| bronze 自己去查 PG 证据表 | 要猜「哪些源属于这次 run」，更容易错 |

坑在于**必须按 `run_id` 过滤**：`get_latest_materialization_event()` 返回的是全局最近一次，
不一定是本次 run 的。不过滤的后果：只选了 `raw_seed_verify` 的 run 会读到上一次 apac 留下的
`rows_landed=2`，于是 bronze 白跑一次全量重算 —— 不报错，结果也不一定错，只是每次都白算。

`m4` ⑦ 就是钉这条的：bronze 的 `by_source` 里只许出现**本次跑过的那一个源**。
（这条断言还有一个好处：④「重跑不空转」之所以能过，靠的就是它没被污染。）

#### 顺带一条：判定逻辑要抽成纯函数

`_silver_decide(context, upstream, model)` 返回 `(结果, metadata)`，**自己贴 metadata 的是
asset 壳**。原因很实际：Dagster 的 `add_output_metadata` 只在真有 run 的时候可用，
函数被直接调用时（DoD 走这条路）会抛 `add_output_metadata is not set on the context`。
第一版就是把 metadata 写在判定逻辑里，逻辑对了、测试跑不了 —— 最后只能测「跑得起来」的假分支。

### 「落 0 行」有两种，必须分开判

| 现象 | 证据长什么样 | 含义 |
|---|---|---|
| fetch 读到 0 个对象 | 只有一条 `fetch=skipped` | 游标到头了，没有新东西 |
| 读到了但全被指纹去重 | 有 `land` 证据，`rows_landed=0` | 重跑同一批，数据早就进去了 |

两者对下游都是「别重算」，但对排障是完全不同的两件事。`definitions.py` 里是分开判的——
第一版只查 `land` 证据，把第一种当成「证据链断了」，一跑就炸。

三级链上这个判断会沿依赖边继续往下传：raw 落 0 → bronze skip → silver skip。
silver **不会**因为「上游刚刚跑过一次」就自己动 —— 它只看 bronze 返回的 `skipped` 字段。
m4 的 ④ 同时断言这三级的 metadata，少一级就等于没传。

### 为什么不用 `dagster asset materialize`

实测那个命令在这台机器上跑了两分钟还没结束，而且输出被缓冲，看着像卡死。
同一条链路走 Python API 只要 **2.5 秒**——它慢在每次都要走完整的 CLI 启动 +
instance 初始化，而一次性执行不需要这些。所以拆成两个入口：

| 命令 | 走什么 | 为什么 |
|---|---|---|
| `make orchestrate` | `orchestration/run.py`（直接调 `materialize()`） | 一次性执行，要快 |
| `make dagster` | `dagster dev` | 常驻 UI，启动慢无所谓 |

两条路径**用的是同一份 definitions、同一个执行器**，不是两套逻辑；
DoD 脚本走的也是这条。所以「本地跑通了、换个入口就挂」不会发生。

---

## 控制面：run storage 从 SQLite 搬到 PG

编排层自己也有记忆：**哪个 run 跑过、什么时候、结果如何、每个 step 的日志索引、
daemon 心跳**。它不在 SQLMesh 的 state 里，也不在 Iceberg 的 snapshot 里 —— 它在
`DAGSTER_HOME`（本仓的 `data-platform/.dagster/`）下面：

```
.dagster/
├── history/runs.db        # run + event_logs + daemon_heartbeats（SQLite）
├── schedules/schedules.db # 调度状态（SQLite）
└── storage/<run_id>/compute_logs/  # 每个 step 的原始 stdout/stderr 文件
```

这是**控制面最后一块本地态**。和 duckdb 那个 state 是同一个毛病，但更隐蔽：
`dagster dev` 单进程跑得好好的，一旦上 `dagster-webserver` + `dagster-daemon` 两进程
（要定时调度就一定要上），两个进程同时打开同一个 SQLite 会锁争用，最坏是文件损坏。

### 换了什么（五个地方）

| 改哪 | 改成什么 |
|---|---|
| `conf/pg/pg-init.sql` 第 4 节 | 建 `dagster` 库 + `contexta_dagster` 角色；角色直接当库 owner |
| `orchestration/dagster.yaml` | `storage.postgres.postgres_db`，密码走 `{env: DAGSTER_DB_PASSWORD}` |
| `requirements-dev.txt` | 加 `dagster-postgres`（run storage 的驱动，和核心包分开发布） |
| `infra/Makefile` | `DAGSTER_HOME` 指向 `.dagster/`，`dagster-home` 把 dagster.yaml 软链进去 |
| `.env` / `.env.example` | `DAGSTER_DB_PASSWORD` |

**角色直接当库 owner**，不是「建库再 GRANT public schema」。PG 15 起 `public` schema
归 `pg_database_owner`，只有库 owner 能在里面建表；先建库再补 GRANT 也能通，但那需要
`\c` 切库、多一步、而且**漏了 GRANT 就变成运行时才报错**。少一步就少一个坑。

同一个道理，`dagster.yaml` 里也**不写死连接串**：`DAGSTER_HOME` 必须存在且有这个文件，
Dagster 才会用它；文件不在就静默退回 SQLite run storage —— 又是「看着配了、实际没生效」。
所以 `orchestrate` 依赖 `dagster-home` 这个目标，而不是靠「我记得那个目录还在」。

### 顺手挖出两个真 bug

**① `materialize()` 不传 instance = 临时实例。** 这条命令跑了很久，「UI 里看不到任何 run」
一直以为是 `dagster dev` 没刷新。真因是 `materialize()` 默认自己造一个临时实例：
pipeline 名叫 `__ephemeral_asset_job__`，落盘在 `/var/folders/...`，跑完就删。
现在显式传 `DagsterInstance.get()`，CLI 的 run 和 UI 的 run 进**同一份** run storage。

> 顺带说清一个容易反过来认错的地方：job 名一直是 `__ephemeral_asset_job__`，**它不代表实例是临时的**。
> 判断「进没进 PG」只能查库，不能看名字。

**② 单例不 dispose，进程不退出。** `DagsterInstance.get()` 是进程级单例，自己起了后台线程。
换完之后 run 在 PG 里明明已经 success，脚本却挂在那儿不结束 —— 用 `python run.py | cat`
看输出的话，连 EOF 都等不到。`finally: instance.dispose()` 之后 4 秒收工。

（这个坑还有第二层，记在坑 20：**不要用管道读它的输出**。这次 DoD 脚本就是被这一层卡住的。）

### 怎么证明真的换了

`verify-run-storage`（m9）五组，其中第 ③ 组是唯一**配置伪造不出来**的证据：

```bash
mv .dagster/history /tmp/xxx     # 本地 SQLite 整个挪走
python -c '...DagsterInstance.get().get_runs()'   # → 13 个 run 照样列得出来
```

SQLite 时代这一步等于清空历史。现在还列得出来，说明读的是 PG。同时
`history/runs.db` 的 mtime 停在切换那一刻 —— 它真的不再被写。

第 ④ 组量**四向**权限，不是两向：

| 从 \ 到 | `contexta`（业务） | `sqlmesh`（state） | `dagster`（控制面） |
|---|---|---|---|
| `contexta_model` | ✅ 三张表 | ❌ 连不上 | ❌ 连不上 |
| `contexta_sqlmesh` | ❌ 连不上 | ✅ 自己的库 | ❌ 连不上 |
| `contexta_dagster` | ❌ 连不上 | ❌ 连不上 | ✅ 建表 |

**这张表第一版是红的**，而且红在最没想到的格子上：`contexta_dagster` 能连进业务库。
原因是 PG 默认把 CONNECT 授予 PUBLIC —— 之前只在 `sqlmesh` 库上 revoke 过，业务库这一侧
一直是开的。「连得上但没表权限」被当成过边界，其实不是：连进去就能读 `pg_catalog`、
就能把「权限没给」试成「权限给错了」。补齐的是迁移 `0006_revoke_public_connect.sql`，
显式 GRANT 的那一个角色（`contexta_model`，见 0004）不受影响。

### 并发：量过了，结论是「一部分人报错，不是静默坏掉」

state 和 run storage 都不在本地之后，「能不能并发」从纪律问题变成了可测问题。
所以做了一次取证（`make race-probe`，**不进 `make verify`** —— 它断的不是「必须成立」，是「实际会怎样」）。

隔离方式是克隆一份 state 库（`CREATE DATABASE ... TEMPLATE`），真正的 `sqlmesh` 库一个字节没动。
三个场景：

| 场景 | 结果 |
|---|---|
| 两个 plan 同时跑，项目**没有改动** | 都成功，`No changes to plan`。没有改动就没有 snapshot 写入，这条路根本没碰共享写 |
| 两个 plan 同时建**同一个新环境** | 1 成 1 败：`UniqueViolation ... "_environments_pkey"  Key (name)=(race_dev) already exists`。`_environments` 是纯 INSERT，没有 upsert |
| 4 个 plan 同时把**同一份改动** apply 到同一环境 | 1 成 3 败：`UniqueViolation ... "_snapshots_pkey"  Key (name, identifier)=(...) already exists`。这正是 `push_snapshots` 那段「先删全部、再插全部」的地方 |

失败的是**事务回滚**，不是半截写入：跑完立刻复查，prod 和那个环境都还报 `No changes`，
snapshot 一条没少（5 → 7，只多不少）。所以当务之急不是加锁，是**别让两个人跑同一份改动**——
现在这套（一个人、按需跑）本来就是安全的形态，「谁成功」不确定才是它真实的样子。

没测到的，说清楚：只在同一台机器、同一份 state、几乎同时启动、同一个环境下测过 N=2 / N=4。
**没有**构造「A 先读到一组旧快照、很久之后才 push」那种窗口 —— 那才是
`push_snapshots` 注释里真正担心的场景，要构造它得往 SQLMesh 里插睡眠。等真要上 scheduler 再说。

> 顺带一个发现：SQLMesh 的日志文件名只精确到**秒**（`logs/sqlmesh_<ts>.log`），
> 两个进程同秒启动会指向同一个文件。正常环境里两个进程同时 append 只是乱，不会出错；
> 取证脚本因此给每个进程分了一个 `--log-file-dir`，把实验噪声分出去。

---

## 调度：从「按需跑」变成「每小时自己跑」

这一步挂了很久，原因不是难，是**顺序**：定时的前提是「控制面没有本地记忆」——
run 历史和 state 只要有一个还躺在 `.dagster/` / `.duckdb` 里，daemon 一起来就会和 CLId
抢同一份文件。前两节把这两块都搬进 PG 之后，它才变成一件纯加法。

### 「多久跑一次」= 每小时整点，这个数字从哪来

不是技术参数，是业务口径：文档源是外部资料库，**小时级延迟可以接受**；
记录事件流跟着一起跑（4 个源共用一次 run，单次约 40 秒，间隔 3600 秒，不会堆叠）。
要改就改 `definitions.py` 里那一行 —— 但改之前先回答「多久必须看见上游的变化」。

时区写死 `Asia/Shanghai` 而不是留默认的 UTC：整点调度下两者本来就是同一时刻
（UTC+8 是整小时偏移），但**以后要是改成「每天 02:00」**，不写时区就会在 UTC 02:00
（北京时间上午十点）跑一次夜间批。

### 一个 job 跑全部源，不是每源一个 job

`ingest_all` 的 selection = 全部 asset 减去探针源 `raw_seed_verify`（它装的是 DoD 写进去的
测试对象，不该被定时任务当真数据接进来）。

不做「每源一个 job」的理由：bronze 是一次扇入（一张表、多个上游）。按源拆 job 的话，
同一小时内 bronze 会被 restate N 次 —— 它是 FULL，每次都全量重算。这和「按源拆 raw asset」
不矛盾：**raw 是身份，bronze 是表**。

代价说清楚：**任一源挂了，这次 run 的 bronze 与 silver 都不会跑**（Dagster 的下游语义）。
接受它的理由是上游挂掉本来就该让人看见，而不是让 bronze 拿半份数据算出「看起来正常」的新表。
真到「源多到互相不该牵连」那天再拆，那时代价换成 bronze 被算 N 次 —— 是个量的问题，不是对错问题。

### 默认状态 RUNNING，不用记得去按开关

起了一个没开的调度器，和没起区别只在心理上。要停：`make schedule-off`
（`dagster schedule stop ingest_all_hourly`），再开：`make schedule-on`。

### daemon 需要 `workspace.yaml`，而它缺了**不报错**

`dagster dev -f definitions.py` 的 `-f` 是 dev 命令自己的参数，`dagster-daemon run` 没有它。
daemon 只认 `DAGSTER_HOME/workspace.yaml`。少了这份文件，daemon 会**正常起来、正常心跳、
然后一个 tick 都不产生** —— 因为它不知道去哪儿加载 schedule。表是空的、日志是干净的。
所以 `orchestration/workspace.yaml` 和 `dagster.yaml` 是同一套待遇：唯一真相在 `orchestration/`，
`.dagster/` 放软链，`make dagster-home` 和 `definitions.py` 两处都补（见坑 22）。

### 同一时刻只跑一个 run

`dagster.yaml` 里配了 `QueuedRunCoordinator` + `max_concurrent_runs: 1`。
这不是性能配置，是**正确性配置**：`make race-probe` 已经量过，4 个 plan 同时 apply
同一份改动会撞 `_snapshots_pkey`（失败是事务回滚，不会写坏，但白跑）。
排队挡不住 SQLMesh 的锁问题，它挡住的是**我们自己**会制造的那种并发。

代价：run 不再就地开跑，而是先 QUEUED 等人（daemon）来取。所以 **daemon 没起来的时候，
UI 点「Materialize」会一直停在 QUEUED**。`dagster dev` 自带 daemon，`make dagster` 不受影响；
`make dagster-daemon` 与 `make dagster` 是**二选一**（两个 daemon 会让同一个整点被 tick 两次）。

### 怎么判断它真的在跑：查 PG，别查进程

`ps | grep dagster` 是骗人的：`dagster dev` 自带一个 daemon，手工起的是另一个，长得一模一样。
真正的证据只有两条 —— 心跳有没有在跳、schedule 有没有产生 tick，而它们都在 `dagster` 库里：

```bash
make daemon-status
```

它打四段：各 daemon 线程的心跳年龄、代码里声明的 schedule、PG 里**实际生效**的 cron 与状态、
最近 5 条 tick（带它调度出的 run_id）。`DECLARED_IN_CODE` 不是「没开」，意思是「用户没显式
start/stop 过，按代码里的默认状态跑」。

### `verify-schedule` 七组断言

`m10_schedule.py`（data-platform 仓），24 项：

| 组 | 断言 | 为什么非它不可 |
|---|---|---|
| ① | cron / 时区 / 默认状态 / 挂的 job；job 覆盖的 asset 集合 == 期望 | 在**干净子进程**里读，不让后面的环境变量污染答案 |
| ② | `PostgresRunStorage` + `PostgresScheduleStorage` + `QueuedRunCoordinator(1)` | schedule storage 是最容易漏的那块：run 搬了、调度状态还躺本地 |
| ③ | daemon 起得来，心跳真的写进 PG | 「进程还在」不等于「它在干活」 |
| ④ | 到点真的 tick 了（SUCCESS），且**拿到了它产生的 run_id** | 这是全脚本唯一「配置伪造不出来」的一格 |
| ⑤ | 那个 run 终态 SUCCESS，物化的 asset 集合不多不少 | 顺带证探针源没被定时任务碰 |
| ⑥ | 三张表主键唯一、bronze 行数 == raw distinct | 每小时跑一次，幂等坏了表会慢慢跑胖 |
| ⑦ | 本地 `schedules.db` / `runs.db` 的 mtime 一格没动 | 用「有没有被写」当判据，不是「文件在不在」 |

④ 要一次真实的 tick，而真实周期是一小时 —— 等不起。所以 `definitions.py` 留了一个显式口子
`CONTEXTA_SCHEDULE_CRON_OVERRIDE`，只在 daemon 那个子进程里设成每分钟，被设时打一条 stderr 警告；
① 又在**不带它**的子进程里断言真实 cron 仍是整点。默认值有独立证据，不靠自我保证。

### 顺带量到的一件事：库里那个 cron 是**展示用的副本**

用覆盖值跑过之后，`jobs.job_specific_data.cron_schedule` 会一直停在 `* * * * *`。
但不带覆盖重启 daemon，到点**不会**每分钟 tick（实测 45 秒内零 tick）——
真正决定 tick 的是代码里的 cron，库里那份是给 UI 和 `schedule preview` 看的。
不知道这一点会被那个副本吓到，跑去手工改库。

### 还没做的

- **retry / 告警**：现在一次 run 失败就是失败，没人知道。上 `RetryPolicy` 和通知是下一件事；
- **多 worker**：`max_concurrent_runs: 1` 是「一台机器一个人」的形态，真要并行得先解决 SQLMesh 的锁；
- compute log 还在本地 `.dagster/storage/<run_id>/`（见上一节）。

## 失败之后：重试与告警

到「调度」那一步为止，所有 DoD 验的都是**对的时候是对的**。这一节验的是**错的时候会发生什么** ——
上了定时之后，唯一会悄悄伤人的故障是「run 红了，然后什么都没有发生」：没有重试、没有通知，
第二天的表还是昨天的，而盘里看起来一切正常。

### 重试：3 次机会，30 秒封顶

`RetryPolicy(max_retries=2, delay=10, backoff=EXPONENTIAL)` 挂在**三类 asset 上**
（raw / bronze / silver 各一个工厂，改了工厂就覆盖全部 9 个 asset）。

两个数字都是按这台机器上的真实失败模式定的：

| 会自己好的失败 | 不会自己好的失败 |
|---|---|
| PG 连接被重置、Trino 还在起、Nessie 正在 GC 锁一下、对方 HTTP 抖一下 —— 几秒内恢复 | SQL 写错、契约对不上、state 库权限不对、上游真挂了 —— 重试 100 次也没用 |

所以策略是「给瞬时故障一次机会，然后立刻说」，不是「尽力救回来」。时间预算也算过：
最坏 30s/asset，7 个 asset 全挂是 3.5 分钟，仍远小于 1 小时的调度间隔 ——
不会和下一次 tick 撞车（撞车会撞上 SQLMesh 的 `_snapshots_pkey`）。

**证明重试真发生了**（`verify-retry-alert` ②）：跑一次注入失败的 run，然后在两个独立地方看——

- `run_step_stats` 里那一步的 `attempts == 3`
- `event_logs` 里 `STEP_UP_FOR_RETRY` 出现 2 次

只写一行 `RetryPolicy` 是不会让库里多出 `STEP_UP_FOR_RETRY` 的。这条 DoD 每次要跑 40 秒，
就是这个成本。

### 告警：文件是地面真相，webhook 是当场能看见的那条路

两条**都**要有，不是二选一：

- `.dagster/alerts/failures.jsonl` —— 总是写。IM 消息会被刷掉、会被撤回、换群就没了；
  文件在，事后才查得动。
- `CONTEXTA_ALERT_WEBHOOK` —— 配了才发。支持三种外壳：`text`（默认，自建接收端就能收）、
  `wecom`（企业微信群机器人）、`feishu`（飞书自定义机器人）。

**配了之后要确认它真的到了消费方**（坑 87）。daemon 跑在容器里，容器没有 `.env`，
所以这两个变量必须在 `docker-compose.yml` 的 `dagster-daemon.environment` 里透传 ——
少了那一行，宿主机 `make verify` 照样全绿，容器里的告警照样只落文件。
填完在 `infra/.env` 之后：

```
make alert-test      # 真发一条假告警；没配退 2 / 发失败退 1 / 发出去了退 0
make down && make up # 让容器读到新变量（compose 的环境是建容器时定的）
```

`alert-test` 和 `verify-retry-alert` 是**互补**的：前者验「这台机器上填的那串地址」，
后者验「代码拿到地址之后会不会发」。前者不进回归 —— 进了就等于让 CI 依赖别人的服务在线。

**投递失败不抛异常**：webhook 502 / DNS 不通时抛出来，只会让 sensor 也红一次，
然后你在「两个失败」里找原因 —— 真正该修的上游反而被埋了。所以只记录结果，
返回值里带 `webhook: error:URLError` 这种话，`verify-retry-alert` ⑥ 就断这个。

**自检不写真实告警文件**：`alert-test` 写临时目录。在值班记录里留一行「其实没出事」
的告警，下次归因要多花十分钟 —— 地面真相被测试污染比没有被污染更难查。

### 为什么不把逻辑写在 sensor 里

`run_failure_sensor` 只给一个 `context`，而 dagster 1.13 **没有公开的
`build_run_failure_sensor_context`** —— 想测 sensor 函数本身，只能伪造 context，那测的是伪造品。
所以拆成两个纯函数：

```
orchestration/alerts.py
  from_instance(instance, run_id) -> FailureAlert | None   # 取数：run 没失败就返回 None
  deliver(alert, path=, webhook=, fmt=) -> dict            # 投递：落文件 + 可选 POST
orchestration/definitions.py
  alert_on_run_failure(context)                            # sensor：两行胶水
```

这和 `_silver_decide` 是同一个理由：**能测的逻辑，不要放在只有起 run 才走得到的地方**。
`from_instance` 返回 `None` 那一句也不是防御性代码 —— sensor 可能被重放，
「重放一次的副作用是多发一条失败通知」比漏发更难解释。

### `verify-retry-alert` 七组

① 策略挂在 asset 上（读解析后的定义对象 `node_def.retry_policy`，不是 grep 源码；三类都覆盖）
② 重试真发生（attempts + `STEP_UP_FOR_RETRY` 双来源）
③ 失败 run 产告警，且带 failing step / 原因 / run_id（真实 run，不是伪造 context）
④ 成功 run 返回 `None`（防「每次 run 都发一条」式假告警）
⑤ webhook 真发出（本地起一个接收端作证；`text` 与 `wecom` 两种外壳都验）
⑥ 通道挂了不炸（连不上照样落文件，webhook 那一路记 `error:`）
⑦ sensor 注册且默认 RUNNING（不 RUNNING 的失败传感器比没有更坏）

---

## 常驻：daemon 不能靠记性

`verify-schedule` 证明的是「daemon 在的时候 tick 会发生」。这一节要证明的是
**「没有人的时候它还在」** —— 一个只在你想起来时活着的调度器，和没有调度器区别只在心理上。

### 为什么不是 launchd

launchd 是 macOS 上更合适的答案（不吃 docker 资源、开机就在）。但这台机器的 launchd 域
被环境限制了：`launchctl bootstrap` / `load` / `submit` **全部返回 `5: Input/output error`**，
只有读操作（`print` / `list`）正常。连一个 `sleep 120` 的最小 plist 都一样报错 ——
说明不是 plist 写错，是这条路走不通。装不上又验不了的东西不能算做完，所以改成容器。

那条 launchd 的配置**已经删掉**了：留一份装不上的配置，会让人以为还有第二个选择。

### 容器 + `restart: unless-stopped`

```yaml
dagster-daemon:
  build: {context: .., dockerfile: infra/Dockerfile.daemon}
  restart: unless-stopped
  volumes:
    - ../..:/ctx:ro                                  # 代码只读
    - dagster_home:/ctx/data-platform/.dagster       # 运行态可写（嵌套挂载）
```

`unless-stopped` 的语义要逐个说清楚，因为「常驻」这个词经常被理解成「停不掉」：

| 发生什么 | 容器 |
|---|---|
| 进程崩了 / 被信号打死 | **自动拉起来**（这就是守护） |
| `make daemon-down`（`docker stop`） | 停着，**不**擅自起来 —— 尊重人的意思 |
| 机器重启 | 跟着 docker 起来 |

### 镜像里只有依赖，代码是挂进去的

`Dockerfile.daemon` 只 `pip install` 一份 `infra/requirements-dev.txt` —— **同一份**，
不另写容器专用清单（两份必然漂移，漂移出来的缺口只在容器里表现成 ImportError）。
代码用 bind mount，理由和「Dagster 跑在宿主机」那条一样：改一行 SQL 不该等一次镜像构建；
而且镜像里塞代码的坏处是「改了代码忘了重建，跑的是旧代码而你看不出来」。

### 地址全要换：容器里的 localhost 是它自己

| 配置 | 宿主机 | 容器里 | 怎么给 |
|---|---|---|---|
| Dagster run storage | localhost | host.docker.internal | `dagster.yaml` 里 `{env: DAGSTER_PG_HOST}` |
| 接入作业的 PG | localhost | host.docker.internal | `PG_HOST`（`ingest/db.py` 本来就读环境变量） |
| SQLMesh 的 Trino / state | localhost | host.docker.internal | `SQLMESH__GATEWAYS__...__HOST`（SQLMesh 的 env 覆盖约定） |
| MinIO / Nessie | localhost | host.docker.internal | `S3_ENDPOINT` / `CONTEXTA_CATALOG_URI` |

`dagster.yaml` 的 hostname 改成 `{env: DAGSTER_PG_HOST}` 而不是复制第二份配置文件：
两份配置 = 两份会各自漂移的真相。默认值 `localhost` 写在 `.env` 里，所以「唯一一份配置」没破，
破的只是「唯一一个写死的地址」。

### 一个启动脚本，两处用

`orchestration/run-daemon.sh` 既是容器的 CMD，也是手动排障的入口。它处理三个环境差异：

- **用哪个二进制**：容器里 `/ctx/.venv` 是**宿主机**的 venv（代码是挂进来的），
  它的 shebang 指着 macOS 的 python，执行时报 `cannot execute: required file not found`
  —— 只说「找不到文件」，不说「找的是 python」，足够把人引向怀疑挂载。所以判 `/.dockerenv`：
  容器里用镜像里的 `/usr/local/bin/dagster-daemon`，宿主机用 venv 里那个。
- **`.env` 的语义**：**补缺，不覆盖**。`set -a; . .env` 是无条件赋值，会把 compose 传进来的
  `DAGSTER_PG_HOST=host.docker.internal` 盖成 `localhost`，症状是「Connection refused」，
  像 PG 没起。做法是 source 前后做一次环境还原。
- **两份配置**：`DAGSTER_HOME` 里必须有 `dagster.yaml` / `workspace.yaml`，缺了 Dagster
  不报错、直接退回 SQLite。这一步放在 daemon 启动**之前**（`definitions.py` 里那份兜底太晚了）。

还有一句必须显式写：`dagster-daemon run -w $DAGSTER_HOME/workspace.yaml`。不带 `-w` 时它
不在 DAGSTER_HOME 找 workspace，而是在**当前目录**找，找不到就报
「No arguments given and no [tool.dagster] block in pyproject.toml found」——
这句会把人引向「是不是少了配置文件」，实际是「少了 -w」。宿主机上一直没暴露，是因为
`make dagster-daemon` 会先 `cd orchestration`，正好撞上。

### `verify-daemon` 七组

① 容器在跑 + 重启策略是 `unless-stopped`（读 `docker inspect`，不是读 YAML 文本）
② 容器里 dagster / sqlmesh / psycopg2 / pyiceberg 真能 import，dagster 版本 1.13.x
③ 容器里的 run storage 是 PG，DAGSTER_HOME 里两份配置都在
④ `/ctx` 是只读挂载、DAGSTER_HOME 是可写命名卷
⑤ 心跳新鲜（看 PG，不看进程名）
⑥ `instigators` 里有 `ingest_all_hourly`（workspace.yaml 解析不到时，daemon 会正常心跳、一个 tick 都不产生）
⑦ **两个方向**：进程意外退出 → 自动拉起（新 `StartedAt` + `RestartCount` 增加 + 心跳继续 + 仍连 PG）；
`docker stop` 之后 → **不**被擅自拉起，再手动 start 恢复

⑦ 有个坑值得记：**`docker kill` 不会触发重启策略**。docker 把 kill / stop 记成「人为停止」
（内部 `HasBeenManuallyStopped` 标记），策略于是故意不生效 —— 那是「别把我要停的东西拉起来」的本意。
第一版就是拿 `docker kill` 测的，容器死了、`RestartCount` 一动不动，看着像策略没生效。
正确的做法是从容器**内部**给 PID 1 发 SIGTERM（slim 镜像里连 `ps` / `kill` 二进制都没有，用 python 发信号）。

### 代价（说清楚，不藏）

- 镜像 1.02 GB，首次构建约 11 分钟（PyPI 下载为主）。
- 镜像基础是 Python **3.12**，宿主机是 3.13 —— 这台机器拉不到 `python:3.13-slim`
  （Docker Hub v2 registry 一直 Bad Gateway，本地只有 3.12 / 3.11）。遇到「只有容器里才失败」的
  语法问题，先想这个。
- **不要同时**跑容器里的 daemon 和 `make dagster-daemon`：两个 daemon 看同一份 PG 里的调度状态，
  同一个整点会被 tick 两次。
- compute log 仍然写本地（容器里是命名卷），没进 S3 —— 和上一节说的一样，那是产品决定。

---

## RAG 骨架：一条命中的三种结局

前面几节证明的是「数据对、锚点准、索引快」。这一节要证明的是另一件事：
**用户点发送的那一刻，这些性质还在不在。**

一次检索命中可以走向三种结局。它们看起来都是「接口回了一个 JSON」，
但该做的事完全不同：

| 结局 | 触发条件 | 响应长什么样 | 该被叫醒的是谁 |
|---|---|---|---|
| 正常 | 证据齐 + 生成成功 | 五字段齐全，`refused: false` | 没人 |
| 降级 | 证据齐 + **生成挂了** | 摆出原文 + 完整引用，`degraded: true` | 看 provider |
| 拒答 | **证据不成立** | `refused: true` + 可区分的原因 | 看数据 / 看索引 / 看 Trino |

混成一个 500 的后果很具体：日志里这三件事长一个样，值班的人分不清该翻哪个系统的日志。
所以 `degraded` 和 `refused` 是两个独立的布尔，而不是一个 `ok: false`。

### 拒答用 200，不用 4xx

「没有答案」不是传输层错误，是一个**有理由的结果**。用 4xx 表达它的后果：
客户端要么把「没找到资料」当成 bug 抛给用户，要么在 `catch` 里把它和服务故障一起重试 ——
而重试对拒答毫无用处（数据没变，结论不会变）。

拒答的理由是三个，不是「一个失败」：

- `no_hits` —— 语料里没有。修法是补文档，不是修代码；
- `unanchorable` —— 命中了，但指不回原文。修法是查索引和锚点的一致性；
- `anchor_check_unavailable` —— 校验本身做不了（Trino 挂了 / 超时）。修法是看 Iceberg 那一侧。

第三个是这一节里最值钱的一条。

### 校验做不了的时候，答案是「不答」

`/rag/answer` 在返回之前，会把每条引用的 `evidence_id` 拿去 `silver.evidence_anchor`
批量查一次，要求「找得到 + `resolved = true`」。

查不了的时候有两条路：放行（相信索引）或者拒答。**选拒答。**

因为「这次没答案」是可恢复的（重试就好），而「引用是假的」不会报错 ——
它看起来完全正常，用户点开才发现文档里没这段。到那一步，毁掉的不是这一次答案，
是以后所有引用都不被信任。

验证这一条的办法是把 `TRINO_PORT` 指到 1（必然连不上），期望 `refused: true`
且理由是 `anchor_check_unavailable`。**它证明的是「查不了」不会被当成「没问题」。**

### 为什么只有 `/rag/answer` 回查，`/rag/search` 不查

两个接口的承诺不同：

- `search` 返回**候选**，明说「这些可能相关」。它不构成断言，不为引用担责；
  给它加一次跨存储查询，等于让检索接口跟着 Iceberg 一起慢、一起挂。
- `answer` 返回**结论**，每条都挂着引用。这里必须回查。

一句话：**承诺越重，校验越严。** 这一条同时解释了为什么 `/rag/search` 允许返回锚点已坏的块
（DoD ③ 组故意造了一条，它确实能被搜到），而同一个东西走到 `/answer` 就会被拒。

### 索引不是真相 —— 这一条被造出来了

`idx.chunk_lexical.anchor_id` 是构建时抄过去的一个字符串。它**自称**指向一个锚点，
索引本身证明不了这一点。

DoD 的 ③ 组往当前 ready 批次里插了一行，锚点指向一个不存在的 id，
然后拿一个独特词去查。期望的结果不是「查不到」，而是：

- 塞之前：`no_hits`（说明后面的拒答不是碰巧）；
- 塞之后：`unanchorable`，且 `citations` 为空数组。

**「索引说它有锚点」和「锚点真的存在」是两件事**，这句话只有在有人故意把它们拆开过一次之后，
才算被验证过。

### 幂等：唯一约束，不是日志

计划 B9 要求 `idempotency_key` 落库，但表清单里没给它位置（见 ADR 0004）。
落成 `ops.idempotency_key`，主键就是 key。

不用 `ops.audit_event` 查重，理由只有一条：**那是个唯一约束问题，不是日志问题。**

```python
if not _audited(key):   # ← 两个并发请求同时在这里得到 False
    do_side_effect()
    _audit(key)
```

中间那段空白没有任何东西能拦住它们。给审计表加 `UNIQUE(key)` 又和它的语义冲突
（审计要如实记录，包括重复）。所以裁决交给数据库：`INSERT ... ON CONFLICT DO NOTHING RETURNING`，
抢到的那一个才执行。

DoD 里最硬的一条断言是：**两次响应的 `executed_at` 逐字节相同**。
重跑必然产生新的 `now()`，所以时间戳没变就是「没重跑」的证据 —— 不需要看日志。

同 key 不同请求体一律 409。只按 key 去重会得到一个很难查的行为：
**改了参数重试，却拿到上一次的结果**，而且它不报错。

### 问句和子串之间，还差一层

词法索引只做子串匹配，而接口收到的是问句。「重启网关的步骤是什么」在语料里有答案，
但整句作为 `LIKE` 模式一条都查不到 —— 因为正文里不会出现「是什么」这三个字。

所以检索前先把问句拆成候选词，**从具体往宽泛试，一命中就停**：

1. 标识符（`E1042` / `INC0012345`）—— 词法层有专门的精确路；
2. 整句（去掉标点）—— 短查询和直接贴错误码时最准；
3. 切片（按疑问词和助词切开，长词优先）—— 兜底。

响应里带 `query_strategy`（`ident` / `whole` / `term` / `none`），
因为它让「为什么这条问句查得到 / 查不到」变成可观测的事实。
没有它，空结果只能靠猜是「语料里没有」还是「查询词切坏了」——
而这两种情况的修法完全相反。

### 取证

`verify/m14_rag_g1.py` 九组 **41 项**全绿：

- 五字段逐个断言非空，且 `release_id` 必须**等于**当前 ready 批次（不是随便一个字符串）；
- 每条引用按 locator 的字符区间截回原文，和 `quote` 对齐；
- 无锚点拒答（带反事实：塞之前 `no_hits`，塞之后 `unanchorable`）；
- 降级不拒答（`degraded: true` 且 citations 仍在）；
- Trino 不可达 → fail-closed；
- 幂等三次（重放 / 计数 / 409）；
- `trace_id` 能在日志里按 id 找到同一行；
- G1 门：`chat → retrieve → generate → citations` 一条链，`citations ≥ 1`；
- 权限边界：`contexta_model` 在新表上零授权。

---

### 索引接进链了 —— 理由不是「省一次手动跑」

`build_lexical_index` 现在是 `ingest_all` 的最后一节，挂在 `silver_doc_chunk` 下游。
它自己幂等（语料没变就空转，两秒），所以接进去**省不下多少时间**。

真正的理由是另一件事：**配对会静默过期。**

`idx.index_release.data_release_id` 钉的是构建时的 Nessie commit。手动跑的时候，
「今天改了一批文档、忘了重建索引」的后果是：服务照样答得好，只是答的是**旧版本**的内容。
它不报错、不降级、日志里什么都没有。等到某天有人发现「这段文档明明改了」，
没人会想到去查索引批次。

接在链上就没有这个窗口 —— 它跟着 chunk 走。

两个设计细节：

- **全局一个 asset，不按契约拆**。`idx.index_release` 上那条「同时只有一个 ready」的
  唯一约束写的就是全局语义。按契约拆成两个 asset，它们会互相顶替对方的 ready 批次，
  直接把索引打回退。
- **不进单源链**（`chain_for` 里没有它）。单源 run 是「只重跑这个源」，索引是全局快照，
  混进去会让「重跑一个源」变成「重建整个索引」。单源 run 之后索引会滞后，
  下一次定时补上 —— 这个滞后是**已知且可见**的，比混进去造成的越界好。

m10 为此加了两条断言：run 之后仍有一个 ready 批次，且它的 `data_release_id`
**等于当前 Nessie main**。断言的是配对，不是「跑过」——「跑过」用 tick 的 SUCCESS 就能证明，
而那恰恰证明不了配对。

---


## 发布控制面：让「不能发布」成为机器说得出口的事

前面所有证据（索引、融合、可重建）都回答了「系统对不对」。
这一节回答另一个问题：**发出去的是哪一版，谁能说清楚。**

它的存在理由在计划 §6.11 写过一句很准的话：

> 两个仓各自绿了，不代表「数据版 + 索引版」是配对的。
> 所以配对校验只能放在发布口。

`make verify` 全绿、两个仓都干净，仍然可能发出去一个「索引钉着昨天的数据」的版本 ——
因为没有任何单仓的测试能同时看到两边。

### manifest 不可变，指针可覆盖

两张表，职责不重叠：

- `ops.release_manifest`：append-only，每发布一次一行，永不修改；
- `ops.release_pointer`：upsert，每个 env 一行，「此刻用哪一版」。

**回滚不改 manifest，改指针。** 所以「发出去过什么」全都留着，包括被回滚掉的那些。
合成一张表的后果是回滚要 UPDATE 历史记录里的一列 —— 那之后它就不再是历史了。

指针 `env` 作主键，所以「同一环境只有一个当前版本」是数据库强制的事实。
和 `idx.index_release` 那条「同时只有一个 ready」是同一个判断：
服务态最怕的不是选错版本，是**两个版本同时活着**。

### 配对校验必须从两个来源取值（这一条是踩出来的）

第一版写的是：

```python
row = SELECT index_release_id, data_release_id FROM idx.index_release ...
components["data_snapshot"] = row.data_release_id
if idx_row.data_release_id != components["data_snapshot"]: raise
```

**校验恒真。** 两边取的是同一个值。

当时的想法是「同一个来源取，两边才对得上」—— 恰好相反。配对校验要抓的是
「索引落后于数据」：文档改了、Nessie main 往前走了、而索引还是旧的。
这种情况下两边**必然不同**，而只有从两个不同来源取值，这个差异才可能出现。

现在 `data_snapshot` 取 `lx.data_release()`（Nessie main 此刻的 commit），
索引那边取批次记录里钉的那个值。两者不等 → 拒绝。

### 没有评测证据就拒绝生成 —— 而这条现在就在生效

计划 B15 的验收写的是「缺评测证据时 manifest 拒绝生成」。

这个项目当下**没有标注评测集**（见上一节的 5pt 说明）。于是这条规矩从纸面
变成了一个正在生效的约束：`verify/m18` 的第②组断言「不给 eval_report_id 时拒绝」，
而它现在**一直会绿，因为本来就发不出去新版本**。

这是刻意的。一个「能发但没证据」的通道，迟早会被用来发没证据的东西。

拒绝的理由分十种（`no_eval_evidence` / `eval_report_failed` / `eval_report_empty` /
`data_index_mismatch` / …），因为它们对应十种不同的处置动作。
混成一句「校验失败」等于把排查工作推给下一个人。

其中 `eval_report_empty`（`golden_set_size=0` 但 `passed=true`）专门拦最常见的形式主义：
建一条记录、指标写 0、passed 写 true。

### 红线进 manifest，不留给「以后再说」

计划原表有 `stages` 列（灰度阶段），落地成 `redlines`。

理由是：`stages` 描述「怎么放量」，而**「什么情况下自动回滚」必须在发布的同一刻写死**。
分开写的话，红线会变成出事之后再讨论的东西 —— 而事后定阈值的组织，
最后都会定成「再观察观察」。

`check_redlines()` 要求阈值是**正数**：`error_rate: 0` 是看起来严格、实际永远不触发的值，
这类「安全但无效」的红线比没定义更糟，它让人以为有保护。

### 指针不缓存，且 DoD 要能证明它没缓存

计划写的是「服务每请求读一次，不缓存死」。实现成「启动时读一次放全局变量」的话，
它**看起来**也成立：回滚脚本跑完、指针确实改了、然后重启服务，一切正常。
直到某天有人回滚完忘了重启。

所以 `current_pointer()` 每次现查，并且在 `m18` 里加了一条：
改指针前后**两次响应必须不同**。

判据值得单独记：如果只断言「改完之后看到的是新版本」，那在「启动时读一次」的实现下
它也会绿（进程没重启，全局变量也没变）。**「变了」才是证据，「是新值」不是。**

### 取证

`verify/m18_release_control.py` **29 项**全绿，其中大部分在验**拒绝**：

| 输入 | 期望 |
|---|---|
| 不给评测证据 | `no_eval_evidence` |
| 空报告（size=0, passed=true） | `eval_report_empty` |
| 评了没过（passed=false） | `eval_report_failed` |
| 红线缺项 / 阈值为 0 | `redlines_incomplete` / `redlines_invalid` |
| 索引钉的数据版本 ≠ 当前数据 | `data_index_mismatch` |
| 切到不存在的 manifest | `release_not_found` |
| —— 反事实：对准真实 ready 批次 | 通过 |

最后那条反事实很关键：没有它，「拒绝」就可能是「这个函数对任何输入都拒」。

---


## 索引可重建：清空重灌之后还认得出来吗

前面所有关于索引的证据（批次号、配对、换模型、融合）都建立在一个前提上：
**索引是可再生的从属物**。这个前提如果为假，上面每一条都会在某一刻变成空话 ——
因为「回滚到上一个批次」这件事，其实回滚不了。

`m17` 把它验成真的：真的 `TRUNCATE` 三张表（**全部批次**，不只是当前 ready 那批），
真的从 silver 重灌，然后逐条比对 —— **最后把清空前的三张表原样放回**
（`serve/index_keep.py`）。放回不是「补一个差不多的」：它要求收尾后的可回目标数
和清空前**相等**，退路一条都不能少（坑 83）。

### 最有价值的一条在清空之后、重灌之前

```sql
TRUNCATE idx.chunk_lexical, idx.chunk_embedding, idx.index_release;
```

然后立刻检索。**必须查不到任何东西。**

如果这时还能搜到内容，说明索引数据存在于第二处 —— 有人绕过 `build()` 往 `idx` 里塞过行，
或者服务在别处缓存了结果。而这才是最致命的架构泄漏：
它不会报错，不会降级，只在「重建索引」这种罕见操作时暴露一次。

平时的检查永远发现不了它，因为平时索引里什么都有。

### 重灌之后的四条比对

| 比什么 | 期望 | 红了说明 |
|---|---|---|
| 批次号 | 完全相同 | 标识里混进了时间戳 / uuid / 外部状态 |
| 检索结果（5 条查询） | 逐条同序 | 索引内容不可复现 |
| 融合分数 | 1e-9 内相同 | 数值链路有不确定性 |
| 向量（抽样 3 条） | 逐字节相同 | 编码过程不确定 —— 换机器/换进程就不一样 |

计划的判断是「B14 不过，说明架构漏了，不是脚本写得不好」，并给了三种成因：
① 有 embedding 直接写进 PG、没进 silver；② 有人手工改过 `idx.*`；③ 重灌时用了不同的 embedder 版本。
三种都是架构泄漏，必须当场清掉 —— 带着它进 P3，「回滚」其实回滚不了。

### 一个约定：可重建 ≠ 可回溯

快照里统计行数时，我最初比的是**全表**行数，于是「清空前 4452 → 重灌后 216」直接红。
但索引本身完全正确 —— 批次号一致、检索逐条同序、向量逐字节相同。

全表里含着 17 个 `superseded` 批次，它们清空后必然消失。拿全表比，等于要求
「重建出来的索引把历史批次也一起复原」。那不是可重建，是可回溯：

- **可重建** = 同样的数据产出同样的索引（索引的职责）；
- **可回溯** = 同样的数据产出同样的历史（`release_manifest` 的职责，P2 的 B15）。

把后者当前者验，结果要么是断言永远红，要么是有人为了让它在「索引」之外再造一份历史。

顺带拿到一个数字：当前批次 216 行，全表 4452 行 —— **历史批次占了 95%**。
「批次会累积」那条待办不是理论担忧。

---


## 混合检索：两路排序怎么合成一个

词法索引和向量索引各自能查之后，问题变成「两个排序怎么合成一个」。
这一节记的是那五个决定，以及一条**没能验证**的验收。

### 不用分数加权，用排名

词法的分数是 `LIKE` 的命中档位（0/1/2/3），向量的分数是余弦（-1~1）。
加权求和要先回答「1 个命中档位等于多少余弦」，而这个换算关系不存在 ——
它们不是同一个单位。任何加权系数都是拍的，换一份语料就得重拍，重拍之后没有评测集
还判断不出好坏。

RRF 只看排名：`score(d) = Σ 1/(k + rank_i(d))`，k=60。
第 1 名 1/61、第 50 名 1/110，相差不到 2 倍 —— 所以「两路都在中游」会赢过
「只有一路排第一」。这正是想要的判断：两路独立地认为它相关，比一路极度确信更可信。

它顺带解决了计划那句「分数不混用」—— 在结构上不可能混用，因为压根不读分数。

### 向量路没有「没有」这个答案

这是这一节最值钱的一条，也是计划里没写的。

词法查不到就返回空列表。向量查询**永远返回 k 条** —— 即使最相似的那条和问句毫无关系，
它也会带着 0.00 的分数被返回。这不是 bug，是 ANN 的本质：它的工作是
「在你给的东西里找最近的」，不是「判断有没有」。

后果如果不管：问一个语料里根本不存在的概念，向量路给出 50 条 0.0x 分的噪声，
RRF 照样给它们排名分（第 1 名照样拿 1/61），这些噪声会挤掉词法路真正命中的结果。
于是「融合」的实际行为是**把一路的垃圾灌进另一路的干净结果里**。

所以每路进融合前要过一道门槛。这道门在 `fusion.py` 而不是 `vector_index.py`：
检索层给排序，融合层做取舍，服务层说结果。放在检索层还会顺带污染 `/rag/search` ——
它承诺返回**候选**，滤掉低分候选会让「这里有相关内容，只是相关度不高」这个信息消失。

### 门槛 0.20 是量出来的，而且我一开始量错了

最初写 0.10，理由是「无关的候选在 0.00 附近」。**那个判断是错的。**

实测（batch `irx_594b77`，mock-hash-v1，194 块）：

| 类别 | top1 分数 |
|---|---|
| 语料里不存在的查询 | 0.0000 / 0.0654 / 0.0727 / 0.0754 / 0.1111 / 0.1209 / 0.1326 |
| 真实命中的查询 | 0.3078 / 0.3333 / 0.4245 / 0.5000 |

噪声能到 **0.1326**（`zzzz9` 对 `seed chain2 #09`）—— 短查询串的字符 n-gram 很少，
撞上短文档不难。0.10 会让这类噪声整批越过门槛，表现是
「问一个语料里根本没有的东西，系统却答得头头是道」。

两类之间有一道 0.13 ~ 0.31 的空隙，0.20 落在中间。
`verify/m16` 第⑧组每次重跑这个测量并断言门槛落在空隙里 ——
换句话说，**换了编码器却忘了重量门槛，那一组会红**。

门槛偏低而不是偏高的理由：漏召回比噪声更难发现。噪声会在 top-1 上暴露
（人一眼能看出不对），漏召回不会 —— 它表现为「这个问题查不到」，而人只会去补文档。

### 排名用过滤前的位置，不用过滤后重新编号

假设向量路前 10 名全是噪声（低于门槛），第 11 名勉强过线。

重新编号的话它成了「第 1 名」，拿 1/61 的高分；保留原始位置它拿 1/111。
选后者 —— 它之所以排第 11，恰恰是因为那一路对前 10 个更有信心，
把前面的删掉再让它当第一名，等于**用一次过滤把一次勉强的匹配升格成一次确信的匹配**。

### 5pt 那条没验，原因在语料

计划 B12 的验收是 `hybrid ≥ vector + 5pt`。**没有验，如实写在这里。**

两个前提都不具备：

1. **没有标注评测集。** 语料是合成的（「亚太资料库第 N 号文档」+ 历次 DoD 造的探针，
   m16 会打印实际占比）。没有「问题 → 该命中哪一块」的标注，「命中」这个字无从判定。
2. **编码器是字面相似的 mock。** 它和词法路的信息高度重叠，融合的增益被**结构性**压低 ——
   两路的错误不是互补的，是同一个来源。

所以 `m16` 断言的是融合的**结构性质**：不凭空造 / 不重复 / 两路都中的排前面 /
噪声被门挡住 / 顺序无关（换 keys 顺序结果一样）/ 单路退化（只喂一路时不改变它的判断）。
这些不依赖语料规模，也不会因为换了真模型而失效。

要补上 5pt，前置是两件事：**① 造一批真实文档进链路；② 标注一份评测集。**
在它们完成之前，任何「融合提升了 X%」的数字都不该写进报告。

### 取证

`verify/m16_hybrid_rrf.py` **25 项**全绿，其中最有价值的是第④组的四个数字连在一起：

| 查询 | 词法 | 向量 | 融合（门槛开） | 融合（门槛关） |
|---|---|---|---|---|
| 语料里不存在的概念 | 0 条 | 5 条（最高 0.08） | **0 条** | 10 条 |

四个数字一起，才说明「0 条」是门挡的，不是碰巧为空。

---


## 评测 runner：没标分的题不算分

上面那节结尾说「要补 5pt 前置是标注一份评测集」。这一节做的是**在那份标注到来之前就能做完的部分**：
判分机制。语料和标注可以慢慢补，机制现在就该是对的 —— 因为它是后面所有数字的尺子，
尺子错了，量出来的东西越好越可疑。

`serve/evaluate.py`，一条命令跑完 API：

```
make eval CMP=1        # 三路各跑一遍，打印对比表
```

### 三种结局，各走各的账

```
hit          命中了期望锚点        → 进 top-k 命中率的分母与分子
miss         没命中                → 进分母，不进分子
unlabeled    没标 evidence_ids     → **不进任何分母**，单独计数并打印
```

第三条是这一节最要紧的一条。金标集是一份**要人对着原文标**的数据（计划原话：
「60 条认真标是 6–8 小时」），所以它一定会长期处在「标了一半」的状态。

这时候如果把「没标锚点」当成「没命中」算进分母，指标会随「今天标了几条」上下漂：
标得越少、命中率越**高**（分母小且都是好标的题），而那个数字看起来完全正常，
没人会怀疑它。所以 `unlabeled` 必须是单独一列，而且必须显眼 ——
它涨上去意味着「这份报告能说明的东西变少了」，**而指标本身不会告诉你这件事**。

现在的实际状态是 `4/6 未标注`，所以三个指标里只有一个算得出来：

| 指标 | 值 | 为什么 |
|---|---|---|
| `top_k_hit_rate` | `null` | 4 条有答案的题**一条都没填锚点**，分母是 0 |
| `citation_accuracy` | `null` | 同上（它只在命中的条目上算） |
| `refusal_accuracy` | `1.0` | 2 条无答案题，分母是 2 |

`null` 不是 `0`。`0` 会被读成「一条都没命中」，而真相是「还没判分」——
这两个字之差，就是「报告能骗人」和「报告不能骗人」的差别。
`m19` 专门有一条断言钉这件事。

### 无答案类不足 10% 直接拒收

计划 C3 的硬要求，理由写得很好：「不足就永远测不出拒答能力，而那正是 RAG 最该被验证的能力」。
这条规矩针对的是一个很自然的倾向：**人喜欢标有答案的题，因为好标。**
于是金标集慢慢变成一个「什么都能答对」的集合，拒答能力从来没被测过 ——
而它在真实使用里恰恰最要紧：用户问一个库里没有的东西，系统一本正经地编，
比它说「没找到」糟糕得多。

`load()` 里是硬拒收（`DatasetRejected`），不是警告。和 `ManifestRefused` 一样，
**这是正常的返回值，不是异常情况**。

### 落库时只数已标注的

`publish()` 写进 `ops.eval_report` 的 `golden_set_size` 取的是**已标注条数**，不是总条数 ——
因为 `release.check_eval_evidence()` 用它判断「这份报告有没有真评过东西」。
把未标注的也算进去，等于用一堆没判分的题证明「我评过了」。

这里有个口径细节值得写下来：`no_answer` 类**天生算「已标注」**，
它不需要 `evidence_ids`（它期望的就是没有结果），按 refusal 判。
所以 6 条样本里有 2 条是「已标注」的，但那 2 条是按拒答判、不是按锚点判。
`m19` 因此把数字拆开打印：`= 无答案类 2 + 填了锚点 0`，
否则「已标注 2/6」会被读成「有人标了两条」。**同一个词在两种口径下都成立时，
必须把它拆到没有歧义为止。**

### 实测：三路的拒答能力差得很远

```
模式           top-k 命中       引用正确       拒答准确  未标注
lexical             —          —       100%  4/6
vector              —          —         0%  4/6
hybrid              —          —       100%  4/6
```

这一组数字是「混合检索」那节的门槛的**第二个证据**，而且是从另一个角度来的：
词法查不到就返回空列表，所以它会拒答；向量路永远返回 k 条，
所以它对两个库里根本不存在的概念**都编了答案**（拒答 0%）；融合把 vector 的噪声挡在门外，
拒答回到 100%。

`m19` 的第⑥组把这条固化成断言：
「向量单路的拒答准确率明显低于融合」+「融合的拒答准确率不低于词法」。
第二条断言的意义是：**门槛没有把词法本来有的拒绝能力弄丢。**

### 还差什么

六指标里三个填得出来，三个留空：`p95_latency_ms` / `cost_per_1k_queries` / `coverage_rate`。
留空的理由分别是「等真实模型」「等真实模型」「等真实语料」——
**留空比编一个数好**，一个恒为 0 的延迟指标会让人以为「很快」。

真正的前置还是那两个，和上一节说的同一件事：真实文档 + 标注。
在它们完成之前，`make release` 会一直拒（理由 `no_eval_evidence`），
而这是设计，不是故障。

---


## 标注：工具能帮到哪一步就停在哪一步

评测集有 4/6 条没标锚点，而它挡着的东西很多：`top_k_hit_rate` 是 `null`、
回归门返回 3、`make release` 拒发、B13 的 rerank 对比和 B16 的 top5 ≥90% 都跑不了。
所以「有没有工具能让标注快一点」是值得花时间的。

但有一条线不能越：**工具不产出标注。** 锚点必须是「人看过原文之后认定的答案位置」，
不是「检索碰巧返回了什么」。用检索结果去标注「检索应该返回什么」，
等于让被考的人自己出题 —— 它会稳定地考满分，而那个满分说明不了任何事。
这条边界写在 `data-model/evals/README.md` 里，也是 `serve/labelkit.py` 顶部第一段。

它接手的是三件**纯机械、出错又不报错**的事：

| 命令 | 它接手的活 | 不做会怎样 |
|---|---|---|
| `make label` | 把候选锚点摆出来（含正文预览、分数、哪几路命中） | 对着 Trino 手抄 16 位 hex，抄错一位就永远 miss |
| `make label-pick` | 写回 YAML，同文副本自动整组 | 漏填副本 → 假 miss → 去优化没问题的检索 |
| `make label-check` | 体检：锚点在不在当前批次、副本填全没、语料有没有重复 | 标完没人复核，错的标注比没标注更坏（它进了分母） |

### 为什么 `fill` 是文本手术而不是 `yaml.safe_dump`

`golden_v1.yaml` 里最贵的部分不是 case，是注释：为什么这条留着、为什么无答案类必须有、
为什么 E10420 是刻意的干扰项。`yaml.safe_dump` 会把它们连同空行一起抹平 ——
文件还能读，但那份「为什么」没了，而它正是下次改这份文件的人最需要的东西。

所以 `fill` 定位到那条 case 的 `evidence_ids:` 行做**行内替换**，其余字节不动。
`m23` 的判据是「全文只改了一行」：行数不变、注释还在、别的 case 一个字节没变。
这比「写完之后 `yaml.safe_load` 还能读」严格得多 —— 后者对着一份被抹平的文件也会绿。

### 实测出来的坏消息：语料里同一段正文有 21 份

`make label-check` 现在会打这一行：

```
语料最大同文副本：22 份（1 是健康值）
```

判分是 `set(top_ids) & set(evidence_ids)`（**交集**），所以只填一个副本时，
检索返回另一个副本就判 `miss` —— 命中率虚低，人跑去优化检索，而检索根本没毛病。
于是「同文副本必须全填」成了硬规则，`label-pick` 默认整组写进去。

问题是**这一组有多大，取决于 `make verify` 跑过几次**：`m2` 每轮都往
`s3://contexta-landing/_verify/<时间戳>/` 造一批探针文档，它们走正常链路进了
raw → bronze → silver → 索引，然后**从不回收**。跑 21 次全量回归之后，
每句探针文案就有 21 个副本、21 个 asset。

后果不是「标注麻烦一点」，是**标注的目标在动**：今天填 21 个 id，明天 verify 一次变 22 个，
`label-check` 立刻报 `partial_copy`。这不是标注工具能修的，它得从语料侧解决（见待办 29）。

---

## 语料体检与退役：**索引里到底有什么**

`make corpus-check` 只回答三个数：

```
语料体检  2026-12-08 14:41
服务视图  irx_51c44eaed42b09ee（349 块）

  源                   块数      占比
  seed_s3_apac       307    88%
  seed_s3_emea        42    12%

全量语料  781 块（银层，含已退役）
差额      432 块 ＝ serving 闸挡掉 432 ＋ 退役闸挡掉 0
退役清单  119 条：有效 0 ｜ 空转 119（资产属于 serving:false 的源，serving 闸已整源挡住）
同文副本  最多 2 份（1 是健康值；这就是标一条要填几个锚点）
```

**这份输出是快照，不是结论**：`seed_verify` 已经**整源不在服务视图里**了
（`serving: false`，待办 30 的硬过滤），所以它连一行都不占。差额那一行是 2026-12-08
才拆开的 —— 在那之前它是「退役 54 个资产，少收 188 块」，把 serving 的功劳记给了退役，
见坑 90。看数要跑命令，不要看文档。

为什么是这三个数，而不是「语料有 N 块」：

- **按源拆** —— 总块数只会变大，而「变大」在报告里不像错误，只像「语料在长」。
  它是唯一能让人看见「索引里有一半是测试数据」的口径，而这件事**曾经也看不见**。
- **同文副本** —— 判分是 `set(top_ids) & set(evidence_ids)` 交集，所以副本数就是
  「标一条 case 要填几个锚点」。这个数是标注成本的直接乘数，不是统计趣闻。
- **退役挡掉多少** —— 服务视图和银层的差。差得多说明退役清单在替「清理测试数据」
  干活，那是它在超范围使用，该有人看一眼。

### 退役不是删除，是让它退出服务视图

`make retire` 生成建议（只扫 `serving: false` 的源），`make retire-undo ASSET=…` 撤销。
退役的资产在 raw / silver **一行不动** —— 只从索引里消失。

为什么不直接删：raw 是只追加的审计层，「当时到底接进来了什么」是它唯一的职责。
测试留下的东西也是账。删掉它等于在出事那天发现「记录刚好缺了出事那一刻」。

为什么不「整个测试源都不进索引」：试过，不行。DoD 里有几处断言测的正是
「新造的文档能不能被检索到」（m13 ⑦ 造 lexprobe 验召回、m14 用它的 E-1042、
m16 用「重启网关」）。切掉整个源，这三处一起红 —— 而它们红得有道理：
那条链路就是生产路径，探针只是它的输入。所以退役精确到 **asset**：
留最新一份，退掉旧的副本。

### 两种「干净」，两个不同的问题

`retire` 有两条路径，它们治的不是同一件事：

| 路径 | 问的问题 | 治的 | 现在的状态 |
|---|---|---|---|
| `make retire`（suggest） | 这句话**重复**了吗 | 同文副本 → 标注成本 | 22 → 2，有效 |
| `make retire-gc` | 这条记录**还挡得住什么**吗 | 空转记录 → 账本诚实 | 119 → 0 |
| `make prune-verify` | 这批探针**还有人用**吗 | 曾经治总量膨胀 | **已退出回归**，见坑 90 |

第二条（prune）是 2026-12-07 补上去的：`m2` 每轮造 3 份**内容各不相同**的文档，
它们不是副本，suggest 一个都抓不到 —— 副本问题解决了，占比还是从 7% 一路涨到 22%。
批次目录（`_verify/<时间戳>/`）是天然的过期单位，只留最新 3 批。

**但它治的「服务视图被稀释」在 2026-12-07 晚些时候就不存在了**：`serving` 硬过滤
（待办 30）把探针源**整源**挡在索引外，占比从 22% 直接归零。而 prune 的作用域
（`registry.test_sources()`）正是这批源 —— 于是它写的每一条退役记录都不再挡住任何块，
却每轮回归还在写。2026-12-08 量到 119 条、**有效 0 条**（坑 90）。

所以 `make verify` 开头现在跑的是 `refresh-index`（只重建索引），
`prune-verify` 保留成手动入口。**判断依据不是「它曾经有用」，是「关掉它结果会变吗」** ——
不会变，那它留在自动流程里就只是在制造看起来像工作的数字。

### 这里刻意不做的事

**不自动退役真语料里的重复。** `suggest()` 的作用域是 `serving: false` 的源，
不是「所有源」。一个自动脚本碰真数据的那一天，就是「检索结果里少了一份文档
而没人知道为什么」的那一天 —— 而那种缺失不会报错，只会让答案少一个来源。

`serving` 这个字段就是这条边界的载体。它必填、无缺省：给默认值等于替人做决定，
而两种默认都会出事（默认 true → 测试源漏进生产；默认 false → 新接的真源静默不被检索）。

---

## 请求台账：昨天那个答错的请求

评测回答「这一版好不好」，台账回答「昨天那一次为什么不好」。
两者都需要，但只有后者能在用户说「你们的答案不对」时派上用场。

之前服务的全部痕迹是 stdout 里一行 JSON。它够用来 `tail -f`，不够用来回答三个问题：

1. **P95 / 成本 / 覆盖率算不出来** —— 它们的形状是聚合（按批次、按天、按来源分组），
   而 `grep` 不是聚合工具；
2. **差评无处可落** —— 用户说「这条不对」，能留下的只有一张截图；
3. **答错了没法复现** —— 日志里有问句，没有当次检索到的那些块。

第 3 条是这一层存在的真正理由。

### 快照：六个键，不含正文

`ops.chat_log.retrieval` 是一列 jsonb：

```json
{"top_k": 5, "mode": "hybrid", "strategy": "hybrid:ident",
 "hits": [{"chunk_id": "chk_1A82…", "anchor_id": "anc_…", "chunk_no": 0,
           "score": 2, "rrf_score": 0.0323, "sources": ["lexical"]}]}
```

不存 `text` 的理由是量级不同：正文一条几百字，存下来台账的大小就由**语料**决定，
而它该由**请求数**决定。要正文时用 `chunk_id` 回索引表查 —— 查不到本身就是信息
（「这块被重建掉了」）。

`top_k` / `mode` 塞进 jsonb 而不再开列：它们的构成以后还会变（接了 rerank 要加门槛值、候选数），
jsonb 加一个键不用迁移。这和 0010 里「components 用 jsonb」是同一个判断。

这条快照在 `answer()` 里**一拿到 hits 就拍**，不是等最后 —— 因为拒答那三条分支也要有快照，
而「这个问句当时一条都没召回」正是最该被复现的一类。只在成功路径上拍，它是唯一拍不到的。

### 回放不是「再答一遍」

`make replay TID=xxx` 只跑到 `retrieve()`，把 `chunk_id` 序列与原快照逐条比。

重答一遍看着更「完整」，但答案里混着生成层的噪声 —— 这次模型说的话和上次不一样，
于是分不清是检索变了还是模型变了。只跑检索，变量就减到一个：索引。

| verdict | 含义 | 该谁看 |
|---|---|---|
| `identical` | 同批次、同顺序 | 检索没问题，去查生成层或数据本身 |
| `diff_order_same_release` | 同批次、顺序变了 | 确定性被破坏了（m17 钉死过这条不该发生） |
| `diff_release` | 批次换了 | 先问「谁重建的、为什么」 |
| `both_empty` | 当时没召回、现在也没 | 语料里可能真没有 —— 这是**数据**的待办 |

`limit` 用快照里存的 `top_k`，不是现在的默认值：否则「现在多召回 2 条」会被截断掩盖掉，
而那正是要看的差异之一。

### 一条会失败的反作用力

回放的验收如果只是「跑一次、看到 identical」，那么一个永远返回 `identical` 的实现也会全绿 ——
而那种实现等于没有回放。所以 `m20` 里有一条：

```sql
UPDATE ops.chat_log
   SET retrieval = jsonb_set(retrieval, '{hits,0,chunk_id}', '"chk_DEADBEEFDEADBEEF"')
 WHERE trace_id = ...
```

把快照改坏一个 id，回放**必须**报出 `missing_now` 与 `new_now`。这不是为了测 SQL，
是为了证明它真的在比。和 C11 那条「把 top_k 从 5 调到 3，门禁必须 fail」是同一条原则：
**能证明系统会拦住什么，比能证明系统能跑值钱十倍。**

### 三件小事，都是口径问题

**① `origin` 必填且没有默认值。** 评测跑 60 条、DoD 跑 20 条、线上跑 200 条，全在一张表里。
混着算 P95 得到的是三者的加权平均 —— 它既不是线上的延迟，也不是评测的延迟。
给个默认值 `'api'` 会让「忘了传」静默变成「算进线上指标」，而那是最坏的默认。

**② 好评不进待办。** `/feedback` 只处理差评。待办的语义是「有人要动手」，
一条好评要谁动手？没有人。把它也写进去，待办列表里就混进一堆不需要动作的行，
而人看列表的习惯是「扫一眼、发现都是噪音、以后不看了」—— 那比没有待办表更坏。

**③ 算不出来的指标给 `null`，不给 0。** 成本的分母是请求数、分子是 token × 单价，
而单价现在没有（mock 不调远端）。所以输出 `priced: false` + `null`。
编一个 0 的后果是「本次评测花了 0 元」，而它看起来完全正常。

### 现在 `origin=api` 是 0 行，而这 0 比之前的 33 更可信

上一版这里写的是「n=1，就是 DoD 自己发的那一次」。后来去查了一眼，实际是 **33 行** ——
因为 DoD 走的是**真的 HTTP 接口**（`m14` 起真进程，`m20` / `m22` 用 TestClient），
它们产生的记录和线上流量**长得一模一样**，而 `_record()` 当初把 `origin` 写死成了 `'api'`。

这一条的坏处不在于数字错了，在于它**看起来完全正常**：`/ops/summary` 会给出一个
漂亮的 P95、一个覆盖率、一个成本，全都来自测试流量。没人会怀疑一个正在变好的数字。

修法分两半，缺一不可：

- **写入侧**：`CONTEXTA_RECORD_ORIGIN` 环境变量决定 origin（默认 `api`，DoD 脚本在
  import 之前设成 `verify`）。**每次记账现读**，不做模块级常量 —— 模块级常量会在
  import 那一刻定住，之后再设就静默不生效。
  用环境变量而不是请求头：请求头是客户端能伪造的，而这一列要回答的是「这条记录是真是假」。
- **清理侧**：`bc.purge(origin)`，**硬拒 `api`**。一个能删线上台账的按钮迟早会被按下去，
  而按下去那一刻没人在意 —— 因为它看起来只是「清理」。

清理放在 `make verify` 的**最前面**（`purge-verify`），不是最后：
跑挂了那一次的记录要留着给人看，下一次开工前才清掉。

所以现在 `origin=api` 是 0 行。这不是 bug，是**这个项目还没有用户**；而且
0 是此刻唯一诚实的数 —— 之前那个 33 是测试流量伪装的，比 0 更糟。

台账的价值要等有流量之后才兑现，而它可以提前建好的理由只有一条：
**它必须在出问题之前就在记** —— 出事之后再补的台账，恰恰缺了出事那一刻的记录，
而那是唯一想看的那条。

所以这一层和前面几层有个不同：B14/B15 的 DoD 是「清空重灌之后还一致」（验机制），
这里是「昨天那条请求今天还查得到」（验时间）。**时间这一维只能靠等。**

---


## 回归门：`make gate` 的退出码是 0 / 1 / **3**

上一节建好了台账，这一节拿它当尺子量「这一版有没有变差」。

计划 C11 的验收只有一句，但它点到了要害：

> `python -m verify.m4_eval_gate_sensitivity` → 把 top_k 从 5 调到 3，门禁**必须 fail**

要证明的不是「门禁能跑」，是「门禁能拦住」。一个永远 pass 的门禁比没有门禁更糟 ——
它提供「有保护」的错觉，而这种错觉最难撤销（「它一直绿，调宽一点吧」）。

### 三种结局，第三种最容易被写成 pass

```
pass                    跌在允许范围内，或者压根没跌
fail                    某条指标跌超阈值，或跌破下限
insufficient_evidence   **没法比** —— 基线那条指标是 null，或者根本没有基线
```

把第三种写成 pass 的后果不是当下的错，是**长期**的错：
基线一直是 null（比如一直没标注集），门禁天天绿，半年后所有人都认为
「我们的回归门一直在保护我们」，而它一次都没比较过。

写成 fail 也不对：第一次跑评测当然没有基线，判失败会让第一次跑的人
第一件事就是去改门禁。

所以它必须是**能被读到的第三种状态**，而且退出码要分开：

| 退出码 | 含义 | 该做什么 |
|---|---|---|
| 0 | 过 | 什么都没发生 |
| 1 | 没过 | 去看哪条跌了，**改系统** |
| 2 | 配置坏了 | **改配置** —— 和 1 分开，否则值班的人会去翻系统代码 |
| 3 | 没法比 | 去看为什么没基线 / 为什么指标是 null |

### 核心指标不可比 → 不能给 pass

这一条是做的时候才想明白的。真实情况是这样的：

```
top_k_hit_rate        null      （4/6 未标注，分母是 0）
citation_accuracy     null      （同上）
refusal_accuracy      1.0 ↔ 1.0 （2 条无答案题，确实比过，没跌）
```

只看第三行，结论是 `pass`。而这个 pass 说的是「拒答能力没退化」——
它**一个字都没说检索质量**。让人看见一行绿是很危险的，因为大多数人只看颜色，不看列名。

所以有一条硬规则：

```python
REQUIRED_FOR_VERDICT = ("top_k_hit_rate",)
```

核心指标两边至少一边是 null → 整份结论降级成 `insufficient_evidence`
（哪怕别的指标真比过且没跌）。判据是「这个指标缺了，结论还成立吗」——
`top_k_hit_rate` 缺了，结论不成立。

这条落地之后，**现在 `make gate` 返回 3**，不是 0 也不是 1。这是实话，不是故障。

### 两个阈值，缺一个就漏一类退化

```yaml
top_k_hit_rate:
  max_drop: 0.05    # 允许比基线跌 5 个百分点 —— 防「跳水」
  min_value: 0.70   # 无论如何不低于 70%      —— 防「阴跌」
```

只留 `max_drop` 的后果：连续小幅下滑时门禁天天绿 —— 而那是现实里最常见的退化方式，
没有哪一天特别糟，只是每天差一点，三个月后从 95% 到 70%。

只留 `min_value` 的后果：从 99% 掉到 91%（下限 90%）全绿，而那是一次真实的倒退。

配置放在 `data-model/evals/gate.yaml`，和金标集同仓 —— 它们是同一件事的两半：
一把尺子、一套容差。「我把题改简单了」和「我把及格线调低了」在效果上是一样的，
分开两个仓就看不出。

### 敏感性是这么验的

`m21` 里有一组纯构造的用例，不需要语料也不需要跑评测（门禁的输入只有 metrics）：

| 场景 | 期望 |
|---|---|
| 掉 10pt（允许 5） | fail，且 failures 里点明「跌 10.0%」 |
| 只掉 4pt 但低于下限 | fail，且理由说的是**下限**不是跌幅 |
| 全部持平或上升 | pass（防止门禁变成「永远 fail」） |
| 同一份数据，阈值 0.01 → fail / 0.20 → pass | **结论翻转** |

最后那条是关键：不验它的话，一个把阈值写死在代码里的实现也会全绿。

另外还有一条反作用力，和上一节同源：`compare()` 是**纯函数**，
`baseline()` 排除自己 —— 拿自己做基线永远是 pass，那种门禁在断掉的那天也不会发出任何声音
（同坑 56「两边是同一个变量」）。

---


## 埋点：一次请求的三段各有名字

台账记录的是**结果**（问句、答案、引用数、总耗时）。它能回答「这一次为什么慢」，
但回答不了「慢在哪一段」—— 一次 `answer` 里检索、校验、生成三段串行，
台账只看见总和。

这不是「日志不够详细」，是结构问题。总耗时里 1300ms 和 900ms 是同一件事（都很慢），
分段里是两件事：

```
检索 20ms + 生成 1280ms   → 去看 provider
检索 880ms + 生成 20ms    → 去看索引
```

处置完全不同，而它们在一行日志里长得一模一样。

### 形状

```
http.request                  ← 入口，middleware 开
└── rag.answer                ← 业务根，挂在业务函数上（CLI / 评测也走这里）
    ├── retrieve              ← 两路检索 + 融合
    ├── validate              ← 引用校验（Trino 查锚点）
    └── generate              ← provider
```

**三条路径长出三种形状，形状本身就是证据：**

| 路径 | span | 说明 |
|---|---|---|
| 正常 | 四段齐 | — |
| 拒答（没命中） | `retrieve` + `rag.answer` | **没有 `generate`** —— 结构上证明「没证据不调模型」 |
| 降级（provider 挂） | 四段齐，`generate` 带 `llm.degraded=true` | status 是 UNSET，**不是 ERROR** |

最后那条是个判断：**降级不是错误**。它是这套系统设计好的第二条路（证据在、把原文摆出来）。
标成 ERROR 的后果是告警天天响，然后没人看告警。真故障（校验做不了）才标 ERROR，
`m22` 里有一条对照用例专门证明这两件事是分开的。

### 业务 trace_id 和 OTel trace_id 并存

OTel 的 trace_id 是 32 位 hex（`4bf92f3577b34da6a3ce929d0e0e4736`）。
本项目的业务 `trace_id` 从 P1 起是 **16 位**（`4bf92f3577b34da`）。

看起来该统一成 32 位，但没有——消费者的不同是硬的：

- 16 位是**给人**的：一行一条、`grep` 好打、电话里念得出来、写进记录不烦。
  32 位 hex 在口头沟通里基本不可用（念到第 12 位对方就丢了）。
- 32 位是**给系统**的：跨服务关联、采样、后端索引。

所以业务 id 作为 span 属性 `contexta.trace_id` 挂在**每一个** span 上，OTel 自己的 id 同时存在。

第一版只挂在根 span 上，症状是子 span 上 `attr_tid=None` —— 而父子关系完全正确。
导到后端之后按这个键检索只能查到一条，而这一层的全部意义就是「三段各自多久」，
**那三段必须自己带着这个键**。

### 一个顺序问题：id 要在入口生成

同一个坑的另一面：第一版让 `rag.answer` 自己生成 trace_id，于是 `http.request`
那个 span 上没有它 —— 因为 span 在业务 id 产生之前就开着了。

症状是：按 trace_id 去查，查得到三段业务 span，**查不到那次请求的入口**，
而排障第一个要看的恰恰是入口。

改成在 middleware 里生成、放进 `request.state` 往下传。`X-Request-Id` 头优先
（客户端带了自己的 id 就尊重它，这样「用户报的 trace_id」和日志对得上）。

### 观测不能成为单点故障

`span()` 在 SDK 缺失、provider 没配、导出器抛异常时**必须退化成 no-op**。
埋点代码跑在每一次请求的热路径上，它抛出的任何异常都会变成 5xx ——
一条答不出问题的服务，比一条没有埋点的服务坏得多。

退化路径还有一条容易被忽略的要求：**业务 trace_id 仍然要能往下传**。
不然没有 SDK 的环境里，深层调用的日志就对不上号了。`m22` 第⑦组专门验这条。

### span 去哪了：默认丢弃，设一个变量就落地

之前这里是「span 一律被丢弃」。现在多了一条路，但**默认仍然是丢弃**，理由没变：

```bash
CONTEXTA_OTEL_EXPORT=file      # 一行一条 JSONL，写进 CONTEXTA_OTEL_FILE（默认 /tmp/contexta_spans.jsonl）
CONTEXTA_OTEL_EXPORT=console   # 打到 stderr，适合肉眼盯一次请求
CONTEXTA_OTEL_EXPORT=otlp      # 发到 CONTEXTA_OTEL_ENDPOINT（默认 127.0.0.1:4318），要另装 exporter 包
```

不设变量的默认行为和以前一样：span 生成、父子关系对、然后随进程消失。

为什么不默认开着：本机没有 collector，开了也只是往一个不存在的端口发，
而那种失败是**静默的** —— 在体感上和「丢弃」没区别，却多了一层「我明明开了埋点」的错觉。
先让 span 落到一个文件里，是被最低成本验过的那一步：那个文件能被 `grep`、能被 DoD 读、
也能事后喂给任何工具。**「落在哪」和「发到哪」是两个决定**，不该捆在一起做。

`file` 这一档不依赖任何新包，所以它进了 `m22` 的第⑨组：干净子进程 + 一对对照
（设了变量文件里至少有 4 行；不设变量文件不生成）。对照那条是必须的 ——
只验前者的话，「文件里有内容」可能只是上一轮的残留。

### `/healthz` 里的 `tracing` 不是一个开关

以前这里写的是 `tracing: on|off`，而 `on` 什么都不回答：装上了但没 exporter 时
span 会被丢弃，**那种状态和「正常埋点」在外部观察上完全一样 —— 都是「看不到 span」**。
所以现在是三种说法：

| 值 | 意思 | 处置 |
|---|---|---|
| `off` | SDK 没装 / provider 没起 | 装依赖，或接受这台机器不埋点 |
| `on:discarded` | 装上了，但没导出器 | 加 `CONTEXTA_OTEL_EXPORT`，否则 span 白生成 |
| `on:file:/tmp/...` | 落在哪个文件 | 直接去看那个文件 |

`m22` 有一条断言把它钉在 `on:discarded` 上（本进程用的是 InMemory 抓 span，
没有 export 变量），这样「把三态改回 `on`」会红。

反过来说，等有 collector 再埋点的代价：那时候要改的是 `retrieve` / `validate` / `generate`
三个函数，而它们各自都有一批 DoD 断言钉着 —— 改它们的成本和风险比现在高一个量级。

---


## 九十个坑（都踩过了，别再踩第二遍）


### 坑 1：`Cannot obtain metadata` —— 真因在 Nessie，不在 Trino

Nessie 0.91.2 之后，Iceberg REST 端点要单独告诉它"表往哪儿写"，否则 `/iceberg/v1/config` 直接 500，
而 Trino 只会重试 30 秒然后给你一句没有任何信息量的 `Cannot obtain metadata`。

```yaml
NESSIE_CATALOG_DEFAULT_WAREHOUSE: warehouse
NESSIE_CATALOG_WAREHOUSES_WAREHOUSE_LOCATION: s3://contexta/warehouse
```

### 坑 2：`Missing access key and secret for STATIC authentication mode`

建表时 Nessie 要给 S3 签名，但 **`access-key` 是嵌套结构（有 `.name` / `.secret` 两格），
不能用 env 直接映射**。写 `..._ACCESS_KEY_NAME=minioadmin` 是无效的，得用 secret 间接引用：

```yaml
NESSIE_CATALOG_SERVICE_S3_DEFAULT_OPTIONS_ACCESS_KEY: urn:nessie-secret:quarkus:ctxs3
CTXS3_NAME: minioadmin
CTXS3_SECRET: minioadmin
```

### 坑 3：`Cannot connect to host minio:9000` —— 服务端改写了你的 endpoint

Nessie 在 `load_table` 响应里下发一份 client config，里面是**容器内网**的 S3 地址
（`http://minio:9000`）。PyIceberg 的合并顺序是 `{**表属性, **服务端 config}`——服务端优先，
所以你在 catalog 属性里写的 `s3.endpoint` 会被**静默覆盖**，宿主机上就解析不到 `minio`。

在 `data-model/lakehouse/catalog.py` 里统一处理：加载后按本进程的网络位置重建 FileIO。
**所有碰 Iceberg 的代码都从那里拿 catalog / table，不要自己 `load_catalog`。**

顺带一条：Iceberg 里 `required` 的列，Arrow 侧必须 `nullable=False`，而 `schema.as_arrow()`
一律生成 nullable。用 `arrow_schema_for()`，别自己拼。

**Spark 也会吃 Nessie 下发的 `s3.endpoint`**：`RESTSessionCatalog.tableFileIO()` 用
`RESTUtil.merge(properties(), config)`，服务端 config 覆盖客户端 Spark 配置。测试栈
MinIO 宿主端口是 9100，若 Nessie 下发 `minio:9000`，宿主 Spark 经 JDK hosts 映射到
127.0.0.1:9000 会连空端口（报 `NoHttpResponseException: The target server failed to respond`）。
所以 compose 里 Nessie 下发 `http://host.docker.internal:${MINIO_PORT:-9000}`，Trino 配
`extra_hosts: host.docker.internal:host-gateway`，宿主 Spark hosts 文件把
`host.docker.internal` 指到 127.0.0.1。双栈（9000 / 9100）同时可用。

### 坑 4：Nessie 的引用 API 有三处反直觉（0.110.1 实测）

写 `lakehouse/refs.py` 时逐条踩过：

| 想干的事 | 正确写法 | 错的写法与症状 |
|---|---|---|
| 建 tag / branch | `POST /api/v1/trees/tree` + 完整 body `{type,name,hash}` | `POST /api/v2/trees` → 400 `createReference.name must not be null` |
| 改 / 删引用 | 必须带 `expectedHash=<当前hash>` | 不带 → 400；`DELETE` 尤其容易漏，会以为删成功了 |
| 查 commit log | `GET /api/v2/trees/{ref}/history` | v1 路径不存在 |

`expectedHash` 不是麻烦，是防并发互相覆盖——两个进程同时回滚，第二个会失败而不是静默盖掉第一个。

还有一条：commit message 固定是 `Update ICEBERG_TABLE raw.doc_asset` 这种格式，
**`snapshot_properties` 不会传进 Nessie 的 commit**。所以别指望从 message 认批次，
按批归因要靠 `run_evidence` 的时间戳对齐。

### 坑 5：Nessie 的 tag 是**真不可变**，而且名字必须自己保证唯一

想让「已存在的 tag 指到新 commit」时会直接吃 400（assign 只对 branch 生效）：

```
PUT /api/v1/trees/tag/<name>?expectedHash=..&hash=..   → 400 Bad Request
```

于是 tag 名必须自己扛起唯一性，两处都踩过：

1. **不能直接用 batch_id**。契约把格式钉死成 `batch_<日期>T<时分>Z`，不含源 ——
   两个源同一分钟接入就会生成同一个 batch_id，tag 直接撞车（实测：verify 的 tag
   拿到了另一个源的 commit，读回来 0 行）。
2. **也不能只加源前缀**。同一个源同一分钟合法地跑两次，第二次落盘的新数据就没地方放 tag。

现在的规则：`<source_id>.<batch_id>.<commit 前 8 位>`，一次落盘一个 tag，永不覆盖。
「回看某一批」的正确姿势是去 `ops.run_evidence.detail ->> 'tag'` 拿名字 —— 名字是**产出的**，不是拼出来的。

### 坑 6：S3 自定义元数据只允许 ASCII

中文标题直接塞 `Metadata` 会被 boto 拒：

```
ParamValidationError: Non ascii characters found in S3 metadata for key "title"
```

这条是 S3 的硬限制（不是 MinIO 的怪癖），只有三条路：百分号编码、放 manifest 文件、
或者从对象键派生。现在选编码，翻译发生在 gate（源侧怎么写 ≠ 契约要什么）。

顺带一条相反的：`Content-Type` 不受此限，但 `fs.pipe(..., metadata=...)` 的小写参数
s3fs 会**静默吞掉**，必须用 `Metadata=` / `ContentType=` 这种大写形式才真正传到 S3。

### 坑 7：duckdb 状态库的文件名不能叫 `sqlmesh.duckdb`（duckdb 时代）

```
_duckdb.BinderException: Binder Error: Ambiguous reference to catalog or schema "sqlmesh"
- use a fully qualified path like "sqlmesh.sqlmesh"
```

duckdb 用**文件主干**当 catalog 名，而 SQLMesh 的 state schema 也叫 `sqlmesh`，
于是它分不清 `sqlmesh` 指的是 catalog 还是 schema。报错位置还特别误导——
出现在 migrate 的 rollback 分支里，看着像状态库迁移坏了。

改文件名即可（当时叫 `.state/contexta.duckdb`）。schema 名是 SQLMesh 定的，改不了。

> 已经换成 PG 了（见「state：从 duckdb 文件搬到 PG」），这条留作历史：
> **同一个坑在 PG 上不会复现，但会以另一种形式回来** —— 库名和 schema 名重了的时候，
> 限定名会变成 `sqlmesh.sqlmesh._versions`。所以我们显式写了 `state_schema: state`。

### 坑 8：Dagster 三个反直觉的默认，每一个都会让人误判

**① `from __future__ import annotations` 会让 Config 类解析失败。**
PEP 563 把所有注解变成字符串，Dagster 拿不到真实类型，报
`Unable to resolve config type 'IngestConfig'`。报错**完全不提** future import，
看着像 Config 类写错了，其实是这行 import 的锅。Python 3.13 本来也不需要它。

**② `materialize()` 默认 `raise_on_error=True`。**
step 一失败就直接抛异常，拿不到 result —— 而「失败之后下游到底跑没跑」
恰恰是编排最该断言的事。验证脚本里必须显式传 `raise_on_error=False`。

**③ 被跳过的 asset 照样产生 materialization。**
函数正常 `return` 了，Dagster 就记一次「已物化」。所以判断「跑没跑」不能数
materialization 条数，只能看自己写进 metadata 的 `skipped` 字段。
第一版就是这么判断错的：跳过被当成跑了，断言永远是绿的，**等于没测**。

### 坑 9：`/docker-entrypoint-initdb.d` 只在**数据卷为空**时跑一次

要给 PG 多建一个库（Nessie 的 `nessie`），最顺手的做法是往 initdb 目录扔一个 `.sql`。
但那些脚本**只在数据卷首次初始化时执行**。本机 `pg_data` 早就初始化过了，
脚本放进去永远不会跑——**看着配了、实际静默失效**，比直接报错难查得多。

改用一次性服务（`pg-init`，和 `minio-init` 对称）：每次 `up` 都跑一遍幂等 SQL，
`restart: "no"`，跑完退出；`nessie` 用 `depends_on: service_completed_successfully` 等它。

**附带一个 YAML 坑**：`entrypoint: >` 折叠标量会把「缩进更深 / 显式换行」的行保留成真实换行，
`sh` 看到行首的 `&&` 直接 `syntax error near unexpected token`。多行命令要么写成一整行，
要么别用折叠标量。第一次就是这么挂的，容器 exit 2，报错在 `docker logs ctx-pg-init` 里。

### 坑 10：catalog 被清空后，SQLMesh 的 state 还在说谎

重建 Nessie（换 version store 必然重建）之后，表 / 视图 / tag 全没了，但
`.state/contexta.duckdb` 里仍然记着「prod 环境已部署、模型无变更」。于是
`--restate-model` 只重算**物理表**（它还认得那张表），**不会重建视图**——
`bronze.doc_asset` 这个对外名字就凭空消失了。表现出来是 m3 的 8 条断言一起红，
而「物理表是 BASE TABLE」那条反而是绿的，很容易误判成列类型问题。

要点：**SQLMesh state 和 catalog 是两份独立的记忆**，catalog 被清 = state 已经过时，
必须重建 state（备份 duckdb 后让 SQLMesh 重新 `plan prod --auto-apply` 初始化环境）。
另外全新 state 下 `--restate-model` 会报 `Environment 'prod' must exist`——
得先跑一次不带 restate 的普通 plan 把环境建出来。

### 坑 11：`--restate-model` 已经带了下游，别再给下游配一次

加 silver 时最自然的想法是「链上多了一级，编排层就多配一次重算」。配上去能跑通、
数据也对——**就是算了两遍**。这类坑最难受：不报错、结果对，只是白烧资源，
等发现的时候已经是账单或者时长问题了。

实测证据（同一次命令的输出）：

```
**Models needing backfill:**
* `bronze.doc_asset`: [full refresh]
* `silver.doc_object`: [2026-11-01 - 2026-12-02]     ← 你没要求，它自己带的
[1/1] silver.doc_object  [insert/update rows (96 rows)]
```

`--restate-model` 的语义是「重算该模型**及所有受影响的下游**」，一个 plan 覆盖整条链。
所以编排层对下游该做的是**确认传播发生了**，不是再触发一次。m4 的 ⑤ 就是拿这条
当回归钉子：silver 的证据必须来自 `upstream_plan_output`，一旦有人加回第二次 restate，
evidence 变成 `fallback_plan_*`，断言立刻红。

### 坑 12：Trino 的 `DELETE` 会让 pyiceberg 读不动这张表

用 Trino 删几行数据（`DELETE FROM iceberg.raw.doc_asset WHERE ...`）之后，
接入作业直接炸在 land 阶段：

```
OSError: Not yet implemented: DecodeArrow of DictAccumulator for DeltaLengthByteArrayDecoder.
```

看起来像「Parquet 文件坏了」。**不是。** 51 个数据文件用 `pyarrow.parquet` 直读，
一个不差全部成功。真正的调用栈指向 `_read_deletes`：

```
File "pyiceberg/io/pyarrow.py", line 1024, in _read_deletes
    table = ds.Scanner.from_fragment(fragment=delete_fragment).to_table()
```

Trino 走的是 **merge-on-read**：`DELETE` 不重写数据文件，而是写**位置删除文件**。
pyiceberg 0.10 + pyarrow 26 读这类 delete 文件时会撞上 pyarrow 的
`DictAccumulator / DeltaLengthByteArray` 未实现。

修法是让 Trino 把 delete 文件合并掉，不是改代码：

```sql
ALTER TABLE iceberg.raw.doc_asset EXECUTE optimize(file_size_threshold => '10MB');
-- removed_delete_files_count = 3，之后 pyiceberg 立刻读得动
```

要点：**同一张 Iceberg 表被多引擎写，delete 文件是跨引擎的坑**。
Trino / Spark 产生的 position delete，不代表 pyiceberg 读得了；
平时全量 append 碰不到它，一旦有人 `DELETE` 过，接入链路就断。
顺手记一条纪律：**本地验证环境里尽量别 `DELETE` 生产表**，要清理就重建。

### 坑 13：`--restate-model` 不做模型 diff，改了 SQL 也静默沿用旧 snapshot

改完 `bronze/doc_asset.sql` 跑 `make transform`（`--restate-model bronze.doc_asset`），
它照常输出 `full refresh`，看起来跑得很好 —— **但结果还是旧 SQL 算出来的**。

三个证据同时成立才算看清：

1. 物理表名没变（SQLMesh 的物理表名带 snapshot 版本号，SQL 变了应该换名字）
2. `sqlmesh render bronze.doc_asset` 显示的是**新** SQL（渲染只读文件，不碰 state）
3. 跑一次**普通** `plan`（不带 `--restate-model`）才吐出 diff：`Directly Modified: bronze.doc_asset (Breaking)`

也就是说：**带 `--restate-model` 的 plan 跳过了「文件 vs prod 环境」的对比**，
只在现有 snapshot 上重算数据。改结构必须先用普通 plan 把变更落地。

`make transform` 因此是两步：

```makefile
sqlmesh plan prod --auto-apply --no-prompts                          # 应用模型变更
sqlmesh plan prod --auto-apply --no-prompts --restate-model bronze.doc_asset   # 强制重算
```

第一步没改动时就是一句 `No changes`，多花几秒；但少了它，「改了 SQL 没生效」
会伪装成「改动没效果」，排查方向一开始就是错的。

---

### 坑 14：`s3fs.open(obj.key)` 报 `[Errno 22] Bad Request` —— key 里没有桶名

读事件正文时写了 `client().open(obj.key, "rb")`，MinIO 回一个
`OSError: [Errno 22] Bad Request`，报错信息**完全不提桶名**，看着像权限或网络问题。

真因：`fetch.discover()` 里 `key = path.split("/", 1)[1]` 已经把桶剥掉了，
（`path` 是从 `fs.find()` 来的 `bucket/prefix/...`），所以 `key = seed_record_apac/evt_01.json`。
拿它去 open，等于请求一个叫 `seed_record_apac` 的桶 —— 不存在。

用 `obj.uri.removeprefix("s3://")` 才是 `bucket/key`。
教训：**同一个对象有两个路径表示（key / uri），选错不报错的地方（比如 `_sha256_of` 用的是带桶的路径）
会让你以为「这条路是通的」。**

---

### 坑 15：`add_output_metadata` 在「直接调用 asset 函数」时不可用

想把兜底分支测掉，DoD 直接调 `silver_doc_object(build_asset_context(), {...})`，
结果炸在 `DagsterInvalidPropertyError: The add_output_metadata method is not set on the
context when an asset or op is directly invoked`。

这不是版本问题，是设计：metadata 属于「一次 run 的产出」，没有 run 就没有地方贴。

修法不是 `try/except` 吞掉，而是**把判定逻辑和它有 run 的壳拆开**：
`_silver_decide(context, upstream, model) -> (结果, metadata)`，壳负责 `add_output_metadata`。
判定逻辑从此可测 —— 而它恰恰是平时永远跑不到、最需要测的那一段。

---

### 坑 16：`batch_id` 只到分钟，同一分钟跑两遍，按 batch 数的断言就翻倍

`m7` 断言「3 类坏事件各拦 1 条」，用
`WHERE source_id=... AND batch_id=... GROUP BY failed_field` 数出来却是 **3**。
不是门禁失灵，是同一分钟内跑了三轮验证，每轮的坏对象路径不同（`<tag>/bad_*.json`），
PG 里违规记录只增不删。

结论和上一轮「批次号同分钟撞车」是同一件事的另一面：
**断言不要数「这个 batch 有几条」，要数「这次这几个对象怎么样了」** ——
`WHERE asset_ref = ANY(%s)` 才是精确的。`m4` 早就这么写了，`m7` 第一版又栽了一次。

### 坑 17：SQLMesh 的 postgres 引擎要的是 psycopg**2**，不是项目里已经装好的 psycopg3

```
ConfigError: Failed to import the 'postgres' engine library. ... 
Please ensure the required dependency is installed by running: `pip install "sqlmesh[postgres]"`
```

看着像「没装数据库驱动」，但项目里 `psycopg[binary]` 明明装了、接入作业一直跑得好好的。
原因是**两个不同的驱动包**：我们自己的代码用 psycopg **3**，SQLMesh 的 postgres
引擎适配器硬依赖 psycopg **2**（`sqlmesh[postgres]` extra 装的就是 `psycopg2`）。
两个并存，不是重复依赖 —— `requirements-dev.txt` 里写了理由。

两个细节会让排查跑偏：
1. **报错发生在加载配置的时候**，不是连库的时候。`state_connection.type` 一改写，
   任何 `sqlmesh` 命令（包括 `--help` 之外的一切）都会先炸这一步，
   容易以为是自己 config.yaml 写错了；
2. 报错文案说「检查 logs/ 目录」——那里没有更多信息，它只是个泛化的导入失败包装。

### 坑 18：checksum 算在「渲染后的 SQL」上，等于把密码算进了文件指纹

迁移文件里密码是占位符 `__MODEL_PASSWORD__`，执行前用环境变量替换。原本的 checksum
是对**替换之后**的整段 SQL 算的 —— 于是轮换 `MODEL_DB_PASSWORD` 之后：

```
[FATAL] 已应用的迁移被改动过 —— 别人的库和你的库已经不一样了。
  0004_roles.sql：已应用版本 f5be5fbbb340 ≠ 当前文件 11bad277feef
```

一个字节都没人改，只换了密码。这条报错最坏的地方不是「误报」，而是**指向错误的排查方向**：
它让你去查「谁动了历史迁移」，实际该查的是「谁改了环境变量」。

正确口径：checksum 算**模板原文**，渲染只用于执行。理由 —— checksum 要回答的问题是
「产出这份 DDL 的文件还是当初那份吗」，密码是编译期输入，不是文件的一部分。

历史记录（旧口径写的）用 `老哈希 == sha(render(模板, 当前密码))` 认领后自动重写，
`make migrate-status` 会打印 `[UPGRADE]`；认领不了（密码在应用之后轮换过、无法自证）
才报 drift，并按 `--digest` 给的值手工重记。`m1` 现在钉两条断言：
记录值 == 模板哈希、换密码后 migrate 仍绿。

### 坑 19：`DagsterInstance.get()` 是单例，不 `dispose()` 进程不退出

用 Python API 跑编排（`orchestration/run.py`），run 在 PG 里已经 success、日志也打完了，
**进程就是不结束**，`make orchestrate` 一直挂着。

原因不是「跑得慢」，是 `DagsterInstance.get()` 返回的是**进程级单例**，它自己带着后台线程
（心跳 / 事件提交 / telemetry）。脚本的 `main()` 返回了，这些线程没关，解释器就不退出。
`dispose()` 会依次收掉 storage、run coordinator、launcher、compute log manager、secrets loader。

```python
try:
    result = materialize(...)
finally:
    instance.dispose()   # 异常路径也要收摊，所以是 finally 不是末尾一行
```

**判断方法**：`ps` 看不到活跃工作、PG 里 run 已经终态、CPU 也不动 —— 那就不是「在跑」，
是「没退出」。看 `run.py` 的日志末尾有没有打出结论，比看进程在不在准。

### 坑 20：用管道读子进程的输出，会被 Dagster 的 compute log `tail` 挂住

DoD 脚本里最自然的写法：

```python
proc = subprocess.run([sys.executable, "run.py", ...], capture_output=True, text=True)
```

`run.py` 已经退出了，这一行**永远不返回**。

链条是这样的：Dagster 的 `capture_logs()` 调 `mirror_stream_to_file(sys.stdout, ...)`，
后者 `Popen(["tail", "-F", "-c", "+0", <compute log>], stdout=sys.stdout)` —— 它起一个
**tail 子进程**，把 tail 的输出接在**当前进程的 stdout** 上。父进程退出后，只要有一个
tail 还握着那个管道的写端，`communicate()` 就在等「所有写端关闭」，等不到 EOF。

落文件没有这个问题 —— 文件写完就写完，进程退出即返回：

```python
with open(log_path, "w") as out:
    proc = subprocess.run([...], stdout=out, stderr=subprocess.STDOUT, timeout=240)
```

m9 的 `run_pipeline()` 就是按这个写的，注释里写了为什么不能用 `capture_output`。
**顺带一个诊断经验**：这个坑的表现是「子进程早就跑完了、父脚本一动不动」，
和坑 19 长得几乎一样 —— 区别是坑 19 里 run.py 自己就不退出，这里 run.py 退了、
**读它的人**不返回。

### 坑 21：`CAST(payload AS JSON)` 之后 `json_extract_scalar` 恒为 NULL，而且不报错

`payload` 在 raw 里是 `VARCHAR`（契约拍平后的字符串）。想取 `$.status`，最自然的写法是：

```sql
json_extract_scalar(CAST(payload AS JSON), '$.status')   -- ❌ 恒为 NULL
json_extract_scalar(json_parse(payload), '$.status')     -- ✅
```

实测（Trino 475）：前者不报错、不警告、**每一行都是 NULL**。原因是 CAST 把整串当成了一个
JSON *字符串值*，根节点不是对象，`$.status` 自然取不到。
最阴的地方是**肉眼看不出**：`substr(CAST(CAST(payload AS JSON) AS VARCHAR), 1, 40)` 打出来
跟原文一模一样，所以你只会怀疑「数据里是不是没这个字段」。
下游要是再套一层 `coalesce(..., 'unknown')`，就变成「全表状态都是 unknown」而没人发现。

### 坑 22：`dagster-daemon run` 没有 `-f`，缺 `workspace.yaml` 时它静默地什么都不做

`dagster dev -f definitions.py` 里的 `-f` 是 **dev 子命令**的参数。`dagster-daemon` 不认它，
它只去 `DAGSTER_HOME/workspace.yaml` 找代码位置。

少了这份文件的现象：daemon 起得来、心跳正常、日志干净、`daemon-status` 显示它活着 ——
**一个 tick 都不产生**，`job_ticks` 永远是空的。没有一条报错指向「你没配 workspace」。

所以它和 `dagster.yaml` 一个待遇：唯一真相放在 `orchestration/`，`.dagster/` 放软链，
`make dagster-home` 和 `definitions.py` 两处都补一份。
教训可以推广：**「进程活着」和「它在干活」是两件事，中间隔着一份配置文件**。

### 坑 23：两个源喂同一批事件时 `event_id` 相同，`count(DISTINCT event_id)` 会少算

`event_id` 由 `(record_id, event_type, occurred_at)` 派生 —— 这是契约要的（上游重新导出
同一批事件时 id 不能变）。副作用是：apac 和 emea 喂同一批假事件时，两边算出**完全相同**的
`event_id`，区别只在 `source_id`。

于是 `SELECT count(DISTINCT event_id) FROM raw.record_event` 得到 76，而
`SELECT count(*) FROM bronze.record_event` 得到 81 —— 看起来像「bronze 比 raw 还多」的
灵异现象，其实是断言口径错了。正确写法是数 `(source_id, event_id)`：

```sql
SELECT count(*) FROM (SELECT DISTINCT source_id, event_id FROM iceberg.raw.record_event)
```

同类教训还有一条：`verify-schedule` 的 ⑦ 组第一版断言「`.dagster/schedules/` 下没有
`schedules.db`」，结果红在一个**切换前遗留的空库**上（0 tick / 0 schedule）。
**断言「文件在不在」不如断言「它有没有被写」**（比 mtime）——前者会被历史残留骗。

### 坑 24：`source .env` 是无条件赋值，会把容器里传进去的地址盖掉

`run-daemon.sh` 里 `set -a; . infra/.env; set +a`，看起来无可指摘 —— 直到容器里跑：

```
WARNING: Retrying failed database connection: connection to server at "localhost" (::1), port 5432 failed: Connection refused
```

compose 明明传了 `DAGSTER_PG_HOST=host.docker.internal`，`.env` 里那一行是 `localhost`（宿主机默认值），
而 `source` 是**先算后赋**：文件里的值直接盖掉环境里已有的值。于是 daemon 转头去连容器自己的 5432。

修法是让 `.env` 的语义变成**补缺，不覆盖**：source 前拍一张环境快照，source 后把调用方原本就有的
变量还原回去。同一个坑在 SQLMesh state 密码那轮也踩过一次（当时是靠改 `.env` 绕过去，绕不是解法）。
教训：**「配置文件」和「调用方显式给的值」必须分出优先级**，否则哪边赢全看加载顺序。

### 坑 25：容器里的 `/ctx/.venv` 是**宿主机**那个 venv

代码是 bind mount 进去的，所以 `/ctx/.venv` 里躺着 macOS 的脚本，shebang 指着
`/Users/meng/.../python3.13`。执行它报的是：

```
/ctx/data-platform/orchestration/run-daemon.sh: line 64: /ctx/.venv/bin/dagster-daemon: cannot execute: required file not found
```

`cannot execute: required file not found` 说的是「解释器找不到」，但它长得像「文件不存在」，
于是人会去查挂载、查路径、查权限 —— 全错方向。判据用 `/.dockerenv`：容器里用镜像
`/usr/local/bin` 那一套，宿主机用 venv 里那个（宿主机上**不要**去 PATH 里捞 dagster，
PATH 里那个版本可能不同 = state 不兼容）。

### 坑 26：`dagster-daemon run` 缺 `-w`，报的却是 pyproject.toml

```
Error: No arguments given and no [tool.dagster] block in pyproject.toml found.
```

它不说「你没给 workspace」。不带 `-w` 时它不去 `DAGSTER_HOME` 里找 `workspace.yaml`，
而是在**当前目录**找，找不到就去读 `pyproject.toml`。宿主机上一直没暴露，是因为
`make dagster-daemon` 会先 `cd orchestration`，而 `workspace.yaml` 正好在那儿 —— **撞对的**。
容器里 `cd` 到的是仓根，于是立刻现形。现在启动脚本显式给
`-w "$DAGSTER_HOME/workspace.yaml"`，不依赖 cwd。

### 坑 27：`docker kill` 不会触发重启策略

写完 `restart: unless-stopped`，`docker kill` 一下，容器死了、`RestartCount` 一直是 0 ——
看着像策略没生效，其实是 **docker 故意的**：`kill` / `stop` 来自 API/CLI 时被记成「人为停止」
（内部 `HasBeenManuallyStopped`），重启策略于是不生效，因为「别把我要停的东西拉起来」才是本意。

想测「崩了会自己回来」，得让容器认为自己崩了：从**容器内部**给 PID 1 发 SIGTERM。
反过来，「`docker stop` 之后不该被擅自拉起」也值得单独断一条 —— 少了它，「常驻」就变成「停不掉」。

### 坑 28：slim 镜像里连 `ps` 和 `kill` 二进制都没有

```
OCI runtime exec failed: exec: "kill": executable file not found in $PATH
```

`python:3.12-slim` 只有 shell 内建的那点东西。要发信号用
`python -c "import os, signal; os.kill(1, signal.SIGTERM)"` —— 镜像里一定有 python，
这是最稳的。想 `ps` 就得装 procps，为了排障装一个包不值。

### 坑 29：SQLMesh 默认往**当前目录**写 `logs/`，只读挂载会炸

容器里代码挂成 `:ro`（容器没有理由改代码），而 `_run_plan` 的 `cwd` 是 `data-model/transforms`，
SQLMesh 默认在那儿建 `logs/sqlmesh_<ts>.log` → 每次 plan 都在最后一步炸，错误看起来像数据问题。

修法不是把挂载改成可写，而是 `--log-file-dir` 指到 `DAGSTER_HOME/sqlmesh-logs`。
顺带解决一个老问题：那里的日志文件名只精确到秒，两进程同秒启动会撞同一个文件
（并发取证时踩过）。

### 坑 30：`DagsterRun` 上没有 `start_time`

写告警取时间时 `run.start_time` 直接 `AttributeError` —— 1.13 的 `DagsterRun` 只有
`job_name` / `status` / `tags`，时间在 **`RunRecord`** 上（`instance.get_run_records(filters=RunsFilter(...))`）。
报错是「属性不存在」，而直觉会让人去怀疑 run 没加载，方向全错。

### 坑 31：`job_ticks` 里不止有 schedule 的 tick，还有 sensor 的 —— 取「最新一条」会拿错

上了失败告警之后，sensor 每 30 秒也往 `job_ticks` 写一条（`Sensor function returned an empty result`，
状态 SKIPPED）。`verify-schedule` ④ 原本的写法是「拿 `timestamp > 开始时间` 的最新一条 tick」，
于是经常拿到 sensor 的那条 —— SKIPPED + 空 `run_ids`，红得像「schedule 坏了」。
实际那一刻 schedule 是好的（同一批数据里就有 SUCCESS 的 tick）。

修法：`AND tick_body::json->>'job_name' = 'ingest_all_hourly'`。
和坑 23（`count(DISTINCT event_id)`）是同一类事故：**断言没把「这是谁的数据」圈定清楚**。

### 坑 32：`bronze.doc_asset` 在 PyIceberg 眼里不存在 —— 因为它是**视图**

```
NoSuchTableException: Table does not exist: bronze.doc_asset
```

而 Trino 里 `SHOW TABLES` 明明看得见。原因：SQLMesh 的物理表叫
`sqlmesh__bronze.bronze__doc_asset__<指纹>`，`bronze.doc_asset` 是指过去的**视图**。
`catalog.list_tables(('bronze',))` 只列表不列视图，所以看起来像「表根本没建」。

`information_schema.tables.table_type` 一查就清楚（`VIEW` vs `BASE TABLE`）。
真要读就用 Trino（`parse.run` 就是这么做的）；去读 `sqlmesh__*__<指纹>` 也能行，
但那是内部实现，模型一改指纹就变。

### 坑 33：EXTERNAL 表让 SQLMesh **看不见**上游变化 —— 切片不会自己刷新

`bronze.doc_text` 由解析作业写，SQLMesh 只在 `external_models.yaml` 里声明它。
于是解析写了新文本，SQLMesh 一无所知：`silver.doc_chunk` 不会重算，一直停在旧切法上。

这和「bronze 看不见 raw 的变化」是**同一个问题换了一层**。解法也一样：编排层显式 restate。
所以 `make parse` 是**两步**（解析 + `--restate-model silver.doc_chunk`），少一步就静默不生效。

### 坑 34：`put_object` 的 key 必须带桶名，否则 `The specified bucket is not valid`

造数时写 `_verify/<stamp>/x.md`，s3fs 会把第一段 `_verify` 当桶名 → `OSError: [Errno 22]`。
正确写法是 `f"{spec.root}{stamp}/x.md"`（`spec.root` 已经包含 `contexta-landing/_verify/`）。
报错信息完全不提「少了个桶」，只会让人怀疑 MinIO 挂了。

### 坑 35：新加外部表时，plan 会把它列进「Added Models (Breaking)」—— 但它不会去动表

第一眼很像 SQLMesh 要覆盖掉你刚建好的 Iceberg 表。实际它只是把这张外部表记进 state
（diff 是从「上次的 state」比出来的，不是从物理表比的）。**验证方式**：

```sql
SELECT table_name, table_type FROM iceberg.information_schema.tables WHERE table_name = 'doc_text'
-- 仍然是 BASE TABLE、行数不变，才是真的没被动
```

`Models needing backfill` 里也只会出现真正的模型（那次只有 `silver.doc_chunk`），
这行比标题更可信 —— 有 backfill 才是要动数据。

### 坑 36：Iceberg 没有 json 类型 —— 计划写的 `jsonb` 是 PG 语法

按计划 §4.3 建 `evidence_anchor` 时，`locator JSONB` 直接过不了：**Iceberg 的类型系统里
只有 string / struct / list / map**，没有 json，也没有 jsonb。

`jsonb` 是 PostgreSQL 的类型。这句话听起来像废话，但它踩中的正是分权的模糊地带：
§4.1 说「索引和状态放 PG」，而 `evidence_anchor` 是**数据**（它描述的是原文在哪），
所以它在 Iceberg 上——一条线上的两个决定，落地时撞在一起。

修法：用 `VARCHAR` 存 JSON 文本，代价是没有类型安全。用两道闸兜：写入侧只有
`silver/evidence_anchor.sql` 一个模型，以及 verify 里
`json_size(json_parse(locator),'$') = 3 AND json_extract_scalar(locator,'$.kind') = 'chars'`。
**裸 JSON 没有闸才是坑，有闸的只是不方便。**

### 坑 37：用 Trino CLI 的 TSV 输出读多行文本，会被行分隔符切碎

`verify-anchor` 第 ⑦ 组要拿原文做跨实现校验（Python 切片 vs SQL 判定）。第一版照着
`verify/m9` 的老路走 `docker compose exec trino trino --output-format TSV`，
结果 chunk 正文里带换行，**TSV 一按行切，一条记录被劈成好几行**。

它不会报「解析失败」，它会报**逐字不一致**——指向的是完全错误的方向：
看起来像「锚点算错了」，实际是「读数方式错了」。

修法：改成走 `trino.dbapi` 客户端。这不只是顺手，是**这一项能不能成立的前提**：
跨实现取证的价值全在「两边独立」，如果取数环节就把数据弄坏了，
那测的既不是 SQL 也不是 Python，是 TSV。

### 坑 38：模型里写 `NOW()`，会让**每次 apply 都重建它** —— 而且红的是别人的断言

`evidence_anchor` 第一版有一列 `located_at = NOW()`。加全量回归时红的是 `m3_bronze`：

```
⑥ 没有改动时，SQLMesh 不该重刷
  FAIL  Nessie main 没动（state 记住了「无事可做」）
        ab664fe015f2 → 325d23bc0058；若变了，说明状态库没起作用，每次都在全量重刷
```

这条失败是在怀疑 **state 库坏了**——一个和锚点毫无关系的地方。查 Nessie 的 commit 历史才看清：

```
325d23bc0058 | Update ICEBERG_VIEW silver.evidence_anchor
130ddb39ce66 | Update ICEBERG_VIEW silver.evidence_anchor
46296bdde668 | Update ICEBERG_VIEW silver.evidence_anchor
```

**每次 apply 都在重建这一个视图**，而数据一行没变（行数 349 → 349）。

原因：非确定性函数每次渲染得到不同的 SQL 文本 → 指纹每次都变 → SQLMesh 认为需要重算。
它做的是对的，是我们给了它错误的输入。

修法不是换 `@execution_time`（那只是把「每次不同」包装起来），而是**删掉这列** ——
锚点的建立时间没有消费者，chunk 表同样没有「切分时间」。

**这个坑真正难的地方不在 SQL，在于它的症状长在别处**：一个模型的非确定性，
伪装成了另一个模块的「状态库失效」。看到「无事可做却没有 state 起来」时，
除了查 state，还要**去看 commit 历史里到底是哪张表在动**。

---

### 坑 39：`gin_bigm_ops` 不支持 `ILIKE` —— 结果全对，索引全废

```sql
-- 这条查询：结果完全正确、不报错、日志干净 —— 但每次都全表扫
SELECT ... FROM idx.chunk_lexical WHERE text ILIKE '%重启%';
```

`EXPLAIN` 才看得见：`Seq Scan`。`gin_bigm_ops` 支持 `~~`（LIKE）和 `=`，
**不支持 `~~*`（ILIKE）**。

这个坑的危险程度取决于语料规模：158 块时它比 LIKE 还快（索引反而是负担），所以「跑起来挺正常」。
等语料到几十万块、接口慢到有人投诉时，排查方向会是网络、是连接池、是 PG 参数 ——
唯独不会想到一个写错的 `I`。

修法：查询写 `LIKE`。代价是正文匹配大小写敏感，可接受（标识符那一路已全小写，中文无大小写）。
`verify/m13` 第⑤组留了反向断言，防止将来「顺手改回 ILIKE」。

**教训不是「记住这个 API 的行为」，而是：「结果对」不构成「索引在工作」的证据。**
凡是有索引的地方都要有一条 EXPLAIN 断言，否则索引只是个装饰。

---

### 坑 40：restate 顺序错了，症状长在下一个环节

造一份文档走整条链，第一版的顺序是：

```
restate bronze → restate chunk → restate anchor → parse
```

结果是「新文档一块都没进索引」。而 `parse` 明明报了「解析 1 份」——
看着像索引的 bug，实际是**切片算的是旧正文**：`doc_text` 在 chunk 重算之后才写进去。

正确顺序是「上游收敛完再往下走」：

```
restate bronze → parse（写 doc_text）→ restate chunk → restate anchor
```

这和坑 38 是同一类：**一个环节的顺序错，症状出现在下一个环节**，而下一个环节看起来才是嫌疑人。
判据是「数据往哪个方向流」—— restate 必须顺着数据流的方向，不能逆着。

---

### 坑 41：「能不能用上索引」是个假问题，该问的是「候选有没有被缩小」

排查 pg_trgm 时，我先用「关掉 `enable_seqscan` 看规划器选不选索引」当判据，
结论是「选不中 → 索引不可用」。换到两万行的表上再测，结论反过来了：
它**能被选中**，只是索引吐回全部 20000 行，规划器算下来宁可全表扫。

也就是说：「用上 / 没用上索引」这个二元判断漏掉了中间态 —— **用上了，但一点都没缩小**。
三种状态要分开说：

| 现象 | 含义 |
|---|---|
| 规划器不选索引 | 索引可能压根不适用 |
| 选了索引，候选 == 全表 | 索引在空转，代价等于全表扫 + 一层开销 |
| 选了索引，候选 ≈ 真命中数 | 真的在干活 |

所以可断言的判据是 **GIN 节点返回的行数**（`EXPLAIN (ANALYZE, FORMAT JSON)` 里的 `Actual Rows`），
不是「计划里有没有出现索引名」。而且必须在**足够大的表**上测 —— 小表上规划器的成本估算会把差别掩盖掉。

顺带一个函数名的小坑：pg_bigm 的抽样函数是 `show_bigm()`，不是 `pg_bigm.bigm()`
（后者报 `schema "pg_bigm" does not exist`，看着像扩展没装）。

---

### 坑 42：`superseded` 批次留着行是对的，别写成「所有行都属于 ready」

第一版 DoD 断言「没有一行指向非 ready 批次」，跑出来 150 行 —— 而那是**刻意保留的旧批次**，
回滚要靠它。

会误报是因为把两件事混成了一件：

- `superseded` 有行 → 正常，那是退路
- `building` / `failed` 有行 → **残骸**，灌数灌到一半崩掉留下的

真正该断言的是后者；前者要断言的是另一件：`ready` 全库唯一 + 服务查询只读 `ready`。

---

### 坑 43：tick 行一出现就是 `STARTED`，读得太早等于赌

`job_ticks` 里的行**在 daemon 接手的那一刻就写入了**，此时状态是 `STARTED`，评估还没做完。
轮询「出现一条新 tick」然后立刻读状态，就是赌「评估比我轮询快」。

这个赌在 asset 少的时候一直赢。2026-12-04 加了 `parse_doc_asset` / `silver_doc_chunk` 之后输了，
红的结果是 `tick 结果是 SUCCESS（不是 SKIPPED/FAILURE）→ 实际 TickStatus.STARTED`，
读起来像「schedule 算出了 SKIPPED」，而真相是**它还在算**。

修法：等到终态再断言（状态不再等于 `STARTED`），而不是取第一条。

**这条的普遍形式**：凡是有中间态的实体（tick / run / 迁移 / 部署），
「存在了」不等于「有结论了」。断言结论之前必须先等它离开中间态，否则测试的稳定性
取决于机器快慢——那种红是最消耗人的，因为它跑一次可能又绿了。

---

### 坑 44：DoD 自己制造的僵尸 run，会堵住下一个 DoD

`max_concurrent_runs = 1`，run 由 daemon 拉起。DoD 在 run 跑到一半时把 daemon `terminate()`，
那个 run 就**永远停在 `STARTED`**。于是之后每一个定时 run 都排在它后面，一小时能积 17 个。

**症状出现在下一个 DoD 里**：`run 终态是 SUCCESS → 实际 None`。
从那里往回查，会先怀疑调度坏了、再怀疑 daemon 不干活，最后才发现堵塞源是上一个脚本留下的尸体。

修法两件，缺一不可：

1. **清场**：`report_run_canceled` 把窗口内没跑完的 run 收掉（`m10` 的 `finally` 里）。
2. **改断言**：先等 tick 离开 `STARTED`（坑 43），让脚本不再在错误的时刻被打断。

这条和坑 40、坑 38 是同一条主线上的第三次：**上游留下的状态，在下游报错**。
判据很简单——一个测试脚本跑完，应该和跑之前状态一致；不一致的地方就是下一个人的坑。

### 坑 45：整句当子串查，一条都查不到 —— 而它长得像「语料里没有」

`/rag/answer` 问「重启网关的步骤是什么」，返回 `refused: true, reason: no_hits`。
而语料里明明躺着「重启网关的步骤：先摘流量，再重启进程，最后回放积压消息」。

真因：`lx.search()` 是 `LIKE '%查询串%'`，整句包含「是什么」，正文里当然没有这三个字。
**词法检索没有「问句」这个概念，它只认子串。**

这个坑危险的地方不在 bug 本身，在于**症状和「语料缺失」一模一样**：
都是零命中。区别只在查询串。

修法是检索前拆词（见上一节），但真正值钱的修法是**把 `query_strategy` 返回出去**：
`none` 说明拆词后仍然查不到（可能真没语料），`term` 说明是靠一个宽泛的词兜住的。
没有这一列，你分不清该去补文档还是改查询。

### 坑 46：同一段文字出现在三份文档里 —— 展示去重，证据别去重

DoD 每跑一次就造一份探针文档，语料里于是有三份内容一模一样的 `lexprobe.md`。
`/rag/answer` 于是返回三条一模一样的引用，答案里同一句话重复三遍。

第一反应是给 citations 去重。**别这么做。** 那三条引用指向的是**三个不同的对象**，
去重会抹掉「这段话在另外两处也出现过」这个事实 —— 而「引用要指回原文」的全部意义就在这。

正确的切法是分两层：

- `citations` **不去重**（契约层：三条命中就是三个 source，各自可点开）；
- 生成时按正文合并编号（展示层：`- [1][2][3] 正文`）。

一句话：**去重是排版问题，不是证据问题。** 把它做在错的那一层，数据会静默变少。

### 坑 47：`&` 起的服务会随 shell 退出消失 —— 所以 DoD 必须自己起服务

手工调试时用 `python -m serve.api &` 起服务，下一条命令里 `curl` 还好用，
再下一条就 `curl: (7) Failed to connect`，而 `lsof -i :8000` 干干净净。

原因：那个后台进程挂在刚才那个 shell 上，shell 一退它就被带走。
**它死得没有任何日志**，看起来就像服务自己崩了。

推论不是「下次记得用 nohup」，而是：**DoD 不许有「你先把服务起着」这种前置条件。**
`verify/m14` 自己 `Popen` 一个 uvicorn、自己等 `/healthz`、`finally` 里 terminate。
一条需要人工准备的服务，迟早会在 CI 里被跳过，然后被遗忘。

顺手记一个判据：`wait_ready()` 里要 `poll()` 子进程 —— 只看 HTTP 的话，
进程已经死了还得傻等满 40 秒才报错。

### 坑 48：Trino 客户端连不上时往 **stderr** 打一行，`redirect_stdout` 拦不住

测 fail-closed 时把 `TRINO_PORT` 指到 1，期望只是一次拒答。实际输出最上面多了一行：

```
EXECUTE IMMEDIATE not available for localhost:1; defaulting to legacy prepared statements
(failed to execute: ... Connection refused)
```

它不影响任何断言，但它出现在 DoD 输出的**第一行**，读起来像是这一组失败了。

这是 Trino 客户端在做能力探测（`EXECUTE IMMEDIATE` 是 Trino 的语法扩展），
探测失败后降级到 legacy 模式，然后把这件事打到 logger 上 —— 而 logger 默认走 stderr。

所以包 `rag.answer()` 时要 `redirect_stdout` **和** `redirect_stderr` 一起用。
只包一个的话，噪音会从另一个口子漏出来，位置还更靠前（stderr 不缓冲）。

---

### 坑 49：`SET LOCAL x = %s` 不成立 —— utility statement 不吃占位符

设 HNSW 参数时写 `conn.execute("SET LOCAL hnsw.ef_search = %s", (40,))`，得到：

```
psycopg.errors.SyntaxError: syntax error at or near "$1"
LINE 1: SET LOCAL hnsw.ef_search = $1
```

`SET` 是 utility statement，PG 的协议里这类语句**不接受参数化**。
而且这个错发生在 SQL 解析层，看上去像拼写问题。

改法：f-string + `int()`。`int()` 保证注入不可能（连小数点都过不去），
比「把参数拼进 SQL」听起来危险得多，实际上更安全 —— 因为这里的值域是整数。

顺带一条：`SET LOCAL` 的作用域是**当前事务**，出了事务就复位。
这一点比听起来重要 —— 如果用普通 `SET`，「某次查询把 ef_search 调到 200」
会一直留在那条连接上，而连接复用的顺序不可预期，于是延迟问题会随机出现。

### 坑 50：`LIKE '%x%'` 撞上参数化查询，`%` 被当成占位符

```python
conn.execute("SELECT ... WHERE text LIKE '%号文档%' AND id = %s", (rid,))
```

报的是 `there is no parameter $号` 之类完全看不出原因的错。
psycopg 把 SQL 里**每一个** `%` 都当成占位符起点，于是 `'%号文档%'` 被解析成
「占位符 + 号文档 + 占位符」，参数个数对不上。

两种修法，选后者：

- 字面量转义成 `%%`（能跑，但一条 SQL 里两种 `%` 语义混在一起，读的人容易改错）；
- **改成具名参数** `text LIKE %(pat)s`，把 `"%号文档%"` 当值传进去。
  通配符回到它该在的地方（数据里），SQL 里一个裸 `%` 都不剩。

### 坑 51：三个分支里两个赋值 —— 向量单路永远返回 0 条

`retrieve()` 按模式分三支，写的时候只记得在 `hybrid` 和 `lexical` 分支里给 `hits` 赋值，
`vector` 分支只顾着设 `strategy`。

结果：向量单路**永远返回空**。不报错、不降级、`refused` 逻辑也不管 ——
它看起来就是「这个查询没有结果」。

修法不是「记得补上」，是**改结构**：三个分支各自算出 `lex_hits` / `vec_hits`，
再在分支外统一挑一个赋给 `hits`。这样漏写会变成 `NameError`（当场炸），
而不是一个安静的空列表。

判据：**一个「什么都不做也算成功」的默认值，会掩盖掉所有忘写的地方。**

### 坑 52：向量门槛我先写成了 0.10，因为「噪声应该在 0 附近」

这是个**判断错误**，不是编码错误，所以更值得记。

直觉上「无关的候选余弦应该在 0.00 附近」，于是把门槛定在 0.10，留一点余量。
实测下来无关查询的 top1 分布是 0.00~**0.1326** —— `zzzz9` 对 `seed chain2 #09`
能到 0.1326。原因是短查询串的字符 n-gram 本来就少，撞上短文档不难。

0.10 的门槛因此让一整批噪声越过线，症状是「问一个语料里根本不存在的概念，
系统答得头头是道」—— 而这个症状**不会报错**，看起来像「检索效果不错」。

真正的门槛只能量出来：噪声上界 0.1326、真实下界 0.3078，取中间 0.20。
`verify/m16` 第⑧组把这个测量固化成断言，换编码器忘了重量就会红。

教训不是「0.20 是对的」，是**任何形如「噪声大概在 X 附近」的判断，都该先量一遍再用**。

### 坑 53：194 行的表，规划器根本不走 HNSW —— 这不是 bug

`\d+ idx.chunk_embedding` 上 HNSW 索引建得好好的，参数也对，
但 `EXPLAIN` 出来是 `Seq Scan + Sort`，把 `enable_seqscan` 关掉也不变。

原因是 194 行太小：读完整个堆加排序，比加载 HNSW 索引结构再走它更便宜。
**PG 的判断是对的**，错的是「索引建了就该被用」这个期待。

后果是：在这个语料上无法证明「HNSW 好用」，也无法验证「两批共存时 post-filter
会让结果变少」。所以 `m15` 第⑨组装了一张 **1 万条的临时基准表**来证明它在这个规模下
会被选中（实测：灌 1 万条 1.8 s / 建 HNSW 14.5 s / 相邻查询 4.7 ms）。

判据：**小数据量上验不了的索引性质，不要写成「已验证」，写成「已具备、规模到才生效」。**
把这句话打印在 DoD 输出里，下一个人才不会重新发现一遍。


### 坑 54：DoD 每跑一次就多造一份数据 —— 于是断言会随时间自我摧毁

`m13` 有一组「端到端」：造一份带 `E-1042` 的文档，走完整链路，然后
`lx.search("E1042", limit=10)`，断言「本次造的文档被搜到了」。

跑了十几次之后它红了。命中 10 条，本次探针在其中**一条都没有**。

不是索引坏了。是语料里已经躺着十几个历史探针，内容一模一样、分数一样，
排序的第二键是 `object_uri` —— 而本次这份带当前时间戳，字典序最大，永远排同分块的最后。
limit=10 时它在第 11 位被截掉。

**每跑一次，它就离红线更近一步。** 这类断言比没有断言更糟：它会教人忽略红
（「哦 m13 那个又红了，没事」），然后真正的问题来的时候没人看。

改法不是把 limit 从 10 调到 20 —— 那是把引爆时间往后推。
改法是问清楚这条断言到底想要什么性质：

> 它要证的是「新造的文档**进得来**」，不是「它**排得进前十**」。

所以 limit 提到 500（比语料大，等于全量），断言变成「本次探针在结果里，排第 N 位」，
N 打印出来当作信息。同一个改动让那条断言从「会过期」变成「永不过期」。

推论：**凡是用 top-N 断言「某条东西能召回」的测试，都要问一句「N 会不会被将来的自己挤爆」。**

### 坑 55：`TRUNCATE` 之后统计全表行数，等于要求索引能复原历史

写 `m17`（B14 可重建）时，快照里统计的是 `SELECT count(*) FROM idx.chunk_lexical`。
清空前 4452 行，清空重灌后 216 行 —— 断言红了。

但索引本身完全正确：批次号一致、检索逐条同序、向量逐字节相同。

错的是快照口径。全表里含着 17 个 `superseded` 批次（回滚的退路），
它们清空后必然消失。拿全表比，等于要求「重建出来的索引把历史批次也一起复原」——
那不是**可重建**，那是**可回溯**。这两件事语义完全不同：

- 可重建：同样的数据产出同样的索引。（索引的职责）
- 可回溯：同样的数据产出同样的历史。（发布记录 / `release_manifest` 的职责）

把后者当前者验，结果要么是断言永远红，要么是有人为了让它在「索引」之外再造一份历史。

顺带拿到一个数字：当前批次 216 行，全表 4452 行 —— **历史批次占了 95%**。
待办里那条「批次会累积」不是理论担忧。


### 坑 56：「校验两边一致」的代码，先问一句这两边是不是同一个变量

写跨仓配对校验时，第一版是这么取的：

```python
row = SELECT index_release_id, data_release_id FROM idx.index_release WHERE ...
components["data_snapshot"] = row.data_release_id          # ← 从索引批次取
...
if idx_row.data_release_id != components["data_snapshot"]:  # ← 又跟索引批次比
    raise ManifestRefused("data_index_mismatch")
```

恒真。**两边是同一个值**，怎么比都相等。

而这段代码看起来完全正常：有校验、有明确的拒绝理由、有错误信息，
`verify` 里那条「不一致时拒绝」的用例甚至会**红**（因为它不拒绝）——
但如果我没写那个用例，它会一直躺在发布路径上，永远不会触发一次。

当时的想法是「同一个来源取，两边才对得上」。恰好相反：
配对校验要抓的是「索引落后于数据」，而**落后这件事只表现为两个来源的值不同**。
从索引批次里取数据版本，等于让索引自己证明自己是最新的。

改用两个来源之后：`data_snapshot` 取 Nessie main 此刻的 commit，
索引那边取批次记录 —— 不等才拒绝。

判据：**任何形如「两边必须一致」的校验，先确认这两边不是同一个变量。**
如果是，它校验的是自己，而「永远为真」的校验不会报错，只会让人以为有保护。

顺带一条同类：`verify/m18` 里「改指针前后两次响应必须不同」这条断言，
也是同一个思路 —— 如果只断言「改完看到新值」，那在「启动时读一次全局变量」的实现下
它照样绿。**「变了」才是证据，「是对的」不是。**


### 坑 57：排序缺 tie-break，可重建性测试会随机红 —— 而症状看起来像「编码不确定」

`m17`（B14 可重建）第一次跑是这样的：

```
PASS  批次号完全相同            irx_480748241f86d5cb vs irx_480748241f86d5cb
PASS  行数相同                  230/230 → 230/230
PASS  向量逐字节相同（抽样 3 条）
FAIL  检索结果逐条同序          E-1042 是什么错误:
                               ['chk_1A82…', 'chk_616D…'] → ['chk_70F4…', 'chk_1A82…']
FAIL  融合分数逐条相同          [0.032002, 0.031054] → [0.032266, 0.032002]
```

批次号一样、向量一字节不差，**结果顺序却变了**。第一反应是「编码过程有不确定性」——
而那正是 B14 三种成因里最难查的一种（换 embedder 版本）。顺着它查下去会浪费很久。

真因是 `vector_index.search()` 的 SQL：

```sql
ORDER BY c.vec <=> %(q)s::vector          -- ← 只有一个排序键
LIMIT %(limit)s
```

而这个语料里**同一段文字常出现在多份文档里**（历次 DoD 造的探针、模板文档）。
它们的向量完全相同 → 距离完全相同 → 谁在前由物理行序（ctid）决定。
`TRUNCATE` 重灌之后 ctid 变了，顺序就变了。

词法那条路没这个问题：它一直是 `ORDER BY score DESC, object_uri, chunk_no`，有 tie-break。

修法是补上 `, c.chunk_id`。

代价要写清楚：多列排序会让规划器少一个走 HNSW 的理由（HNSW 只对单列距离有序）。
在这个规模下无所谓（本来就不走，见坑 53）。规模上来之后如果要它，
正确做法是「先用索引取 k×2 条，再在内存里按 (距离, chunk_id) 排」——
而不是把确定性丢掉。**确定性不能拿性能换，因为它是可测性的前提**：
一个顺序不稳定的检索，任何「结果一致」的断言都会随机红，
而随机红的测试最后都会被忽略。

判据：**任何 `ORDER BY` 后面跟 `LIMIT` 的查询，都要问一句「同分怎么办」。**
在数据有重复的地方，这不是理论问题。


### 坑 58：`with conn:` 出了块连接就关了，可变量名还在

`m19` 第一次跑，前面三十多条全绿，最后一条崩了：

```
psycopg.OperationalError: the connection is closed
```

代码长这样：

```python
with lx.pg_conn() as conn:
    row = conn.execute("SELECT ... FROM ops.eval_report WHERE ...").fetchone()
check("报告真的在库里", row is not None)          # ← 这里已经出块了

try:
    rel.check_eval_evidence(conn, "eval_verify_m19")   # ← 还在用 conn
```

`conn` 这个名字还在作用域里，`psycopg` 也没把对象置空 —— 它只是把连接关了。
于是错误出现在**函数调用深处**（`check_eval_evidence` 里第一次发 SQL 的地方），
报的是一句和真实原因无关的「连接已关闭」，栈里指向 `release.py`，
看起来像发布模块的 bug。

这条不算深，但它是个反复出现的形状：**`with` 管的是对象的生命周期，不是变量名的**。
出了块之后名字还能用，而「能用」和「能用对」是两件事。

同类现象在 Python 里到处都是：文件出块后 `.read()` 才报 `I/O operation on closed file`，
文件对象看起来完全正常。判据：**跨 `with` 块传对象之前，问一句「这个 `with` 是不是关了它」。**
最省事的做法是让需要一起用的两件事待在同一个块里 —— 这也是这次的修法。


### 坑 59：`check(..., True)` 不是断言，是穿着断言外衣的注释

写 `m20` 的时候，为了让「规则真的在筛」这件事有个交代，我写了这么一行：

```python
check("**答了且有引用**的那条没有被误捞（规则是真的在筛，不是全捞）", True)
```

它会 PASS。它会出现在输出里。它会让这一组的覆盖感变强一点。
而它**什么都没验** —— 删掉它，测试的行为一点不变。

更坏的地方不是「多了一行废话」，是它占的位置：那条断言本该由
「命中那一条的待办是 0 行」来提供，而我写了一个恒真版本，
在写的那一刻就产生了一种「这件事已经验过了」的错觉。真去写那个对照查询，
是十几秒之后的事 —— 也就是说这十几秒里，一个假绿灯已经发出去了。

判据很硬：**看第三个参数。** `check()` 的第三个参数是失败时要打印的诊断，
恒真的断言写不出这个参数 —— 它没有失败态，也就没有可诊断的东西。
写不出诊断的 check，八成不该存在。

顺带两条同类，都是同一次里的：

- **分母别用魔法数字。** 原来写 `check("分母是全部请求", lat["n"] >= 3)`。
  那个 `3` 是"我这组造了三个请求"的意思，而它会在下一个用例加进来时失效 ——
  失效方式是变成**更宽松**的断言，于是它继续绿，只是不再验任何东西。
  正确做法是查库对账：`lat["n"] == 库里该 origin 的行数`。
- **容差要对齐被测函数自己声明的精度。** 用 `abs(0.3333 - 1/3) < 1e-9` 断言一个
  `round(..., 4)` 的返回值，红的时候看起来像逻辑错了，其实只是精度不同。
  拿 4 位小数的返回值去比 1e-9 的容差，验的不是"算得对不对"，是"我是不是恰好没 round"。
- **计数类断言要把范围限定到"我造的那些"。** 有一条写成
  `count(*) WHERE question = 'E-1042 是什么错误' AND origin = 'api'`，期望 2 拿到 3 ——
  因为台账里还有别的来源问过同一句。这不是新错，是坑 54 的另一面：
  那条是「按 top-N 数，别人的数据把自己挤出去了」，这条是「按内容数，别人的数据被算进来了」。
  共同点是**断言的范围写成了"符合某内容条件的行"，而不是"我造的那些行"** ——
  内容条件永远不唯一（尤其在一张收集所有人流量的表上）。改成按本次的 `trace_id` 数，就只有一个答案。

三条串起来是同一句话：**断言的形状对，不等于它在验我以为的那个东西。**

### 坑 60：DoD 的流量冒充线上流量 —— 指标会在「看起来正常」里烂掉

`serve/api.py` 的 `_record()` 最初写的是 `bc.record(..., origin="api", ...)`。
理由看起来很充分：这个接口就是线上接口，来的当然是线上流量。

问题在于 DoD 走的是**同一个接口**。`m14` 起真进程发真 HTTP，`m20` / `m22` 用 TestClient
打真实端点 —— 于是 `ops.chat_log` 里攒了 **33 行 `origin='api'`**，全是一条都没服务过用户
的测试流量。

它的坏处不是「数字错了」，是**它看起来完全正常**：`/ops/summary` 会给出一个漂亮的 P95、
一个覆盖率、一个成本。而这三个数正是 C8 存在的全部理由。**没有人会去查一个正在变好的数字。**

这一条和坑 54 是同族但不同种：坑 54 是 DoD **造数据**把下一个断言搞红（吵，能被发现）；
这一条是 DoD **造指标**把仪表盘搞好（静，发现不了）。**安静的错比吵的错贵。**

修法是两半，缺一不可：

- 写入侧给一个开关（`CONTEXTA_RECORD_ORIGIN`），DoD 在 import 之前设成 `verify`；
  **每次现读环境变量**，不做模块级常量 —— 模块级值在 import 那一刻定住，
  之后再设就静默不生效，而那种失效长得和「设了但没用」一模一样。
- 清理侧给一个 `purge(origin)`，**硬拒 `api`**。能删线上台账的按钮迟早会被按下去，
  而那一刻没人在意，因为它看起来只是「清理」。

判据一句话：**一个指标，先问「它的分母里有没有我自己造的样本」。**

### 坑 61：`tracing: on` 不是答案 —— 装了 exporter 才是

`/healthz` 里本来写 `"tracing": "on" if TRACING_ON else "off"`。它回答的是
「埋点初始化了没有」，而运维真正要问的是「**我为什么看不到 span**」。

这两件事之间有第三种状态：SDK 装了、span 生成了、父子关系也对，但**没挂 exporter**，
于是全部随进程消失。它在外部观察上和「正常埋点」完全一致 —— 都是「看不到 span」。
把它也报成 `on`，等于告诉值班的人「埋点没问题，去别处查」。

所以改成三态：`off` / `on:discarded` / `on:file:/tmp/…`。「discarded」这个词难听是故意的：
它是唯一一个会让人立刻想去做点什么的词。

这和回归门那条是同一个判断（ADR 0008-D1）：**「没法判断」和「判断为没问题」
必须能被分开读到**，否则第二个会静默地吃掉第一个。

顺带一条：`m22` 第⑨组的对照是必需的。只验「设了变量 → 文件里有 span」，
「文件里有内容」可能来自上一轮的残留 —— 那种绿是上一轮的功劳。

---




### 坑 62：DoD 造的数据进了生产语料 —— 它改的是「被测对象的定义」

坑 54 说的是「DoD 造数据，把下一个断言搞红」。这条是它的沉默版本：
`m2` 每轮往 `s3://contexta-landing/_verify/<时间戳>/` 造一批探针文档，
它们走**正常链路**进了 raw → bronze → silver → 索引，然后**永不回收**。

跑 21 次全量回归之后，`make label-check` 打出：

```
语料最大同文副本：22 份（1 是健康值）
```

单看这个数只是「有点脏」。但它撞上一条判分规则：`set(top_ids) & set(evidence_ids)`
是**交集**，所以标一条 case 必须把同文的 N 个副本**全填**，否则检索返回别的副本就判 `miss`。
而 N 每跑一次 verify 就 +1。

于是标注变成了一件做不完的事：今天填 21 个 id，明天 `label-check` 报 `partial_copy`。
**这不是标注的问题，是语料在动** —— 而一个会动的基准比没有基准更坏：
它让「分数掉了」既可能是系统退化，也可能是又跑了一次回归，而这两件事的处置完全相反。

判据一句话：**测试产生的数据，必须能被测试回收，或者被明确隔离。**
「它不影响功能」不是理由 —— 它影响的是**衡量功能的那把尺**。

（已修，但**不是靠删**：删 `_verify/` 下的资产要动 raw + silver + 索引三层，
而 raw 是只追加的审计层 —— 删了它，出事那天会发现「记录刚好缺了出事那一刻」。
所以修在服务视图那一侧：`idx.retired_asset` 退役旧的同文副本，raw/silver 一行不动。
详见「语料体检与退役」一节和坑 63。）

---
### 坑 63：「每组留最新一份」在 asset 粒度上等于什么都没退

去重的第一版很自然：按**块文本**分组，每组留最新的那个 asset，其余退役。
跑出来「5 组同文多份，待退役 107 个资产」，看着像成功。

实际留着的是 5 个**不同**的 asset：

```
×23  「第三段：结束。」                    留 doc_e8a4…
×23  「第二段：这是正文的第一句话。」        留 doc_e8a4…
×22  「错误码 E-1042 …」                  留 doc_6289…
×22  「错误码 E10420 …」                  留 doc_6289…
×22  「重启网关的步骤 …」                  留 doc_c13e…
```

问题在**退役的粒度是 asset，去重的粒度是块**。一个 asset 要么全在、要么全走，
所以这 5 个「保留者」互相把对方的内容带回来：退了 107 个，副本数几乎没降。
而报告上写着「待退役 107 个资产」—— 一个只可能对、不可能错的数字。

改法是把它当**集合覆盖**：每组缺一份，选一个资产尽量同时补齐多组。
22 份 lexprobe 的五段正文完全一样，所以 1 个 asset 就补齐 5 组，其余 21 个全退。
这才是人手工做会得到的答案。

判据一句话：**当「留下谁」的粒度比「重复什么」的粒度粗时，逐组留最必然自相矛盾。**
先对齐粒度，再谈算法。

---

### 坑 64：`hits == 3` 里那个 3 是 top_k，不是命中数

`m22` 里有一条断言：检索 span 上挂着 `retrieval.hits`，值必须等于 3。
它绿了很久 —— 因为语料里含 `E-1042` 的块正好有一堆，随便取都够 3 条。

等探针批次被退役、语料瘦下来，同一条问句只召回 2 条，断言红了。
而**检索没问题**：语料里就剩那么多。红的原因和它要验的东西完全无关。

这是「钉死一个恰好成立的值」的典型：数字对的时候不代表断言对，
它只说明这一天的数据长这样。判断方法是问一句「这个数由什么决定」——
如果它由语料决定，它就会随语料变。

改成：`0 < hits <= top_k` 且 `strategy == 本次策略`。要验的是
「span 上有没有排查要用的信息」，不是「检索召回了几条」。

### 坑 65：`object_uri[len(prefix):]` 少了 `s3://`，于是全归成一个批次

`prune` 要按 `_verify/<时间戳>/` 分批。第一版用 `spec.root`（`contexta-landing/_verify/`）
去截 `object_uri`（`s3://contexta-landing/_verify/20261207T030814/lexprobe.md`），
少了 5 个字符 —— 切出来是 `/_verify/2026...`，第一段变成 `_verify`。

于是 55 个批次目录被归成 1 个，`keep_batches=3` 判定「只有一批，全留」，
**一个资产都不退**。而报告打印的是「1 个批次目录，待退役 0 个」——
一个看起来完全合理的数字。

判据：拿真实样本跑一遍，看切出来的**中间结果**（这里就是批次名），
别只看最终那个「0」。零和「本来就没有」在输出里长得一模一样。

### 坑 66：`count(superseded) > 0` 数的是行，不是「能不能回」

`checklist` 的「回滚可用」第一版判据是：manifest ≥ 2 且 `superseded` 批次 > 0 → ok。

问题不在阈值，在**被数的东西**：`superseded` 是「它曾经 ready、后来被顶掉」，
不是「它还能回去」。`m17` 会 TRUNCATE 三张表再重灌；将来的批次回收也会连行一起删。
删完之后批次账还在，于是这个数一直是正数 —— **这一项会永远绿，而「能不能回」从来没被回答过。**
更糟的是它盖住了一个真事：写这个模块之前，根本没有代码能把 ready 切回去，
所以那时候判的 ok，是「有一堆回不去的行」。

判据：数「能回的目标」，不能数「看起来像退路的东西」。而「能回」要三个条件同时成立 ——
manifest 签字、批次在库、**行还在**（`rollback.targets()` 里 `blocked_by` 为空）。
这和坑 63 是同一类：一个词（`superseded` / 「最新」）在两种粒度上含义不同，用错一次就静默失效。

### 坑 67：闸门修了，闸门后面的默认值没修

`SourceSpec` 的 `serving` 声明为「必填、没有缺省值」—— 理由写在 `registry.py` 顶部：
这个决定不该由默认值替人做（默认 true → 测试源漏进生产索引；默认 false → 新接的真源静默不被检索）。
`load()` 里也真有一道「缺 serving 就报错」的校验。

**但 dataclass 上写的是 `serving: bool = True`。** 两道门看起来都在，实际只有一道：
谁绕开 `load()` 直接构造 `SourceSpec`（测试、迁移脚本、以后的 V2 加载器），都会拿到 `True`，
而 `True` 恰好是「静默把测试源放进生产索引」那一侧。校验函数是对的，它守卫的那个洞却一直开着。

判据：加校验的时候，顺手检查**同一个缺省值还有几个入口**。这类错的特征是「有测试、有注释、
有校验，但最危险那条路径根本不经过它们」。`SourceSpec(` 在整个工作区只被 `load()` 调用一次 ——
所以现在改是安全的，等有了第二个构造点再改就是一次事故。

---

### 坑 68：历史不在你以为的那一层 —— Iceberg 退不了，Nessie 退得动

做「回滚第三件（数据）」时先试 Trino 的 time travel，三步全反直觉：

| 试的 | 结果 |
|---|---|
| `SELECT … FOR TIMESTAMP AS OF …` 查 `silver.doc_chunk` | `NOT_SUPPORTED: Views do not support versioning` —— 它是**视图** |
| 查物理表 `sqlmesh__silver.silver__doc_chunk__…` 的 `$snapshots` | **只有 1 条** |
| 把 Nessie main assign 到 30 个 commit 之前，再跑同一句 `count(*)` | `346` → **`339`**，视图定义一字未改 |

也就是说：**Iceberg 层的历史被 SQLMesh 的 CREATE OR REPLACE 截断了**（每次重建都是一张新快照表），
而 Nessie 的 commit log 有两千多条，它记的是「这张表 → 哪个 metadata 文件」的映射历史。

如果只验到第二步就下结论，会得到「这个项目的数据退不回去」—— 而真相是
「你以为的那一层退不回去，另一层一直退得动」。

判据：**「有没有历史」这个问题必须先问「在哪一层」**。`FOR VERSION AS OF` 查不出东西，
和「没有历史」在输出里长得一样 —— 这是本项目第四次踩到同一个形状（前三次：purge 的 0 行、
retire 的 0 个待退役、nessie log 取错字段）。

### 坑 69：`assign_ref` 不带 body，所以 `make rollback HASH=` 从来没跑通过

打算复用时去读 `lakehouse/catalog.py`，发现：

```python
_http("PUT", f"/v1/trees/{kind}/{name}?expectedHash={expected}&hash={to_hash}")   # 旧
```

body 是空的。Nessie 0.110.1 回 `400 assignReference.assignTo: must not be null`。

也就是说 `make rollback HASH=…`（→ `refs rollback` → `assign_branch`）**一次都没成功执行过**。
它看起来一直有：命令在、帮助在、⚠️ 警告文案写得比谁都全，只有真正移动指针的那一行少了个 body。
平时没人走这条路，等到真需要回滚的那天才发现。

两条教训：

1. **复用不是把调用改个名字，得先证明被复用的那个真的跑得通。** 差点因为「它存在」就信了。
   这一轮本来打算自己写一遍 Nessie 客户端，写完去翻 `make help` 才发现「能力早就在」——
   如果当时就停在这里，交付的会是一个能跑的新实现 + 一个坏着的旧实现。
2. 报错说 `assignTo must not be null`，会把人引向「在 body 里加 assignTo 字段」，
   于是往 `/v2` 上试、往 `{"assignTo": {...}}` 上试，全都不对 —— **因为缺的是 body 本身**。
   报错说的是它没收到东西，不说它收到了看不懂的东西。

### 坑 70：补集的方同写反，「保护」变成了「删除」

`recycle.plan()` 里要算「删完之后还剩几个可回目标」。判断写的是：

```python
if rid in ids or b is None or b["rows"] == 0 or rid == s["ready"]:
    continue          # 「在被删集合里就跳过」
```

而调用处传的是 `all_ids - 候选`（**保留集**）。方向反了，于是保护集算得好好的，
判据却把保护当成了删除 —— 「删完就没有可回目标」这一天永远不来，硬约束形同不存在。

不是从代码看出来的，是 m26 ⑧ 抓到的：库真被删了一行，而 `plan` 说 `blocked` 是 `None`。

判据：**集合类参数在函数签名里必须带方向的名字**（`to_delete` / `to_keep`），
叫 `ids` 就等于把方向交给了调用方去记 —— 而调用方永远记不住。

### 坑 71：同名 Make 目标不是冲突，是静默覆盖

上一轮加了 `rollback:` 目标（服务回滚 CLI），而 `infra/Makefile` 更下面就有一个
`rollback:` 指向 data-model 的分支级回退。Make 只打一行 warning：

```
Makefile:434: warning: overriding commands for target `rollback'
Makefile:222: warning: ignoring old commands for target `rollback'
```

然后**静默地**只保留后一个。于是 `make rollback ROLLBACK=list` 跑的是分支回退的用法检查，
输出「用法：make rollback HASH=<hash>」—— 看起来像参数写错了，而真正的原因是那个目标根本不是我写的。

`make help` 里也只有一个 `rollback`（后者的文案），一切看起来都正常。

判据：**加目标之前先 `grep '^名字:'`**。Make 里同名不是「合并」，是「后写的赢」。
现在服务回滚叫 `svc-rollback`，分支回滚保留 `rollback` —— 两个都带 `rollback` 的东西
不该共用一个名字，因为它们的语义完全不同（一个是退服务三件套，一个是把整个湖仓拉回一刻）。

### 坑 72：恢复动作的输入必须是「回滚前的样子」，不是「现在什么样」

`m25_rollback.py` 的 FATAL 分支原本是：

```python
except Exception as e:
    cleanup(snapshot())      # ← 用此刻的状态去恢复
```

它有个致命前提：此刻的 ready 是正常的。而 ⑨⑩ 中途炸掉时，此刻的 ready 恰恰是**探针批次**。
于是 cleanup 先把探针删了，再按快照把它「升回 ready」—— UPDATE 命中 0 行，
库里就一个 ready 都没有了。

症状不在 m25 里：下一个跑 m13/m14 的 DoD 会红成一片，而它们什么都没改。

修法是把起始状态提到模块级 `ORIG`，FATAL 时用它。判据：
**恢复函数读「目标状态」，不读「当前状态」** —— 快照在出错那一刻就已经不是原状了，
拿它当恢复依据，等于把错误也一起恢复。

### 坑 73：清理条件写的是「我以为它长什么样」

`m25` 的 cleanup 按 `embedding_model = PROBE_MODEL` 删探针批次。但 ⑨ 造的那个 lag 批次是
`INSERT … SELECT … FROM 原批次`，它**继承了原批次的 embedding_model**，于是这条条件漏掉它，
每次跑 m25 就往库里剩一个 144 行的孤儿批次。

症状不是报错，是 `idx.chunk_lexical` 的行数比语料多出一倍 —— 而「索引变大了」在报告里
不显眼，它只像语料在长。和 corpus 那边 22 份探针副本是同一个病。

修法是再加一条按 **id 前缀**删。判据：**清理条件优先按「我给它起的名字」，
不要按「它继承来的属性」** —— 继承来的东西有多个来源，而你只想到了一个。

### 坑 74：参数被忽略时不报错，结果看起来是对的

`catalog.commit_log(ref, limit)` 把 `maxRecords` 透传给 Nessie 的 v2 `/history`，
而实测这个参数**不生效**：要 3 条也返回两千多条。于是 `nessie.log(3)` 不是「慢」，
是「打出一屏」，而人在满屏 `Update ICEBERG_TABLE sqlmesh__silver…` 里找不到要看的那一条。

这类错最难受的地方：**不报错，结果看起来是对的**（确实包含了那 3 条，只是还多了两千条）。
判据只能靠数返回条数 —— 所以 `nessie.log()` 在 Python 侧再切一刀。

顺带一个同源的小错：第一版写「v2 的 log 端点是 404，所以只能用 v1」。
实际是**端点名不同** —— `/v2/trees/{ref}/history` 有，`/v2/trees/{ref}/log` 没有。
按「v2 没有历史」去推理，会得到「历史必须走 v1、版本混用不可避免」这个看起来很有道理的结论，
而真相是「我把 history 记成了 log」。

### 坑 75：`doc_text` 是**版本流水**，直接切它等于宣布「所有历史版本都是当前内容」

改成真实语料之后，第一次「改一篇文档发 v2」就露了馅：`silver.doc_chunk` 对同一份文档
同时存在两版内容 —— 索引里既有 v2 的 `ramp 10,50,100`，也有 v1 的 `ramp 5,25,100`。
检索命中哪一段看运气，而**没有任何一条断言会红**。

根因在表语义：`bronze.doc_text` 的主键是 `asset_id`，而 `asset_id = sha256[:16]`，
它是**内容指纹**。一份文档改一次内容就是新的一行，所以那张表回答的不是「现在有哪些文档」，
是「存在过哪些内容版本」。`doc_chunk` 写的是 `FROM bronze.doc_text` —— 于是每个历史版本
都被切成块，而块自己不知道「我这一版已经不是当前版了」。

修法不是去重，是**切之前先问一句「这版还是当前版吗」**：

```sql
JOIN iceberg.silver.doc_object AS o
  ON o.source_id = t.source_id AND o.object_uri = t.object_uri
 AND o.current_asset_id = t.asset_id
```

`doc_object` 是「一对象一行」的当前态投影（`INCREMENTAL_BY_UNIQUE_KEY (source_id, object_uri)`）。
历史没丢，还在 bronze 里；要它回来，把 `current_asset_id` 指回去就行。

**为什么合成语料上永远发现不了**：那些文档从不更新（或者干脆更新成完全不同的第 N 号文档，
肉眼一看就是两条）。真实手册只改一段，两版并存的样子**非常像「正常的两条不同内容」**。

代价是多了一个「必须先跑到的上游」：新对象进了 `doc_text` 但 `doc_object` 还是旧态时，
JOIN 一行都匹配不上，切片 silently 变成 **0 块** —— 而这个症状长得像切分算法的 bug
（`m9` 就是这么红的，修法是在 restate `doc_chunk` 之前先 restate `doc_object`）。

### 坑 76：回滚报告说 `complete`，4 秒后写入者把引用推回去了

三件套真跑一遍，报告干净：

```
parts = {'pointer': True, 'index': True, 'data': True}   data_lag = False
```

但 Nessie 的 commit log 上，回滚之后 **4 秒**又出现一条
「Update ICEBERG_TABLE sqlmesh__silver…」—— 常驻的 dagster 定时作业照常写了自己的那一批，
`main` 就从「你退回去的那个 commit」被推到了最新。**回滚是对的，回滚之后的世界不是。**

这里没有 bug 可修，只有一个必须承认的事实：**`assign` 移动的是一个引用，而引用是共享的写入目标。**
你退它，别人进它。所以「数据侧回滚」真正需要的不是更聪明的 rollback，是两条纪律：

1. **回滚窗口里得有办法停写入者**（本地是 `docker stop ctx-dagster-daemon`；生产是暂停该环境的
   schedule，不是停整个调度器 —— 停整个会把不相关的源一起赔进去）；
2. **`data_lag` 要能被单独修**。三件套跑完不是终态，隔一分钟可能又 lag 了，
   而「重跑一遍回滚」会把指针和索引再动一次（它们是幂等的，但没有理由为了一件坏事动三件）。

所以加了 `align_data()`（`make svc-rollback ROLLBACK="align-data"`）：**只动数据那一件**，
打 `pre_align_*` tag（不然连回程票都没有），并且**记账失败只 warn 不抛** ——
`assign` 已经生效，账没记上比拒绝执行要好：事实优先于解释。

顺带一个真踩了的坑：记账的 INSERT 写错列名（`release_id` 不存在）当场抛异常，
于是第一次 `align_data` 的结果是「数据已动、账没记上、调用方以为全失败」。
第二次跑报 `already_aligned` 才证实。**最坏的组合是「做了但看起来没做」**，不是「没做」。

### 坑 77：SQLMesh 的物理层和虚拟层可以是两个世界，`plan` 还说没变化

`m9` 一直红在「探针文档恰好切出 3 块　实际 0 块」，而同一条 SQL 手写在 Trino 里跑得有 3 块；
`--restate-model silver.doc_chunk` 明说 `[full refresh (588 rows)]`，可查视图还是 582。

把两层拆开看才发现问题不在数据，在**指向**：

| 看的东西 | 结果 |
|---|---|
| `iceberg.sqlmesh__silver.silver__doc_chunk__2702960575` | **588 行**，含最新两份探针 |
| `SHOW CREATE VIEW iceberg.silver.doc_chunk` | 指向 `…__3402266522`，**582 行** |
| `state._environments` 里 prod 的 `doc_chunk` | version = **2702960575** |
| `sqlmesh plan prod` | **No changes：project files match the prod environment** |

也就是：**state 认为环境已经是新版，物理表也对，只有那个视图还指着旧表。**
而 `--restate-model` 只重跑物理层、不碰虚拟层，所以它会一遍遍把 588 行写进正确的地方，
然后你查视图永远看到 582 —— 一个永远不会好、也永远不会报错的循环。

修法不是手改视图（那是绕过工具），是**逼工具重建一次虚拟层**：做一个 metadata 变更
（这里是改 `MODEL(description …)`），`plan` 就会打出
`Updating virtual layer 100% • 2/2 — Virtual layer updated`，视图随之指到新表。

教训写在判据上：**「模型跑完了」和「查得到新数据」是两句不同的话。**
凡是「模型重建过之后断言还红」，先去比对 `state` 里的 version 和视图指向的物理表 ——
差一个后缀就是这件事，不用再查 SQL。至于为什么会在 promote 那一刻没更新成功，
最可能是当时 `main` 正在被回滚/assign 反复移动，Nessie 上的视图重建撞了冲突；
这类「工具自己状态打架」的故障，症状一定长在下游，且一定不报错。

### 坑 78：两条断言共享同一份可变状态，靠默认值碰巧同时绿

给索引加 `serving` 白名单之后，`m13` 里两条**完全不同**的断言轮流红，每次红的都是对方：

| 断言 | 它要的 ready 批次 |
|---|---|
| ⑧ 语料没变时再跑一次是**空转** | 上一步刚用**同一组开关**建过 —— 所以最后那次 `build()` 必须和 ⑦⑧ 一样带 `include_test_sources=True` |
| ⑩④ 当前 ready 批次里**没有测试源** | ready 必须是**默认开关**（生产视图）建出来的 |

⑧ 的 `build(force=False)` 用默认开关 → 输入集变了 → 不空转 → ⑧ 红，但 ⑩④ 绿（因为顺手建了
一个干净批次）。把 ⑧ 改成传同一个开关 → ⑧ 绿，但 ⑩④ 红（ready 换成全貌批次了）。
**它们争的是同一个全局量**，而在这个量上「先谁后谁」决定了哪条红 —— 于是「修一条红一条」
看起来很像个玄学。

根因不是开关，是**断言之间通过数据库互相写**（`idx.index_release` 的 `state='ready'`）。
两条独立的检查不该共享可变状态；但这里躲不开 —— ⑩④ 问的就是「库里那一份」。

能做的只有把顺序写成显式契约：**⑧ 用自己的开关验幂等，验完 ⑩ 之前先把 ready 换回生产视图批次**，
并在代码里写明「这一步本身就是断言的一部分：生产的 ready 必须由默认开关建出来，
不能靠某个人记得传参数」。判据：**凡断言读全局状态，先问一句「谁在我之前写过它」**。

### 坑 79：「红色说明语料变真了」—— 一组按时爆炸的断言，得逐条翻转

换真语料那天，`make verify` 一口气红了 **7 条**，而且没有一条是代码坏了：

| 位置 | 断言原文 | 为什么红 |
|---|---|---|
| m16 ⑦ | 「语料以合成内容为主」 | 语料真的不合成为主了 —— 它自己写着「如果这条红了，说明语料变真了，那时该把 5pt 的评测补上」 |
| m19 ⑤ | 「未标注被如实暴露（n_unlabeled > 0）」 | 金标集 41/41 标完了，未标注 = 0 |
| m19 ⑦ | 「这 2 条…没有一条真的填了 evidence_ids」 | 33 条填了锚点 —— 附注还写着「哪天这里不是 0，说明有人开始标锚点了」 |
| m21 ② | 「没有基线 → insufficient_evidence」 | 首次发布死锁被改成判绝对下限 |
| m21 ⑦ | 「真金标集上 top_k_hit_rate 是 None」 | 它有值了（0.697） |
| m24 ② | 「include_retired=True 时能看到全量」 | 全量差集被上层的 `serving` 白名单吃掉了（两道闸） |
| m15 ⑥ | 「top-1 与查询相关」 | 真语料 + mock 编码器下正解分低于噪声上界 |
| m9 ④ | 「每份文档 block_count == chunk 行数」 | 切片改成只切当前版本后，被顶替的历史版本 `block_count=16 / chunks=0` 变成了「正常」 |

这些断言里，有几条是**故意写成「等条件变了就红」的体温计** —— 那是对的，它们如期响了。
问题在别处：**没人写「到期怎么办」**。于是到期那天，七条红混在一起，
其中三条真正的含义是「把判据翻转过来」，两条是「把证据换成构造输入」，
一条是「把默认关掉的那道闸显式打开」，一条是「承认编码器的上限」。
**七条红长得一模一样，处置方式七种**，而当时的上下文里没有一条能区分它们 ——
唯一能区分的是每句断言下面那行 detail，而 detail 只在红了之后才被读到。

事后总结出两条可操作的做法：

1. **凡「到期即红」的断言，必须同时写下到期动作**，并且写成**同一句里能看懂的动作**：
   「红了说明语料变真了 → 那时把 5pt 评测补上」是可读的；
   「未标注 > 0」这种只描述现状、不写下一个动作的，到期就是纯噪声。
2. **能用构造输入证的，就不要拿真实数据的状态证。** m19 那条「未标注会被如实暴露」
   改成喂 `summarize()` 三条已知终局（hit / miss / unlabeled），从此和数据进度无关；
   m21 那条「核心指标缺失 → 没法比」改成构造一份 `top_k_hit_rate=None` 的报告。
   **判据：断言的稳定性应当与它所依赖的外部进度解耦**——除非它本身就是那道闸。

3. **断言的口径必须跟着实现的口径走，否则它验的是另一个模型。** m9 ④ 用的是
   「全量 doc_text 对 chunk」，而切片已经改成只切当前版本 —— 于是它会对着一份
   **被顶替的历史版本**说「16 块对不上 0 块」。补的配套断言才是真正有判别力的那条：
   **被顶替的历史版本一条 chunk 都没有**（只留原来那条，把 JOIN 删掉也照样绿）。

---

### 坑 80：DoD 收拾了自己拉的 run，没收拾自己的**子进程**

`m10`（定时真会跑）起一个临时 daemon、验完再收。收得挺仔细：取消这个窗口里所有
`STARTED/QUEUED` 的 run。但它漏了一半 —— **进程**。

漏的方式很隐蔽。`subprocess.Popen` 默认让子进程留在同一个会话里，而 dagster 的
code server 会自建会话，于是 `proc.terminate()` 只杀掉 daemon 本体，跑 job 的那几个
`dagster api grpc` 活下来，继续发 daemon 心跳、继续按 `* * * * *` 每分钟排一个新 run。
`max_concurrent_runs=1`，队列只进不出 → **第一个跑不完的 run 把门焊死了**。

症状长在**下一次**运行里，而且长得完全不像「m10 漏杀」：

```
⑤ 等 run 448c6ad9 跑完
  FAIL  run 终态是 SUCCESS　实际 None
（收尾：取消了 9 个没跑完的 run，避免堵住队列）
```

单跑 `make verify-schedule` 永远绿，因为上一轮的残留早被别的东西顺手带走；
只有全量回归（上一轮刚跑完）才红。2026-12-07 这一轮就是：14 个 run 每分钟排一个，
一个都没跑，查了两轮才从 `pgrep` 里看出宿主机上还挂着两个孤儿 code server。

修法三层，缺一层都还会复发：

1. `Popen(..., start_new_session=True)` —— 让 daemon 自成进程组，收尾用 `killpg`；
2. **收尾仍要按进程名再扫一遍** —— code server 自建会话，`killpg` 够不着它，
   快路径之外必须有兜底；
3. **起之前也扫一遍，并把「现在零残留」写成断言** ——「同时只有一个 daemon」
   这件事得由脚本保证，不能靠人手记得。

判据：**收尾要带走的不是「我拉起的那个进程」，是「我拉起的那个东西的所有后代」**；
以及「我制造的状态」和「我制造的进程」是两笔账，别只记一笔。

### 坑 81：三十项全绿，而服务自称的那个版本不存在

上面那条记的是「进程」。这条记的是**另一本账：我制造的状态**。

`m17`（索引可重建性）为了证明「旧批次里没有独占信息」，真的 `TRUNCATE`
`idx.chunk_lexical` / `chunk_embedding` / `index_release` 三张表。它清楚自己会
「销毁历史批次」，并且把这个代价写进了 docstring —— 一句很合理的话：
「这个测试的语义就是假设一台新机器，而一台新机器上确实什么历史都没有。」

漏掉的是**当时的**那一批。指针绑的那个批次也被一起清了，而它**不可重建**：

> 批次号 = hash(数据版本 : 语料指纹 : 编码器)，其中「数据版本」是 Nessie main，
> raw 落过一批新数据它就是新的。

于是每跑一次全量回归，服务就进入「自称有一版、检索什么都返回不了」的状态。
这个状态持续了不止一轮，期间：

| 检查 | 结论 |
|---|---|
| `make verify`（30 项） | **全绿** |
| `make checklist` | ✗ 回滚可用 —— 指针悬空 |

两者可以同时成立，因为 **checklist 故意不进 `verify`**（它必然有阻断项，
天天红的 DoD 会教育所有人「红是正常的」）。这个决定本身是对的，
坏的是没有补上「那就让 verify 里有一项看这件事」。

两个都错不了的地方合起来就是一个盲区：

> **「某项故意不进回归」和「没有任何一项在看」是两件不同的事。**

修法是三层，和坑 80 是同一个形状：

1. **`m17` 收尾续接**（`rollback.restore_release()`）：清空 → 重建 → 指针续接到
   此刻真实在服务的那一版。写 `service_rollback(outcome='restored')`，
   `components.eval_evidence = inherited` —— 它**不是发布**，声明的是「实际在跑什么」；
2. **断言写在修之后**：先断言「悬空了」再修，这一组会永远留一条假红；
3. **新增 `verify-release-state`（m27）**：`state()` 不许 dangling、链条逐环闭合、
   **并且造一个悬空指针验「闸真的会动」**（反事实，用 `finally` 保证复位）、
   以及「不需要复原时 restore 什么都不做」。

`m17` 的 ⑤ 组现在是 `17/17`，`m27` 是 `13/13`。清单从「3 通过 / 1 待定 / **1 阻断**」
变成「3 通过 / 2 待定 / **0 阻断**」。

**续接修不了的那一半，不要假装修了**：清空之后一个 superseded 批次都不剩，
所以 checklist 的「回滚可用」从 ✓ 掉到 ⚠（「没有一个能回去的版本」）。
那是事实 —— 退路被烧掉了，要恢复只能真发一版。**续接只修指针，不修退路。**

判据：**一个测试如果会破坏生产状态，它必须自带复原，而且复原动作要有账**。
「我制造的状态」也是一笔账 —— 和进程、和 run 一样。

> 这一条的修法在 2026-12-08 被推翻了。上面那句「续接只修指针，不修退路」
> 当时被当成**代价**接受了，其实它是**缺陷**：见坑 83。

### 坑 83：续接是「补」，不是「复原」—— 补出来的东西和被销毁的不是一回事

坑 81 的修法（清空 → 重建 → `restore_release()` 续接指针）让 30 项 DoD 全绿、
清单 0 阻断。它看起来把事情办完了，实际上把代价挪到了没人看的地方：

| 被销毁的 | 续接补回来的 | 一样吗 |
|---|---|---|
| 指针指向的那个批次 | 新建一条 `rel_*_r*` manifest，指向重建出来的批次 | 内容一样，**版本不是同一个** |
| 所有 superseded 批次（回滚的退路） | **什么都没补** | ✗ |
| 上一版发布的 manifest | 变成墓碑（「指向的批次不在库里」） | ✗ |

于是每跑一次全量回归，`ops.release_manifest` 就多一块墓碑、少一条退路。
实测跑了一轮之后：**5 份 manifest，4 份是墓碑；可回目标从 1 个变成 0 个**。

而 31 项 DoD 照样全绿 —— 因为 m18 / m25 / m26 全部**自带 fixture**，
一行真实历史都不读。这不是假绿，是真的绿；绿的原因恰恰是**没有任何一项在看退路**。
坑 81 的判据在这里又长了一层：

> 「某项故意不进回归」和「没有任何一项在看」是两件不同的事 ——
> 而**「有一项在看」也不等于「它在看的是你以为的那件事」**。

最锋利的时序是这样的：

```
上午  make release  →  发 R_n，唯一的退路是 R_{n-1}
下午  make verify   →  m17 TRUNCATE 全部批次，R_{n-1} 的索引永久消失
                      （重建不出来：它绑的是旧的 Nessie commit，数据已经往前走）
傍晚  R_n 出问题    →  可回目标 0 个，无处可回
```

**发布出问题最常见的时刻，就是发布后那一小时** —— 而那正是退路刚被烧掉的时候。

两条原来的路都不划算：独立 schema 要改 `build()` 签名和所有读路径，
还多出一条不变量「服务读哪个 schema」；`DESTRUCTIVE=1` 默认跳过等于承认
这条总探针日常不验。**还有第三条：拷一份 → 清空 → 重建 → 比对 → 原样放回。**

语义一字不改（该清的还是清，「清空后查不到任何东西」那条照样靠真 TRUNCATE 才证得出来），
变的只是代价 —— 从**永久销毁**变成**临时占用**。而且**比重建便宜一个数量级**：
m17 本来就要重算全部 embedding，拷贝只是搬字节。

三个配套，缺一个这个方案自己就会变成新坑：

1. **残留闸**：起手先查 `idx.keep_*`。在 → **拒绝开始**（退出码 6）。
   因为那意味着上次崩在「清空」和「放回」之间，`keep_*` 是三张表唯一的副本，
   再清一次就把它覆盖了。闸不能只是个报错，所以配 `make index-restore`。
2. **放回是一个事务**：TRUNCATE + INSERT 要么全成要么全不成。
3. **快照必须在放回之前拍**：放到 `finally` 之后拍，⑤ 比的会是「备份和它自己」——
   永远相等，等于没比。这是这条修法里最容易写错的一行。

判据：**一个会破坏生产状态的测试，必须让生产状态在它结束时逐字节回来。**
「差不多回来了」不算 —— 退路少一条，就是少一条。而「补一个替代品」也不算：
补出来的版本号不同、来源不同、退路没有，它只是让检查变绿了。

**新断言也必须能红**。`⑥` 那一条判据是「可回目标数**相等**」，不是 `> 0` ——
`> 0` 挡不住「从 3 个烧到 1 个」。反事实实测过：按旧做法走一遍，
可回目标从 `['rel_20261207_101110_r02c36']` 变成 `[]`，这条会红。

### 坑 85：「纯函数」不是注释里声明的，是把依赖打成炸不响之后才成立的

清单的五项原来都是「取数 + 判定」缠在一个函数里。于是它**没有判据可言** ——
只能跑一遍、看一眼、觉得合理。而「人看一眼」是审阅，不是判据：
审阅一次只看得到一个世界（库里此刻恰好长什么样），而清单要回答的是
「换个状态它还判得对吗」。索引落后于数据、指针悬空、权限给多了 ——
这些状态不会自己出现，等它们真出现时，你希望这份清单**早就**被验过。

拆成 `collect_*()` / `judge_*()` 之后，判定层能拿构造的 `facts` 直接跑。
但「纯函数」这三个字最容易变成一句注释 —— 写上去看着对，实际上某个 judge
顺手调了一句 `lx.pg_conn()`（比如「就差一个字段」），谁也不会发现。

所以 `m28 ②` 的做法是：把 `lx.pg_conn` / `psycopg.connect` / `rb.state` /
`rb.targets` / `eg.gate` 全打成「一调就抛」，再把 22 个用例跑一遍 —— 全过才算纯。
**反事实实测过**：给 `judge_cost` 偷偷加一句 `lx.pg_conn()`，② 当场报 3 条红。

判据：**一个性质如果能在运行期被打破，就必须在运行期被打一次。**
写在注释里的约束，强度等于零 —— 因为违反它的人不会读到那段注释，会读到的是
别人的代码里的下一句 `lx.pg_conn()`。

顺带两件同源的事：

**① 取数失败要分两种，判据是「还剩什么能判」。**
- 还剩一半能判（读不到 Nessie，但「声明块数 == 实际行数」照样可比）→ 记成一个**事实**，
  判 warn（「这一项判断不了」）
- 什么都不剩（`rollback.state()` 自己炸了）→ 让它抛，`run_all()` 兜成 blocked

把「不知道」判成「有问题」，会让人去修一个可能没坏的东西 ——
同坑 82：回滚窗口里有写入者不该记成 failed。反过来把「没跑起来」判成 warn 也不行，
warn 是「判断不了」，处置是「等人去判断」；「没跑起来」的处置是「等人去修」。

**② 判据不随结论变。**
同一个 check 在 ok 分支和 blocked 分支原来写的是两句略有差别的话
（ok 那句多一个「且声明行数 == 实际行数」）。读者没法拿两行对照 ——
因为摆在他面前的两行说的不是同一件事。**判据回答的是「这条判断在比什么」，
而比什么是固定的；变的只有比出来的结果。**

### 坑 86：「留最近 N 个」没说清是**每个源**留，还是**全局**留

`refgc` 第一版的保护集是「最近 KEEP 个接入锚点」，按时间倒序取全局前 20。
写完跑一遍，报告写着「保护了 20 个」—— 看起来很保守、很安全。

而当时库里 691 个 tag 里有 **421 个来自 `seed_verify`**（每跑一次 DoD 就造一批探针），
它们是**最新的**。于是全局前 20 个**全是 verify 的**，四个生产源的回程票一个不剩，
全部落在候选里。报告没有任何一行看起来不对。

两个坑叠在一起才这么难发现：

1. **`keep` 的粒度漏了。** 「留最近 N 个」这句话里没说清「哪个范围里最近」。
   保护的理由是「**这个源**最近那几批最可能要用」—— 理由里带着「这个源」，
   粒度就必须是「每个源」，而不是「全库」。**保护集的粒度要和保护理由的粒度一致**，
   否则理由成立的地方和实际生效的地方是两个范围。
2. **报告只报总量，不报分布。** 「保护了 20 个」和「保护了 20 个，其中 20 个来自
   `seed_verify`、0 个来自生产」是两条完全不同的消息，而当时的输出只说得清前一句。

所以修法不是把 20 调大，是两件一起改：按源分组取（`buckets[src][:keep]`），
并把 `by_group` 摆进报告 —— **「哪个源留了几个」从隐含假设变成一列**。
`m29 ③` 用「verify 5 个、生产 3 个，keep=1」构造出这个局面，
断言「生产源最新那个也在保护集里」；全局取最近的实现过不了这一条。

同源的还有 `m26` 那条：保护集从「最近 keep 个 superseded」改成
「最近 keep 个**有发布签字的**」—— 也是「理由变了，粒度没跟着变」的另一种长相。

**顺带记一笔这次真正的产出：`safe` 档可删 0 个。**

第一反应是「工具没干活」。真看下去才知道这是**结论**而不是 bug：
689 个锚点全被 `ops.run_evidence.detail->>'tag'` 指着，删任何一个，
那条审计记录就永久不可重放（`hash` 不能当 ref 用）。
所以这个入口的价值不在「删了多少」，而在三笔分开记的账：

| 账 | 今天 | 指向的动作 |
|---|---|---|
| `reclaimable_now` | 0 | 删（立刻可做） |
| `blocked_by_evidence` | 689 | 定保留期（人做的决定） |
| `orphan_evidence` | **32** | 查事故（已经发生了） |

第三笔是顺手量出来的：**32 条证据指着已经不存在的引用**。也就是说「拿
`detail->>'tag'` 去读那一批」这条路，在 721 次里**已经失败过 32 次**，
而在此之前没有任何代码同时看「证据」和「引用」两边 —— 所以它一直不可见。
**一个数字看不见，不是因为它是 0，是因为没人把它算出来。**

> 上表是当天上午的快照。DoD 每跑一轮就多一批 tag —— 同日收盘时已是
> **792 tag / 790 挡 / 32 欠账**，口径一字未变。这类数只要还在动，
> 抄进文档时就该带上时间，否则下一个人会拿它当基准去比。

### 坑 87：降级路径是设计好的，所以「配置没传到」永远不会红

待办 9 一直写着「通道是通的、格式也对了，只缺一个真实 webhook 地址」。
2026-12-08 去看了一眼 `docker-compose.yml` —— `dagster-daemon.environment` 里
**根本没有** `CONTEXTA_ALERT_WEBHOOK`。

也就是说：哪怕有人在 `infra/.env` 里认真填了地址，**容器里的告警也永远不会发**。
票「待办」本身把问题诊断错了 —— 缺的不是地址，是那条把地址送进去的路。

为什么一直没被发现，值得单独记一条：

1. **宿主机上是通的。** `make verify` 走 `WITH_ENV`，它会 `. infra/.env`，
   于是 m11 里所有 webhook 断言都绿 —— 它们验的是「`deliver()` 拿到地址之后会不会发」，
   而生产里那个 `deliver()` **拿不到地址**。两件事，只验了前一件。
2. **降级是设计好的，而且是必须的。** 没有 webhook 时只落文件 ——
   这是文件头写明的意图（文件是地面真相，IM 会被刷掉）。所以「没发出去」不是错误，
   是**合法行为**：不抛异常、不记 ERROR、不红。
   一条永远走降级分支的链路，从外面看和「一切正常」长得一模一样。

这就是这类坑的通用长相：**凡是「失败也能优雅降级」的地方，都要有一条断言证明
「主路径真的被走到了」** —— 否则降级会安静地吃掉配置错误。
同族但不同层的有坑 4（改了名字没改值）和「参数被忽略」（`maxRecords` 不生效，
结果看起来是对的，只是多了两千条）：一个在值、一个在传输，这一条在**注入**。

三类长相，处置完全不同，必须先分：

| 长相 | 症状 | 怎么发现 |
|---|---|---|
| 压根不知道要配 | `.env` 里连空的占位都没有 | 结构断言：变量名出现在 compose |
| 配了但没传进去 | 宿主机通、容器不通 | 结构断言：`daemon.environment` 里有它 |
| 传进去了但值错 | 发了，对端 404 / 401 | 自检命令真发一条 |

前两类只能靠**读配置的结构**发现，跑多少遍运行时都看不出来 —— 所以 m11 ⑧ 是
`yaml.safe_load(docker-compose.yml)` 之后查 `environment` 里有没有那两个键，
而不是再跑一次 `deliver()`。
第三类跑不出来，只能真发：`make alert-test` 用一条假告警走真 `deliver()`，
三种结果分三个退出码（没配 2 / 发失败 1 / 成功 0）。
**「没配」必须单独一个码** —— 它和「配了但发不出去」要做的事完全不同：
一个去找地址，一个去改地址；混成一个失败码，人会先去怀疑代码。


### 坑 88：门槛拿 top1 的分布定，却用来筛 top50 的每一条

待办 36 说「融合是负增益，原因是等权 RRF 前提不成立」。切完 dev/holdout 之后，
先撞上的是另一个东西。

**第一节：量纲错配。**

`DEFAULT_CUTOFFS['vector'] = 0.20` 的来历写得很清楚：实测「语料里不存在的查询」
top1 在 0.0000~0.1326，「真实命中的查询」top1 在 0.3078~0.5000，0.20 落在那道空隙里。
**这是 top1 的分布。**

但代码里它被用来逐条过滤：

```python
if score < cutoff:      # ← 对 top50 里的每一条
    continue
```

于是一个真实查询「备份怎么恢复」，向量分是
`0.201, 0.193, 0.149, 0.149, 0.126 …` —— **只有第 1 名过线**，其余 49 条全被丢掉。
第 2 名 0.193 明明远高于噪声上界 0.1326，还是被当成噪声，因为它是「第 2 名」不是「top1」。

后果：融合只拿到 1 条向量候选，退化成「一条向量结果 + 若干词法结果」。
实测这一条就值 9pt（dev 上 `cutoff 0.20 → 67%`，`cutoff ≤ 0.10 → 76%`）。

判据：**用分布量出来的阈值，只能用在那个分布的样本上。**
top1 的阈值管 top1，管不到第 30 名 —— 那不是「严格一点」，是问错了问题。

修法是把门槛改成**查询级**（`cutoff_scope='query'`）：只看 top1，
它过线就整路放行，不过线就整路清空。这不是放松门槛 ——
一个真的不存在的概念 top1 只有 0.08，整路照样清空，`m16 ④` 的「融合后 0 条」仍然成立。
**变的是「谁跟谁比」，不是「门槛多高」。**

**第二节：基准选错了，于是整条待办的结论方向是反的。**

「hybrid 比 vector 低 15.2pt」这个数，基准是**无门槛的 vector**。
而那个 vector 命中率 92%（holdout）的原因是：**它永远返回 k 条，永远不拒答**。
拿它当基准，任何有拒答能力的模式都显得差 —— 而「问库里没有的东西，它一本正经地编」
正是这个系统最该避免的失败（`evaluate.py` 文件头写的）。

把门槛下移到检索层让单路也能说「没有」之后，实测：

| 模式 | dev 命中 | dev 拒答 | holdout 命中 | holdout 拒答 |
|---|---|---|---|---|
| vector（有门槛） | 67% | **80%** | 75% | **100%** |
| hybrid | 67% | 40% | 75% | 33% |

命中率逐条相同，拒答率 hybrid 低 40~67pt。**hybrid 能拒答靠的是那道门，不是融合。**

判据：**比较两个模式之前，先问「它们能给出的答案集合一样大吗」。**
一个「可以说不」的模式和一个「必须说点什么」的模式比命中率，
等于拿「有底线的人」和「什么都敢答应的人」比完成率。

**第三节（顺手记的，同类）：参数被收下但没人用。**

`ev.run(mode='vector', fusion_kwargs={'cutoffs': {'vector': -1}})`
这个调用在修 `_gate_by_top1` 之前是**静默无效**的 —— 单路不走 `fuse()`，
参数收下、没人读、不报错。于是「关掉门槛」的反事实实验其实没关，
读出来的数是「开着门槛的 88%」，结论会反着读。
同族：坑 87（配置没注入）、坑 4（改了名字没改值）。这一条在**接收端**：
函数签名收了一个它不会用的参数，比不收更坏 —— 收下等于承诺。

顺带一条设计上的取舍：自检**不写**真实的 `failures.jsonl`，写到临时目录。
在值班记录里留一行「其实没出事」的告警，会让下一次归因多花十分钟 ——
**地面真相被测试污染，比没有被污染更难查。**

### 坑 89：换模型的开关，在容器里读不到（和坑 87 一个模子）

整理「换真嵌入」清单时顺手查了一件事：`CONTEXTA_EMBEDDING_MODEL` 到底有几处在读。
答案是**一处在读、零处在配** —— `serve/embedding.py` 里 `os.environ.get` 那一行，
`.env.example` 没有这个键，`docker-compose.yml` 也没有。

今天无害（只有一个编码器，变量是空转）。换模型那天它会这样：

```
宿主机 make index        → get_embedder() 读到真模型 → 建批次 A（真向量）
容器里 build_index 定时跑 → get_embedder() 读不到 → 建批次 B（mock 向量）
```

两个批次号不同（模型名进了 `release_id_for` 的哈希），所以 B 会正常建出来、
正常把 A 顶成 `superseded`、正常把 `ready` 指针指向 B。服务继续按字面相似答，
`idx.index_release.embedding_model` 上老老实实写着 `mock-hash-v1` ——
**没有任何一处报错，也没有任何一条断言会红**，因为「用 mock 建批次」是完全合法的行为。

判据：**「换模型 = 新批次」这个保护只防新旧混用，防不了「新模型根本没生效」。**
批次号隔离解决的是「两批向量混在一张表里」，而这里的问题是「只有一批，只是它不是你以为的那一批」。

修法：compose 透传 + `.env.example` 立字据 + `m15 ⑧-b` 三条结构断言。
和坑 87（告警地址配了但没传进容器）同源 —— 那条的教训是「降级路径是设计好的，
所以配置没传到永远不会红」；这条的教训更狠一层：
**当「配置没生效」和「配置生效了」走的是同一条代码路径时，只有结构断言抓得住。**

### 坑 84：`idx.*` 是一份共享索引，`ops.release_pointer` 才是按 env 分的

改完 m17（坑 83），指针从「指向 ready 批次」变成「指向一个 superseded 批次」，
然后 `m26` 立刻把那一批**回收掉了**。prod 的指针还在，指向一个没行了的批次。

根因在 `recycle.plan()` 的保护集：它只查**当前 env** 的指针。

```python
ptr = conn.execute("SELECT release_id FROM ops.release_pointer WHERE env = %s", (env,))
```

而 `idx.*` 是**一份**索引，`ops.release_pointer` 才是按 env 分行的 ——
`m25` / `m26` 用的是 `env='verify'`，生产指针在 `env='prod'`。
于是「以 verify 身份跑回收」= 「把 prod 正在用的批次当垃圾删掉」。

这个洞一直都在，只是以前被另一条规则顺手挡住：旧 m17 之后指针指的就是 ready 批次，
而 ready 本来就在保护集里 —— **两条路保护的是同一个 id，看不出差别**。
m17 一改成「原样放回」，差别立刻显形。

判据：**回收的单位是「共享的索引」，不是「某个环境的索引」。任何一处指针在用的批次，
谁都不能删。** 一处指针算一份资产，而资产是共享的。

更一般的：**当一个变量（`env`）出现在系统的一半而不出现在另一半，两半之间的映射就是漏洞。**
`idx.*` 不带 env、`ops.release_pointer` 带 env —— 这个不对称本身就是 bug 的形状，
只是要等到「两边的值恰好不同」那天才发作。

反事实断言（`m26 ⑪`）必须写成两段，缺一段就是摆设：

1. 造一个**别的环境**的指针 → 断言该批次进保护集、不在候选里
2. **把那条指针拿掉** → 断言同一个批次立刻变候选

只有第 1 段的话，它可能被别的规则顺手挡住（正是坑 84 当初被藏起来的方式）；
第 2 段才回答「挡住它的到底是不是指针保护」。

改完坑 84，`m26 ⑧` 立刻红了 —— **同一天踩的第二个「到期即红」（坑 79）**：

```
⑧ 原来：造 1 个 fixture + 1 份 manifest，指望「删掉它就一个目标不剩」
⑧ 红了：全量里 m10 真跑了 ingest_all，数据往前走一版，多出一个真实的
        superseded 批次 —— 它同时是 prod 指针的回滚目标。删掉 fixture 还剩 1 个，
        所以 apply **不该拒绝**。断言红了，而代码是对的。
```

`⑧` 现在改成构造一份 `_survey()` 的返回值（`mock.patch.object(rc, "_survey", ...)`），
把「库里恰好有什么」从等式里拿掉，只留要验的那条规则。但构造输入**有边界**，
这条边界是试出来的：

> **构造输入只能覆盖「全在返回值里算」的那部分判据。**

第一次写反事实时，我构造了 `pointers` 想保护一个批次 —— 没用。因为 `plan()` 里那段
指针保护会拿 `pointers` 里的 release_id 去**真实库**查 `ops.release_manifest`，
构造的值查不到东西，于是**静默地不保护**（不报错，看起来像"规则没生效"）。
改成用 `keep=1` 才成立 —— 它只读 `batches`，全在构造数据里。

判据：**把一份状态替换成构造值时，要问「判据里还有几处在读真库」。**
读真库的那部分不会被构造值影响，于是同一个测试里会混着「测构造」和「测现状」两件事，
而它们的红长一个样。

### 坑 82：`DECLARED_IN_CODE` 不是 `RUNNING`，但它一样会跑

坑 76 的第 1 条纪律写着「回滚窗口里得有办法停写入者」。照它做闸门时，第一个判据就是错的：

```python
if schedule.status == RUNNING:      # ← 这道门永远不会响
    refuse()
```

`ingest_all_hourly` 的真实状态是 **`DECLARED_IN_CODE`** —— 不是 `RUNNING`，也不是 `STOPPED`。
字面上读，「没启动」像是「不会跑」；但它的语义是「代码里声明了，由 daemon 决定何时执行」，
对「会不会跑」的回答和 `RUNNING` 完全一样。README 里那句「默认状态 RUNNING，
不用记得去按开关」也是错的，真正的默认是 `DECLARED_IN_CODE`。

判据必须是 `status != STOPPED`。**这类错误的特征是「门装好了、一次都没响过」**，
而它和「一切正常」长得一模一样 —— 下一次真出事时，人才会发现门上没有弹簧。

写完这道门，跑 `m25` 又撞出第二件事：**`QUEUED` 不能算「正在写」**。

整点 daemon 排了一个 `ingest_all`，在 `QUEUED → STARTED` 之间有那么几十秒。
回滚恰好落在那一刻，被判 `writer_busy` 挡住 —— 挡得对，**结论错了**：排队中的 run
一行数据都还没写。更麻烦的是队列会堵（`max_concurrent_runs=1`，坑 80 记过「只进不出」），
一个卡住的 `QUEUED` 如果算硬冲突，**回滚就永远做不了**。

> 用一个「以防万一」把最需要恢复的动作锁死，比不检查更坏。

所以分成两档：`STARTING / STARTED / CANCELING` 是 `busy`（硬拒）；
`QUEUED` 是 `queued`（不拒，但说清「队列里有 N 个在等，去看是什么」）。
另外 `UNKNOWN`（读不到 Dagster）也**不拒** —— 那时多半是整个平台没起，强行拒绝等于
让「平台没起时连回滚都做不了」。三种不拒的状态各自有名字，因为处置完全不同。

第三件事是 DoD 自己：`m25` 里那几条**真执行**的回滚，会随「跑在整点前后」而红。
那是一种新的「到期即红」—— 它红得像功能坏了，实际什么都没坏。修法是给 `rollback_to()`
加一个 `window` 参数（默认 `None` = 真探测），DoD 注入一个固定窗口：
**它验的是三件套，不是窗口门**，窗口另有一组 `⑪` 专职验。这不是绕过，
是把「测什么」和「测的时候环境是什么」分开。

判据：**装了一道门之后，必须问一句「它什么时候会响」**。答不上来的门，
和没有门的区别只是多了一行代码。

---

### 坑 90：两道闸作用域重叠时，细的那道在空转 —— 而账本会把粗的那道的功劳记给它

`make corpus-check` 一直在报这一行：

```
全量语料  781 块（银层，含已退役）
退役      119 个资产，服务视图少收 432 块
⚠ 退役挡掉了过半的块（432/781）—— 这通常说明退役清单在替「清理测试数据」干活
```

三句话，三个数，读起来通顺，而且看起来像「治理在做工」。三句全错。

**先把 432 拆开。** 银层 781 块的构成只有三个源：

```
seed_verify    432   ← serving: false（探针源）
seed_s3_apac   307   ← 真语料
seed_s3_emea    42   ← 真语料
```

服务视图 349 = 307 + 42。差额 432 **正好等于探针源的块数**，一块不多一块不少。
也就是说：这 432 块是被 `serving` 白名单**整源**挡掉的，退役闸一块也没额外挡住。

**退役的 119 条记录挡的是谁？** 同一批资产 —— `retire suggest` 和 `retire prune`
的默认作用域都是 `registry.test_sources()`，也就是 `serving: false` 的源。
两道闸覆盖的是**同一个集合**，只是粒度不同（源级 / 资产级）。
粗的那道（serving）先挡完了，细的那道（retired_asset）就没有东西可挡。

```
retired_asset 的作用域  ⊂  serving:false 的源
        ↑                        ↑
     资产级闸                  源级闸（先挡，更粗）
```

**为什么一直没被发现。** 三层原因，一层比一层难查：

1. **m24 的注释里其实写了。** 原文：「只开 `include_retired` 时差集是 0 ——
   不是退役失效了，是这轮被退役的资产全部属于 `seed_verify`，整源被 serving 挡在外面。」
   观察是对的，但**停在了「所以要把两道闸都打开才能看全量」**，
   没有往下问一句：既然它一块也没挡，那这张表存在的意义是什么？
2. **体检的归因把两件事写成了一句话。** `blocked = 全量 − 服务视图` 是个粗算，
   而 `retired_summary()` 恰好也在手边，于是两个数被并排打出来，读起来像因果关系。
   一个数混着两种含义时，看到它的人只能猜 —— 而猜的方向恰好相反：
   serving 挡掉的多是**健康**的（探针被正确隔离），退役挡掉的多是**跑偏**的
   （该在服务里的资产被退了）。
3. **有一条断言把「表里有行」当成健康。** m24 ② 原文：
   `check("退役清单里有行（这一轮已经把探针副本退掉了）", n_retired > 0)`。
   于是这张表越涨，这条越绿 —— **一个只在「有人跑过回归」时成立的健康指标**。
   而 `prune-verify` 每轮回归都在往里写，所以它永远是绿的。

**量出来的数**（2026-12-08）：119 条记录，**119 条空转，有效 0 条**。
退役这个能力本身没废 —— 它对 `serving: true` 的源里「这一份资产不该在服务里」
仍然有效，m24 ③ 走的就是那条路。废的是「拿它治探针」这个用法。

**判据两条：**

> **① 装了两道闸，要问「它们的作用域是包含还是并列」。** 包含关系时，细的那道是空转，
> 而且它的账会看起来像在工作。检验方法只有一句：**关掉细的那道，结果会变吗？**
> 不会变，就该问它为什么还在写。
>
> **② 差额是一个数，但它至少有两种含义时，必须拆开。** 拆的标准不是「好看」，
> 是**处置是否相反** —— 相反就必须拆，否则看到数的人只能猜，而猜错的方向是确定的。

**修法**（三处，一处都不能省）：

- `serve/retire.py`：加 `inert()` / `gc()`。判据是「这条记录指向的资产属于
  `serving: true` 的源吗」—— 不是「多老了」。`gc` 默认只预览，`--apply` 才删，
  删前把整行导出成 json：`reason` 里是「当初为什么这么判」，那是判断痕迹，比数据贵。
- `serve/corpus.py`：差额拆成 `serving 闸挡掉 N ＋ 退役闸挡掉 M` 两笔，
  告警判据改成「退役闸真的挡了过半才算跑偏」，另加一条「有 K 条空转记录，去 `make retire-gc`」。
- `infra/Makefile`：`prune-verify` → `refresh-index`。回归开头仍然重建索引，
  但不再写退役记录 —— 写了也是空转，只让表涨。

**「删掉记录会不会改变索引」这个问题的答案必须是可验证的**，所以 m24 ⑥ 的最后一条是
「删完服务视图块数不变」。它不是废话：如果哪天判据写错，删掉一条**有效**记录，
那些资产会在下一次重建时悄悄回到索引里，而**没有任何断言会红**（它们本来就该在）。
这条断言是把「删错」变成「立刻红」的唯一办法。

---

### 坑 91：判据停在元数据层，而它想证明的事在对象层 —— `count(*)` 一个字节都不读

待办 33 的尾巴上挂了很久的一句话：

> `_probe_data()` 只查 `doc_chunk` / `evidence_anchor` 两张表的行数，不校验 MinIO 里的
> 文件是否被 GC —— assign 不检查这个，被 GC 掉的话查的时候才炸。

它读起来像一句「以后再说」的备注。量了一下，它是一条**判据失效**：

```
EXPLAIN ANALYZE SELECT count(*)        FROM iceberg.silver.doc_chunk
    TableScan[...]  Layout: []          Input: 795 rows (0B)
EXPLAIN ANALYZE SELECT count(chunk_id) FROM iceberg.silver.doc_chunk
    TableScan[...]                      Input: 795 rows (19.41kB)
                                        Physical input: 44.92kB
```

`Layout: []` = **一列都不读**；`0B` 是因为 Trino 直接用 manifest 里记的 `record_count`
回答了 `count(*)`，**连 parquet 文件都不打开**。也就是说那批文件全被删光，
这条探针照样返回 795、照样判「数据侧可用」，而第一次真读那一列的人才会炸。

**这一课不是「再加一层保险」，是「判据的强度可以量」。** 问一句「它到底读了多少字节」
比问「它检查了吗」有用得多 —— 一个自称在检查存储、实际只读了元数据的检查，
和它想检查的东西之间隔着一整个 Iceberg 元数据层。

**修法两关**（`serve/datafiles.py`）：

1. **真读一列**：`count(<NOT NULL 的 id 列>)`。物理输入 > 0 才算读过。
   `count(可空列)` 会把 NULL 数掉，一张全 NULL 的列会让探针误报「没行」。
2. **逐个 HEAD**：`$files` 元数据表拿到 manifest 声明的每个文件（**含 delete 文件**，
   merge-on-read 之后 position delete 被删会让查询静默少行），
   再对桶里发 HEAD，比 `file_size_in_bytes`。**只判 `exists()` 不够** ——
   被截断、半写入的对象**仍然存在**，只在读的时候炸。

三个坑在实现里各占一行注释，但都会咬人：

- **`$files` 挂不到视图上。** `doc_chunk` / `evidence_anchor` 都是视图，必须从
  `information_schema.views.view_definition` 里解析出
  `FROM iceberg.sqlmesh__silver.silver__doc_chunk__2702960575` —— 而这个名字带
  SQLMesh 版本号，**换个 commit 就换名字**。写死的话今天绿、下次 plan 之后悄悄失效，
  症状是「文件校验永远通过」。
- **四种失败必须分开**：`missing`（manifest 指着、桶里没有）/ `mismatch`（在但大小不对）
  → 数据坏了，回滚必须拒；`unreachable`（探针自己连不上）/ `unresolved`（视图解析不出来、
  `$files` 查不动）→ **不是数据坏了**。
  它们不拦回滚，理由是出现的前提：第一关刚从**这个桶**里读出了字节，桶就是通的；
  这时 HEAD 失败只可能是探针进程自己的 endpoint / 凭据不对（宿主机与容器两套网络位置，
  坑 3 的同一个来源），`$files` 失败只可能是视图定义的写法变了。
  为一个配置 / 解析问题去回退一次成功的回滚，是拿体检仪的电池去修身体。
  **这一条也防了一种很难看的错**：解析器一改就判 `unreadable`，于是一批本来该成功的
  回滚被拒，而人会去查数据。
- **「不拦」不等于「不管」**：`m25` ⑫ 有一条断言「真环境里 verdict 不许是 unreachable」，
  另有一条断言「没电的时候 detail 里必须带 endpoint」。配置没生效和配置生效走同一条
  代码路径时，只有结构断言抓得住 —— 坑 87 / 89 的同一课。

**顺带修了一句谎话**：回滚被拒时原来写「已自动退回 X，原位置可读」，
而「可读」是没验证就写下的。现在退回原位之后**再探一次**：能读才是「退过头了」
（换个近一点的 commit），读不了就是「桶本身坏了」（去查存储，别再回滚）。
两种情况给下一个人指的处置方向完全相反。

---

### 坑 92：配了网关不等于配了直连 —— 而两个仓用了两个变量名

2026-12-08 查「容器里的定时任务到底跑不跑得动」时，翻到一条被忽略的失败：

```
run 376 (07:00 整点 schedule)  FAILURE
step: parse_doc_asset
TrinoConnectionError: HTTPConnection(host='localhost', port=8080): Connection refused
```

而同一小时里，宿主机跑的 `make orchestrate` 全是绿的。

**根因不是「忘了一个变量」，是两套通道用了两套名字：**

| 调用方 | 读的变量 | 走哪条路 |
|---|---|---|
| bronze / silver 的 plan+apply | `SQLMESH__GATEWAYS__TRINO__CONNECTION__HOST` | SQLMesh 网关 |
| `data-model/parse/run.py` | `CONTEXTA_TRINO_HOST` | 自己 `connect()` |
| `data-platform/serve/*.py` | `TRINO_HOST` | 自己 `connect()` |

compose 里**只配了第一行**。于是网关那条通道是通的（bronze / silver 能过），
而所有**直连**的步骤在容器里连的都是 `localhost:8080` —— 容器自己的 localhost，
什么都没有。

**它为什么藏了这么久**，三条叠在一起：

1. 宿主机跑一切正常（`.env` 里不设这两个变量，默认值 `localhost` 恰好是对的）；
2. 失败的是**定时任务**，不是手动命令 —— 手动 `make orchestrate` 永远碰不到；
3. 报错是 `Connection refused`，长得像「Trino 没起来」或「数据没到」，
   而不像「compose 少一行」。

**修法**：`docker-compose.yml` 的 `dagster-daemon.environment` 加两行，
两个名字都要（`TRINO_HOST` / `CONTEXTA_TRINO_HOST`），值都是 `host.docker.internal`。

**验证**（同一台机器，同一条 job）：

```
修前 run 376  FAILURE  parse_doc_asset  Connection refused
修后 run 384  SUCCESS  11 个 step 全过
     parse_doc_asset - 解析完成：写入 0 行，跳过 913 行
```

「跳过 913 行」这个数就是证据 —— `bronze.doc_text` 正好 913 行。
它**真的读到了 Trino**，不是空转。（写入 0 是因为全都解析过了，幂等生效。）
随后 16:00 的整点 schedule 自己又跑了一次（run 385），SUCCESS。

**断言怎么写**（`m10 ⑧`）：清单式检查记不住这件事，因为下一个直连点还是会被漏掉。
所以它**从代码反推**：扫 `serve/` `orchestration/` `parse/` `ingest/` `lakehouse/` 里所有
`os.environ.get("X", "localhost")` 形状的写法，把变量名收集起来，逐个查 compose 覆盖了没有，
再查一遍「配了但值里还带 localhost」。

```
⑧ 容器里的直连地址没有落回 localhost
  ✓ 扫得出「默认 localhost」的变量（扫描器不是空转的）  ['CONTEXTA_CATALOG_URI', 'CONTEXTA_TRINO_HOST', 'PG_HOST', 'TRINO_HOST']
  ✓ 每个「默认 localhost」的变量都在 daemon 容器里被覆盖  4 个
  ✓ 覆盖的值里没有 localhost（配错和没配同罪）
```

第一条「扫描器不是空转的」是必须的：扫描器一旦正则写歪，后两条会**因为什么都没扫到而全绿**，
而那正是它最该红的时候。这是坑 87 / 89 的同一个教训 ——
**配置没生效和配置生效走同一条代码路径时，只有结构断言抓得住。**

### 坑 93：融合门槛是 OR 语义 —— 一条路愿意说话，另一条路的「没有」就作废了

`fusion.fuse()` 的查询级门槛写得没错：top1 低于门槛就 `continue`。
但那个 `continue` 的语义是「**这一路不参与融合**」，不是「**这次查询没答案**」。

两者的差别只在一种情况下显现：两路里有一路永远有话说。而向量路正是如此
（ANN 的工作是「在你给的东西里找最近的」，不是「判断有没有」）。于是：

```
词法：查不到 → 返回空       ← 它在说「没有」
向量：永远返回 k 条        ← 它从不弃权
融合：OR 语义 → 有一路有结果 → 作答
```

**结果是词法路唯一能做的事（拒绝）被向量路的存在本身抹掉了。**

实测（41 条金标，bge-m3）：8 条无答案题里 **7 条仍被作答**，融合拒答率 **12.5%**，
而词法单路是 **37.5%** —— 融合比它的组成部分更差，且差的原因是「它把好的那一半吃掉了」。

**它为什么不像 bug**：拒答率低看起来就是「模型不够聪明」，而没人会去查
「是不是有一路在替另一路撒谎」。`m19` 那条断言原本把这件事**记录成事实**
（注释写着「hybrid 拒得更少，不是它更差，是它多了一路愿意说话」）——
记录得对，但把一个缺陷写成了特性。

**修法**：在 `rag.retrieve` 里加一道融合前的统一表态（`_hybrid_verdict`），
判据是「**向量过线 OR 词法精确档（ident/whole）**」。关键在**不认词法的宽档**：

| 判据 | 无答案仍作答 | 有答案被误拒 |
|---|---|---|
| 任一路过线（现状） | 7/8 | 0/33 |
| 两路都过线（AND） | 3/8 | **14/33** ← 不可行 |
| 只认向量过线 | 5/8 | 2/33 |
| **向量过线 OR 词法精确档** | **5/8** | **0/33** |

**AND 为什么不可行**：12 条政策类（「退款超过 500 元要谁审批」）词法档是 `none` ——
它们的问法和手册措辞没有共同词。AND 会把它们全拒了。
**只认向量为什么不行**：误拒的 2 条是 `E10420` 和「E-1042 vs E-1043」的对比，
标识符本来就是向量的弱项（ADR 0012）—— 这正是「词法不是补充，是另一半」的意思。

修完：拒答 12.5% → **37.5%**（与词法打平），有答案误拒 **0/33**，命中率一点没动。

**剩下 5/8 挡不住，那不是没调好**：这 5 条的向量分 0.6063~0.7359，
有答案题最低 0.4994 / 0.6305 —— **两段区间重叠，不存在任何门槛能同时满足两边**。
根因是「语义相关 ≠ 有答案」：「退款多久能到账」和「退款失败的处置」在语义空间里确实很近，
但一个问到账时间、一个讲失败后怎么办。要再往下压只能靠生成侧判定，不是调参数。

### 坑 94：先解阻断、再跑回归 —— 阻断会自己回来

「回滚可用」这项检查（`make checklist`）红了，修法是 `make release` 发一次版。
但**全量回归会改生产态**：`m10` 真跑一遍 `ingest_all` → `build_index` 建出新批次 →
`ready` 换了，而发布指针没动 → 状态又变回 `drifted`。

于是这个顺序是错的：

```
解阻断 → 跑全量回归 → 发版     ← 阻断回来了
```

正确顺序是：

```
跑全量回归 → 解阻断（发版）→ 上线
```

**它的迷惑性在于「修好了」是真的**：发版当下 `make checklist` 确实全绿，
只是那份绿撑不过下一次回归。而回归是你每天都会跑的东西。

这条不是「多跑一步」的流程洁癖：`drifted` 的含义是「发布记录和实际在跑的索引不是同一份」，
而它每跑一次回归就会成立一次。**把它当成一次性修复项，就会一直修、一直坏。**

---

### 坑 95：参数被接受、但被另一处静默覆盖 —— 结论会正常地错

`serve/evaluate.py` 原来这么写：

```python
top_k = int(scoring.get("top_k", top_k))   # ← 声明值无条件覆盖参数
```

金标集里 `scoring.top_k: 5`，于是 `make eval K=10` **安静地跑成了 K=5**。
命令不报错、日志不提示，报告的 label 还老老实实写着 `hybrid@10`。

这次它直接把我引到一个错误结论上：我在验「把证据窗口从 5 加到 10，能不能救回
被判定掉的多跳题」，跑了两次，两次指标**逐位相同**，几乎要写下「加大窗口没用」。
实际上 top-10 能救回 2 条 —— 只是那两次都是 top-5。

`K` 生效之后才看见真相：

| | top-5 | top-10 |
|---|---|---|
| m-104「主从延迟多少告警，切换时要求多少」 | 判 false（切换 5 秒那块在第 9 位） | 判 true，命中金标 2/2 |
| m-102「回滚失败被叫去值班要不要升级」 | 判 false | 判 true，命中 1/2 |

**「参数被接受但没生效」比「参数不支持」坏得多**：后者当场报错，
前者产出一个看起来正常的结论，而这个结论是错的。和坑 87/89/92 是同一个模子 ——
配置没生效和配置生效走同一条代码路径，只有结构断言抓得住。

修法：`top_k` 默认改成 `None`（不传 = 用声明值），**显式传一个不同的值就抛**
`DatasetRejected("top_k_conflict")`。评测口径的 k 属于数据集（换 k 等于换一把尺子），
要改就改 `golden_v1.yaml` 里的 `scoring.top_k`，不要用参数覆盖。
`m30 ⑧` 钉住这条。

---

### 坑 96：默认开「思考」的模型，会把 max_tokens 吃光然后返回 200 空正文

`deepseek-flash` 不传 `thinking` 时**默认思考**。同一个「回复两个字：通了」：

| 模式 | reasoning token | completion token | 正文 |
|---|---|---|---|
| 默认（思考开） | 61 | 63 | 通了 |
| `thinking: {"type":"disabled"}` | 0 | 1 | 通了 |

输出 token 差 **62 倍**。而它失败的方式很阴：`max_tokens` 给小了（我第一次给了 20），
思考把预算全吃光，于是 `content` 为空、`finish_reason=length`，
**而 HTTP 状态码是 200**。不报错、不降级，只是「回答了个寂寞」。

`serve/llm.py` 里两个方法都显式关掉思考，并且都检查正文非空（空 → 抛
`ProviderUnavailable("empty_completion")` → 走降级路径，而不是把空串当正常答案交出去）。

顺带一条：`deepseek-chat` / `deepseek-reasoner` 已于 2026-07-24 弃用，
网上大量教程还在写它们，照抄会直接 404。

---

### 坑 97：换窗口就是换尺子 —— 而基线当初不认尺子

`top_k` 从 5 抬到 10 那天，同一份金标集、同一批语料、同一个编码器：

| | top-5 | top-10 |
|---|---|---|
| 有答案题命中 | 27/33 = **81.8%** | 33/33 = **100%** |
| 那 6 条救回题落在第几位 | — | 6 / 9 / 6 / 6 / 6 / 8 |

`top_k_hit_rate` 的定义里带着 k（「锚点在 top-k 里算命中」），所以这两个数**不是同一个量**。
但 `ops.eval_report` 当初没记 top_k，`baseline()` 只按 `embedding_model` + `judge_name` 过滤 ——
于是门禁会拿 top-5 的报告当 top-10 的基线，报「涨了 18 个点，很好」。
字面没错，真实事件是「尺子换了」。这和 0017（换编码器被报成退步）是同一类错误，方向相反。

修：`migrations/0019` 加列 + `baseline()` 加 `top_k IS NOT DISTINCT FROM %s` +
CLI 的 `--top-k` 默认值改成 `None`（原来默认 5，golden 一改成 10，`make eval` 当场抛冲突；
Makefile 里那个 `$(or $(K),5)` 同理，改成只在显式给 K 时才传）。

**回填还踩了一次**：0019 用 `created_at < '2026-12-09 00:00 UTC'` 划界，漏掉了当天 00:00
到迁移执行之间产出的报告（本地 1 份）。漏一行的危害不是「少个字段」，是那行的 `top_k` 为 NULL，
永远匹配不上过滤条件 → 门禁报「没有基线 → 首次发布 → 放行」。**一个被漏掉的行，会变成一次静默通关。**
`0020` 兜底：所有 NULL 都回填 5（0019 之后 `publish()` 必写这一列，能是 NULL 的只可能是迁移前的）。
教训：**回填的时间边界要用 `applied_at`，不要用写死的日期。**

---

### 坑 98：门槛一抬，红的全是测试 —— 写死的绝对值是定时炸弹

把 `top_k_hit_rate.min_value` 从 0.75 抬到 0.95 之后，`m21` 红了一条：
「核心指标有值时，同样的门禁会给出 pass/fail」—— 它构造 `now=0.88 / was=0.90`，期望 pass。
0.88 在 0.75 门槛下是「小跌通过」，在 0.95 门槛下是「跌破下限」。
**红的是测试数据过期，不是门禁坏了。**

同一个坑 12-08 已经踩过一次（`m30` 把门槛 0.30 写死，门槛抬到 0.58 后整批「全不过线」）。
两次根因一样：**测试里那个数字是从旧配置抄来的，而它应该从配置里读。**

修法固定成一个模式：构造值从 `config["metrics"][...]["min_value"]` 读出来再加偏移 ——
`hi = min(0.99, floor + 0.03)`、`was = hi + 0.01`。这样门槛怎么动，测试测的永远是
「高于下限时该 pass」这件事，而不是某个具体数字。

判据：**测试里出现的每一个阈值相关数字，都应该能追到一个来源。** 追不到的那个，
就是下一个定时炸弹。

---

### 坑 99：两个指标都满分，而系统错了两次

top-10 落地后，报告是 `top_k_hit_rate 100%` + `refusal_accuracy 100%`。
但日志里躺着两条：

```
m-101「大批 E-1042 需要退款，金额上万，走什么流程」→ refused, judge_unanswerable
m-102「因为回滚失败被叫去值班，要不要升级」        → refused, judge_unanswerable
```

这两条是**有答案题**，被判定器拒了。而报告里看不见，因为三条路都绕开了它：

- `top_k_hit_rate` 只看检索命中（这是它的定义），锚点在 → 算 hit；
- `refusal_accuracy` 的分母是 `kind == no_answer`，有答案题根本不进分母；
- `by_kind.ok` 判的是 `verdict in ("hit","refused_ok")`，而有答案题的 verdict **不看是否被拒答**。

于是两个满分同时掩盖了两次误拒。这不是数据问题，是口径缺陷：
**「有答案但被拒」这个状态，在报告结构里不存在。**

要修得加一个 `false_refusal` 计数（分母 = 有答案且检索命中），并在 gate 里给它一条下限。

**已修（同日 2026-12-09）**，实际做了四件事，最后一件是意外发现：

1. **新指标 `false_refusal_rate`**：分母 = 有答案且检索命中的题（33 条），
   分子 = 其中被拒的。实测 **2/33 = 6.06%**。
   分母这样选是全部意义 —— 没命中的题被拒是**对的**（证据确实没捞到），
   算进来会变成「检索越差、误拒率越低」，方向反了。
2. **`by_kind.ok` 改成「命中且没被拒」才算 ok**：multi_hop 从 6/6 掉到 **4/6**。
   那 2 条一直是错的，只是以前没有一栏能装下它。
3. **门禁认方向**：这是「越低越好」的第一个指标。`max_rise` / `max_value`
   而不是 `max_drop` / `min_value` —— 字段名就是方向。
4. **意外发现：`HIGHER_IS_BETTER` 这张表从来没被读过。** 它 2026-12-07 就定义了，
   注释写着「将来有越低越好的指标要在这里登记方向」，而比较逻辑里写死的是
   `drop = was - now`（越高越好）。也就是说「登记方向」和「让方向生效」是两件事，
   当时只做完了前者。**一张没人读的登记表比没有这张表更坏** ——
   它让人以为改方向只要加一行。

还有两个小坑是一起踩出来的：

- **`_limits()` 缺字段时不能静默默认**：`max_rise` 缺了取 `0.0` 是「一点都不许涨」
  （假红），`max_value` 缺了取 `1.0` 是「涨到 100% 都行」（假绿）。同一个缺失、
  两种兜底、一个假红一个假绿，而配置看起来只是少了一行。现在缺就抛。
- **`max_rise: 0.06` 的实际边界和注释差一条**：1 条题 = 3.03pt，所以 0.06 的真实
  含义是「涨 1 条过、涨 2 条挂」（6.06pt > 6.0pt），不是注释里先写的「允许涨 2 条」。
  这种差一条最难发现，因为两个数看起来都合理 —— 用边界值跑一遍才发现。

代价要说清：这个指标**会抖**。两次实测 6.06%（2 条）和 3.03%（1 条），
因为判定器本身就是模型，同一批题两次给不同答案（`citation_accuracy` 同步在
93.9% ↔ 97.0% 之间抖）。1 条 = 3.03pt，所以 `max_rise` 必须能吸收 1 条波动。

**修不了的那部分（当天以为修不了，实际测出来能修）**：m-101 / m-102 当时仍是误拒。
它们要的是「把两块材料组合起来推」，而判定器的判据是「材料**明确包含**」。
当时的判断是「放宽到『材料足以推出』会让 8 条无答案题的 8/8 掉下来」——
**这个判断是错的**，实测放宽后 8 条无答案题一条都没掉，m-101 救回（见坑 100）。
所以 `max_value: 0.10` 现在仍然保留，但它的理由从「换不动」变成了「样本只有 8 条，
0/8 只能说这次没掉」。

---

### 坑 100：放宽判据之前先量，别先怕

坑 99 收尾时写下过一句话：「放宽会让 8 条无答案题的 8/8 掉下来，是一次真权衡，
不该顺手做。」这句话听起来很有分寸 —— 它在**拒绝一个没验证过的猜测**，
代价是那条能修的题（m-101）一直留着没修。

后来花 82 次判定调用把它量了（41 条题 × 两份 prompt，同一批证据、同一次运行）：

| | 现役「明确包含」 | 放宽「包含 或 组合可推出」 |
|---|---|---|
| 无答案题误放 | 0/8 | **0/8** |
| 有答案题误拒 | 3/33 | **2/33**（救回 m-101） |

**代价为零，收益 1 条。** 之前那个担心的方向是对的（放宽确实有风险），
但风险的大小是量的，不是想的。

为什么没掉：无答案题的材料**话题都不重叠**（「怎么修改数据库密码」撞上值班升级、
证书轮换、限流配额），组合推理救不了它们 —— 没有可组合的东西。
而 m-101 的材料里有「批量退款超 20 笔需二级审批」和「E-1042 原路退回」两块，
拼起来就是答案。两类题在「有没有可组合的材料」上分得很开，
所以在 prompt 层面能分开 —— 这在检索分数层面是分不开的（坑 93）。

判据拆成两条，只放宽第二条：
1. 材料中**明确包含**所需信息；
2. 材料中的几项事实**组合起来**足以推出答案。
反例条款（问「多久」但材料没给时间）原样保留 —— 它针对「缺具体信息」，
跟「需要组合」是两件事，一起放宽就分不清是哪条在起作用。

⚠️ **n=8 很小**：0/8 只说「这次没掉」，不说「永远不会掉」。
所以 `false_refusal_rate` 的 `max_value: 0.10` 保留，别当成已解决。

---

### 坑 101：`citation_accuracy` 量的不是引用，是证据集合

切生成侧到 DeepSeek 那天，四个指标**一个数都没动**（top_k 100%、citation 93.9%、
refusal 100%、false_refusal 6.06%）。这不像「换模型」，像「开关没生效」。

查下去发现两件事：

**一、真模型确实生效了。** 答案从「依据 10 条材料回答『…』」变成了带编号的结构化回答，
而且会主动说「步骤一和步骤三：材料中没有」。

**二、`citation_accuracy` 根本没看答案。** 它的输入是：

```python
cited_ids = [c.get("evidence_id") for c in d.get("citations")]   # validated.citations
```

`validated.citations` 是**引用校验后通过的全部证据**（10 条），不是答案正文里
实际出现的 `[3][4][9][10]`。所以这个指标量的是「校验后的证据集合有没有覆盖期望锚点」——
和 `top_k_hit_rate` 的差别只剩「校验有没有丢掉锚点」这一点点。

后果：
- 它**对生成质量完全瞎**。mock 拼装和真模型生成，读数一样。
- 它的名字骗人。「引用准确率 96.3%」听起来像「模型引得好」，
  实际是「证据集合覆盖得全」——那是检索的性质，不是生成的性质。
- 于是「切真模型」这件事在报告里**没有任何指标能反映**。指标全绿，
  但你无从知道答案变好了还是变坏了。

修法是拿答案正文里的 `[n]` 反查锚点，不是拿 citations。但那是一次**换尺子**
（mock 引用全部证据、真模型只引几条，读数会大幅分化），得单独一轮、单独定基线。
**未修**，记在这里是因为「指标全绿 = 一切正常」这个错觉比一个坏指标更贵。

---

### 坑 102：`by_kind.answered` 从生下来就没自增过，恒为 0

`summarize()` 里 `slot = {"n":…, "labeled":…, "answered": 0, "ok": 0}`，
然后 `slot["n"] += 1`、`slot["labeled"] += 1`、`slot["ok"] += 1` ——
**`answered` 一次都没加过**。报告里每一类题都写着「答了 0 条」。

它为什么能活这么久：报告有 `n` 和 `ok` 两列，人看的是那两个。
`answered` 夹在中间，值为 0 也不显眼，没人会盯着一个 0 问「这不对吧」。

这跟坑 101 是同一类问题的两面：那边是「有个状态没有一栏装它」，
这边是「有一栏但从来没填过」。**恒为 0 的字段和恒红的断言等价** ——
它看起来像信息，实际一个比特都没有，而且它比缺失更坏：缺失会让人去找，
0 会让人以为「本来就没有」。

修法是 `if not o.refused: slot["answered"] += 1`。顺手做的，因为改夹具那轮
正好在改同一个函数。

---

### 坑 103：测试夹具的三条静默降级，每一条都让「零调用」变成谎话

`serve/fixture.py` 是「录一次、回放多次」：`make eval` 默认走 `replay`，
41 次编码 + 49 次 LLM 调用全部从磁盘读，**一次网络请求都不发**。
实测 `m19` 从 **4 分 47 秒降到 13 秒**，`make eval` 从 1 分 40 秒降到 3.9 秒。

但它有三条不变量，每一条错了都不会报错：

**① replay 缺夹具必须抛，不许退回真调用。**
退回的后果不是「多花几毛钱」，是「你以为在回放，实际在真跑」——
指标混了两种来源，而日志里一切正常。`m32` 用 `calls == 0` 固定这件事。

**② record 遇到已有夹具必须复用，不许覆盖。**
覆盖的话，第二次录制和第一次结果不同（模型本来就不确定），指标重新开始抖，
而「录一次、回放多次」的全部价值就是让指标不抖。
要强制刷新得显式 `CONTEXTA_FIXTURE_REFRESH=1`。

**③ 键必须覆盖全部输入，否则陈旧检测不存在。**
键是 `sha256(用途 | 模型 | prompt 全文)`。用全文而不是「题目 id」，
于是：改 prompt 模板 → 键变 → miss → 必须重录；语料重建导致证据变 →
prompt 里含证据 → 键变 → miss。**「什么时候必须真跑」是机制决定的，
不需要人记，也不需要另记 `index_release_id`。**
`m32` 里有一条断言是「多一个空格就 miss」——「差不多就复用」正是要防的东西。

**和「生产缓存」的边界**（这条边界不写清，半年后会有人以为线上也能缓存）：

| | 生产缓存 | 测试夹具 |
|---|---|---|
| 生命周期 | 永久，跨请求复用 | 一次运行 / 一个版本 |
| 失效判断 | 靠 TTL 猜 | 靠输入哈希，确定性 |
| 后果 | 线上拿旧答案冒充新答案 | 断言某一刻的快照 |
| 可 review | 不能 | 能，是进 git 的文本文件 |

`live` 模式（生产默认）不读不写，调用栈和没有这一层完全一样。
之前拒绝给 embedding / 判定加缓存，拒绝的是左边那列，不是右边那列。

**一个连带的坑**：`FixtureProvider` 必须 `__getattr__` 转发 `name` / `calls`
这类元数据。不转发的话 `rag.answer()` 里读 `provider.name` 直接 AttributeError，
而那行在埋点里 —— 排查会从「为什么 trace 报错」开始，而不是从「我加了个包装器」开始。

**还有一个不能走夹具的**：`m15` / `m17` 测「同一段文本编两次是否一致」。
走夹具的话两次读到同一个文件，余弦恒等于 1.0 —— 断言必然过，但它什么都没验证。
这两个显式 `harden(embedding="live")`。**「永远绿的断言」和「永远红的断言」
是同一类问题**，都是把恒真式/恒假式写成了信号。

---

### 坑 104：三个条件都过，而它回答的不是你问的问题

查回滚漂移时顺带撞上的（起因见下面「两件事的相遇」）。`check_eval_evidence()`
当时有三个条件，写得都挺严：

```python
if not eval_report_id:      raise ManifestRefused("no_eval_evidence", ...)
if row is None:             raise ManifestRefused("eval_report_missing", ...)
if not row.passed:          raise ManifestRefused("eval_report_failed", ...)
if row.golden_set_size <= 0: raise ManifestRefused("eval_report_empty", ...)
```

三个条件全过，报告就能给生产版本作证。而它们回答的都是同一个问题：
**「评过吗、过了吗、真的评了东西吗」。**

发布需要回答的是另一个问题：**「这份证据为这一批作证吗」。**

两个问题差得很远，而差的那部分不报错：

| 缺口 | 表现 | 为什么当时看不见 |
|---|---|---|
| 回放报告能当证据 | `llm_name='deepseek:replay'`，一次网络调用都没发 | `baseline()` 靠后缀把回放和真实隔开，**发布门这条路没堵** |
| 报告不记评的哪批 | 用 `d4d4dacd` 上跑出的分数，给 `f8a5b425` 建出的版本作证 | 表里压根没有这一列，`checklist` 判「评测证据 ✓」 |

**这两个缺口是同一个错误的两个面：校验在「尺子」的维度上做得越来越细
（编码器 / 判据 / 窗口 / 生成侧四个后缀），而在「对象」的维度上一条都没有。**

上一轮把回放和真实隔开，隔的是基线比较 —— 那是「别拿两种尺子互相量」。
但发布门要的是「这份证据是不是为这个对象算的」，**换了个维度，同一套隔离不管用**。
隔离做完之后，「回放不能当基线」成立，「回放能当发布证据」也成立，两条都真的。

#### 怎么修的

**① `check_eval_evidence(conn, eval_report_id, index_release=None)`** —— 加两个判据：

```python
mode = fixture.mode_of(llm_name) or fixture.mode_of(judge_name)
if mode:                                              # replay / record 都不行
    raise ManifestRefused("eval_report_not_live", ...) # 不是 live 产出的
if evaluated is None:
    raise ManifestRefused("eval_report_unversioned", ...) # 不知道评的哪批
if evaluated != index_release:
    raise ManifestRefused("eval_report_stale", ...)       # 评的不是这一批
```

**`NULL` 一律拒，不给「老报告放行」的例外。** 那一列的 `NULL` 语义是
「不知道它评的是哪一批」，不是「评的是当前这批」。把「不知道」当「没问题」，
是这个项目里反复出现过的那类错误 —— `checklist` 的「待定」不是通过、
`gate` 的「没法比」不降级成 pass，同一个道理。
代价是刚加完这一列的当天，**所有历史报告（包括当天早上那份干净的）都不能用了**，
得重跑一次。那不是误伤，那是它说的实话。

#### 当天下午的纠正：`:record` 也不行

上午我写的是「只拒 `:replay`，不拒 `:record`」，理由是后者真调用了模型、
只是顺手写了盘。**这句话对空目录下的第一次录制成立，对增量补缺不成立。**

`record` 模式下已有的键直接读盘（`embedding.py` 的
`elif not self._refresh and fixture.exists(...)`），只有**缺的键**才真调。
于是第二次 `RECORD=1` 的报告，数字是**混合来源**：一部分来自夹具、一部分
来自此刻的模型，而报告里没有任何一列看得出哪条是哪种。它带着 `:record` 后缀，
看上去像「真跑过」，实际可能九成是复读。

「可第一次录制全是真跑啊」—— 对，但「这是不是第一次」取决于**跑之前夹具目录
空不空**，那是环境状态，不是报告属性。用环境状态给报告背书，等于说
「这台机器上跑过，所以这份报告可信」。

判据收成一句话：**只有 `live` 产出的报告能当证据。** 它不是「更严」，
是终于问对了问题 —— 名字里有没有模式后缀，是报告自己带的信息。
`m18 ⑨` 的反事实也跟着翻过来了：`:record` 从「必须放行」改成「必须拒绝」，
另外补一条「无后缀的能过」，否则前五条可能只是恒拒。

**`mode_of()` 按「段」找，不按结尾找。** `judge_name` 是
`provider:判据:模式`，但 12-09 上午有个版本拼成了 `provider:模式:判据`
（`deepseek:record:combo`），库里还留着那批行。按结尾匹配会漏掉它们，
而漏掉的方向恰好是**放行**。所以拆段比对：任何一段命中 `MODES`（`live` 除外）就算，
`deepseek:combo` 里的 `combo` 不在 `MODES` 里，不会误判。

**② 迁移 `0022`** 给 `ops.eval_report` 加 `index_release`，`publish()` 写入，
值来自 `lx.ready_index(conn)` —— **同一个连接**里读，因为体检、发布、报告三处
必须是同一行。原来这段 SQL 长在 `rollback.py` 的 `_ready()` 里，现在收进
`lexical_index.ready_index()`，`rollback._ready` 变成一行转手。
（和 `data_release()` 转手给 `nessie.head()` 是同一个理由：两份实现会分叉，
一边改了排序另一边没改，之后「体检说有版本」和「检索真能查」就不再指同一行。）

#### 修的时候踩到的一个次序问题

`m18` 原来的 ⑦ 用 `good_id` 造「数据版本对不上」的跨仓配对用例。加完 ⑨ 之后，
那条会**先被 `eval_report_stale` 拦下** —— 因为 `good_id` 钉的是当前 ready，
而 ⑦ 要切到假批次。

两个闸叠在一起时，测到的不是你想测的那个，而且红了之后第一件事是猜哪一层坏了。
修法是给 ⑦ 单独造一份钉在假批次上的报告：**一条测试只该有一个失败理由**。
（同理 ⑤⑥ 的 `good_id` 现在必须显式钉 `index_release=cur_ready` ——
一份不知道评了哪批的报告会被拒，测试数据得跟着契约走，不是绕开它。）

#### 教训

**「校验很严」和「校验问对了问题」是两件事。** 前者会给人一种安全感，
而这种安全感恰好掩盖后者 —— 四个条件层层递进，看起来再补一个也不会有什么不同。

判断标准是：**这个条件在什么情况下会红？** 如果答案是「它想防的那个场景
在别的维度上」，那它不是严，是偏。

`m18 ⑨`（6 条）+ `m19 ⑦`（2 条）把这两条钉死，包括反事实（无后缀的必须能过）
和「`:record` 也必须拒」。今天这两条如果没人写下来，下次换个人加第五个「尺子」列的时候，
还会以为「隔离做完就没事了」。

---

### 坑 105：跑一次回归，逼你重新发一次版

#### 症状

`make verify` 跑完是绿的，紧接着 `make release` 报：

```
[拒绝] eval_report_stale：评的是 irx_0faa511b078e52ed，
       而这次要发布的是 irx_b799cc414cf5e55b —— 证据和对象不是同一个东西
```

同一个上午出现两次。当时的处置是「重跑一次评测」（1:45、90 次真实调用）再发版 ——
而那个重跑本身没有任何新信息，只是把被打翻的碗重新摆好。

#### 根因

`m10` 会真跑一次 `ingest_all`，而那个 job 的链尾就是索引重建：

```
ingest_all → Nessie main 前进 → 索引重建出新批次 → ready 换人
           → 发布指针落后一格 → 上一份评测报告当场变 stale
```

**测试改变了被测系统的状态。** 而 m10 要验的只是「调度器会不会按时把活派出去」，
数据前进只是它的副作用。副作用留下来了，于是「跑回归」和「能发版」变成互斥的。

代价不是「多几条垃圾」：回归跑得越勤，发版前的真跑越多，而这两件事本来无关。

#### 修法：跑完退回去

`verify/_state.py` 提供 `snapshot()` / `restore()`，`m10` 的 `main()` 变成

```python
before = snapshot()
try:    rc = _run()          # 原来那个 main，一行没动
finally: restore(before)     # 数据版本 + ready 批次
```

`restore()` 只做两件事：`nessie.assign` 把 main 指回去、`flip_ready` 把 ready 换回去。
**不碰发布指针** —— 指针在 m10 里从来没动过，动了才需要退。

`flip_ready` 的顺序不能反：库上有「全库只能有一个 ready」的部分唯一索引，
先立新的再拆旧的会撞约束。所以先降级（除目标外所有 ready），再升目标。

**为什么不用 `rollback.data_rollback()`**：它会给每次回滚打一个 `pre_rollback_*`
保护 tag。那是给人手回滚留的「回程票」，这里不需要 —— 要退回的位置是我们自己刚
记下来的。每次回归多一个 tag 只会让 `make refs` 越来越难读。

#### 但修法本身差点变成恒真断言

第一次跑 m10，收尾那行写着：

```
PASS  跑完把生产状态退回跑之前（数据版本 + ready 批次）
      数据版本没变（job 没提交新 commit），无需退回
```

**`ingest_all` 多数时候不产生新 commit**（源数据没变，SQLMesh 的 plan 什么都不做）。
于是真正的退回逻辑从来没被执行过，而它一直显示 PASS。

这是这个项目反复踩的形态：**恒真的断言比缺失的断言更坏。** 缺失会让人去找，
恒真会让人以为验过了。

所以把能力拆进 `_state.py`，由 `m33_isolation` 用**不留永久痕迹**的方式逐段真造：

| 段 | 怎么造 | 痕迹 |
|---|---|---|
| ① 无需退回 | snapshot 后立刻 restore | 无 |
| ② 真退回 | 拿历史里的**上一格**冒充「跑之前」，让 main 真退一格再推回 | 只动引用，不造 commit |
| ③ 索引翻转 | 在**只回滚不提交**的事务里造「ready 是别的批次」，跑同一段代码 | `ROLLBACK` 后为零 |

②的 `finally` 必须保证推回去：中途断言失败、抛异常、Ctrl-C 都一样 ——
否则一次失败的回归会把生产数据留在上一格，而症状长在别处。
③调的是**同一个 `flip_ready`**，不是抄一遍：抄的话验的是抄本。

#### 自己踩的一个小坑

③ 里第一版用 `ready_ids()` 查「局面造好了没」，它**新开一条连接**，
看不到本事务未提交的改动 —— 于是红了，报「局面没造好」，而实际是
「拿另一条连接看自己的事务」。**判据读错来源，和判据本身写错，症状一模一样。**

#### 修小了：只修 m10 不够

第一版只让 `m10` 自己退回。全套一跑，`m33` 的收尾红了：

```
FAIL  rollback.state() 仍是 consistent
      drifted / 指针说 irx_b799cc414cf5e55b，检索用的却是 irx_4808aca902822d0c
```

根因是 `VERIFY_ALL` 里**不止一项写数据**：`verify-ingest` 真接入，排在 `verify-schedule`
前面。等 m10 去记起点时，数据**早就前进过了** —— 它记下的「跑之前」已经是脏的，
于是它的退回把脏的那个版本当成基准，退了个寂寞。

按脚本逐个堵，结局是永远漏一个：**你没法靠读代码确定「还有谁写了库」。**
这个项目里已经有过一次同样的教训（坑 95：散在各处的开关必然漏，收进一处）。

#### 提到套件层：进来什么样，出去什么样

```make
verify:
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/_suite.py guard -- \
		$(MAKE) --no-print-directory DOD_FULL=1 $(VERIFY_ALL)
```

`guard` 在**同一进程**里 `snapshot` → `subprocess.call(make ...)` → `finally restore`。
不用 snapshot/restore 两条命令，是因为那样要跨进程传状态（临时文件），
而且**失败路径上 restore 会被 make 的 `exit 2` 跳过** —— 恰恰是最需要退的时候不退。

实测两条路径：`guard -- true` 退 0；`guard -- sh -c "exit 3"` 退 3 且照样退回。
**命令的退出码原样传出去**，否则 CI 会把失败读成成功。

#### 一个脚本只该为自己负责

`m33` 的 ④ 原来断言 `rollback.state() == "consistent"`。单跑全绿，全套红 ——
因为排在它前面的步骤已经把状态推脏了，而它什么都没干。

改法是断言**「我没让它变坏」**：记下进来时的 `verdict`，出去时比一比。
「整套跑完状态不变」是套件级的契约，由 `guard` 兜；
一个脚本断言全局状态，等于让排在它前面的所有步骤替它背锅 ——
而红了之后你第一件事是去查 m33，它连库都没写过。

（同一类错误的另一个形状：`m33` ③ 里第一版用 `ready_ids()` 查「局面造好了没」，
它**新开一条连接**，看不到本事务未提交的改动。判据读错来源，和判据本身写错，
症状一模一样。）

#### 剩下的边界

单个 `make verify-xxx` **不在 `guard` 的保护范围内**。单跑某一项之后状态变了是预期的
—— 你在调试，退不退由你决定（`make svc-rollback` 随时可用）。

`m10` 自己的 `restore()` 留着，因为它让 `make verify-schedule` 单跑也不留痕迹；
和 `guard` 重叠不冲突：先退的是 m10，最后退的是整套。

每次 `make verify` 会在 Nessie 历史里留下**不可达的 commit**（测试写的数据退出了 main，
但 commit 还在）。这是可接受的代价，`make refgc` 能收；比「每次回归逼你重新发版」
便宜得多。

---

## 目录

```
Contexta/                          # ← 工作区根，不是 git 仓（除 .venv 外没有别的东西）
├── .venv/                        # 两个仓共用的解释器
├── data-platform/     (git)
│   ├── infra/
│   │   ├── README.md               # ← 你正在读的这份：工作区手册
│   │   ├── Makefile                # 唯一入口（路径从自身位置推，不依赖 pwd）
│   │   ├── requirements-dev.txt    # 工作区共用依赖，按仓分组标注
│   │   ├── docker-compose.yml      # postgres / minio / nessie / trino + dagster-daemon（常驻）
│   │   ├── Dockerfile.daemon       # 常驻 daemon 的镜像（只有依赖，代码是挂载的）
│   │   ├── Dockerfile.postgres     # 上游 pgvector 镜像 + 编译进去的 pg_bigm（两段构建）
│   │   ├── conf/trino/iceberg.properties   # catalog.type=rest（不是 nessie）
│   │   ├── conf/pg/pg-init.sql     # 组件私有库：nessie / sqlmesh / dagster 库 + 两个专属角色
│   │   ├── migrate.py              # 迁移执行器（checksum 防改历史）
│   │   └── migrations/
│   │       ├── 0001_extensions.sql
│   │       ├── 0002_schemas.sql
│   │       ├── 0003_ops_state.sql  # ingest_state / run_evidence / contract_violation
│   │       ├── 0004_roles.sql      # 受限角色 contexta_model
│   │       ├── 0005_nessie_anchor.sql  # 锚点列 last_ref/last_commit_hash + 约束
│   │       ├── 0006_revoke_public_connect.sql  # 业务库对 PUBLIC 关掉 CONNECT（边界补齐）
│   │       ├── 0007_lexical_index.sql  # 词法索引：pg_bigm + 两张 idx 表 + 唯一 ready
│   │       ├── 0008_idempotency.sql    # 幂等键（B9 要求，表清单原来漏了这张，见 ADR 0004）
│   │       ├── 0009_vector_index.sql   # 向量索引（B4 的第二张表：vector(1024) + HNSW）
│   │       └── 0010_release_control.sql # 发布控制面：manifest / pointer / eval_report
│   ├── serve/                      # 服务态：索引构建 + 对外接口
│   │   ├── lexical_index.py        # 批次账 + 词法行；build() 一次写两路（词法 + 向量）
│   │   ├── index_keep.py           # idx 三张表的备份 / 放回 —— 给 m17 留退路（坑 83）
│   │   ├── vector_index.py         # 向量行写入 + 余弦近邻（ef_search / iterative_scan）
│   │   ├── embedding.py            # 编码器抽象 + 确定性特征哈希（字面相似，非语义）
│   │   ├── fusion.py               # RRF 融合 + 相关度门槛（向量路不会说「没有」）
│   │   ├── rag.py                  # 一次问答的链路：检索 → 引用校验 → 生成 → 五字段
│   │   ├── citations.py            # 命中 → 可点开的引用；锚点查不到就 fail-closed
│   │   ├── llm.py                  # provider 抽象：mock（确定性抽取）/ failing（断网注入点）
│   │   ├── idempotency.py          # 抢-执行-回填：唯一约束问题，不是日志问题
│   │   ├── tools.py                # 只读工具（P1 只注册 get_record），白名单字段 + 不返 PII
│   │   ├── release.py              # 发布控制面：manifest 生成（拒绝优先）+ 指针切换
│   │   ├── evaluate.py             # 评测 runner：三态判分、未标注不进分母、落库可被 release 引用
│   │   ├── labelkit.py             # 标注辅助：suggest / check / fill（文本手术，不吞注释）
│   │   ├── eval_gate.py            # 回归门：pass / fail / insufficient_evidence，核心指标不可比不给 pass
│   │   ├── badcase.py              # 请求台账 + 坏例回捞：快照、回放、规则捞取、三个指标、purge
│   │   ├── tracing.py              # 埋点：三段 span + trace_id 全链路；exporter 由环境变量选
│   │   ├── checklist.py            # 上线清单：五项 × （collect 取数 + judge 判定）两层，三态 ok/warn/blocked
│   │   │                           #   judge 层是纯函数 —— m28 把 PG 打成「一调就抛」也照常判（坑 85）
│   │   └── api.py                  # FastAPI：healthz / release/current / rag/* / copilot / tool / feedback / replay / ops
│   ├── orchestration/              # 编排层：Dagster asset 定义
│   │   ├── dagster.yaml            # DAGSTER_HOME 的唯一一份配置：run storage = PG + 并发 1
│   │   ├── workspace.yaml          # daemon 靠它找到代码位置（缺了会静默什么都不做）
│   │   ├── definitions.py          # 每源一个 raw_<source>；按契约扇入 bronze；含 schedule + 重试
│   │   ├── alerts.py               # 失败告警：取数 / 投递两个纯函数（sensor 只是壳）
│   │   ├── run-daemon.sh           # 常驻 daemon 的启动入口（容器的 CMD，也是排障入口）
│   │   ├── daemon_status.py        # 调度活着没：查 PG 的心跳与 tick（不看进程名）
│   │   └── run.py                  # 命令行跑一次某源的链（比 dagster CLI 快两个数量级）
│   └── verify/
│       ├── probe_catalog.py        # G0 探针，退出码有语义
│       ├── m1_pg_state.py          # DoD：结构 + 幂等 + 权限边界 + 锚点约束
│       ├── m4_orchestration.py     # DoD：按源拆 / 依赖真 / 落库即触发 / 失败不下传 / 扇入不串源
│       ├── m8_state_backend.py     # DoD：state 介质 / 跨进程记忆 / 双向权限边界 / 不混库
│       ├── m9_run_storage.py       # DoD：run storage 介质 / 进库 / 本地记忆退休 / 四向权限
│       ├── m10_schedule.py         # DoD：定时真会跑（心跳 / tick / run / asset 集合 / 不改坏数据）
│       ├── m11_retry_alert.py      # DoD：失败之后（重试真发生 / 产告警 / 成功不产 / webhook 真发出）
│       ├── m12_daemon_persist.py   # DoD：常驻真常驻（打死自动回来 / 人为停不擅自起来）
│       ├── m13_lexical_index.py    # DoD：词法索引（opclass / bigm 缩小候选 / 精确排序 / 可重建）
│       ├── m14_rag_g1.py           # DoD：RAG 骨架九组（五字段 / 引用回溯 / 拒答 / 降级 / 幂等 / G1 链）
│       ├── m15_vector_index.py     # DoD：向量索引（形状 / 跨进程确定性 / 换模型=新批次 / 1 万条基线）
│       ├── m16_hybrid_rrf.py       # DoD：RRF 融合（噪声门槛 / 顺序无关 / 门槛依据）
│       ├── m17_rebuild_index.py    # DoD：索引可重建（备份→真清空→重灌→比对→原样放回 —— B14）
│       ├── m18_release_control.py  # DoD：发布控制面（缺证据拒发 / 跨仓配对 / 改指针不重启即生效）
│       └── race_probe.py           # 不是 DoD：并发取证（多个 plan 同时跑会怎样）
└── data-model/        (git)
    ├── contracts/data/
    │   ├── doc_asset.schema.json    # 八件套：版本+ID+溯源+本体+完整性+PII+owner+时间
    │   └── record_event.schema.json # 事件：幂等键是业务键（record_id/type/occurred_at）
    ├── sources/                      # 源注册表：加源只改这里
    │   ├── seed_s3_apac.yaml         # 假数据源（20 份，含 2 份坏样本，lang=zh）
    │   ├── seed_s3_emea.yaml         # 第二个源（同契约，lang=en / pii=none）—— 验「只改 YAML」
    │   ├── seed_record_apac.yaml     # 第三个源，**换契约** —— 验「加一张表」
    │   ├── seed_record_emea.yaml     # 第四个源，同契约换租户 —— 验「同号记录跨租户不合并」
    │   └── seed_verify.yaml          # 探针专用源（不进定时任务）
    ├── ingest/                       # 接入作业
    │   ├── registry.py               # YAML → SourceSpec
    │   ├── fetch.py                  # ① 取清单（元数据 + 自己算 sha256；需要正文才读）
    │   ├── gate.py                   # ② 过契约（按契约分发报文翻译器）
    │   ├── land.py                   # ③ 落湖仓（契约驱动的幂等键 + 一批一次 append + 打 tag）
    │   ├── db.py                     # ④ 三张 ops/gov 表的写口（受限角色）
    │   └── run.py                    # 编排 + 提交式推进
    ├── seeds/make_seed.py            # 造假数据源（按契约分发：文档 / 事件）；--corpus 推真实手册
    ├── seeds/corpus/                 # 15 篇真实运维手册（每篇 12–19 个空行分隔段落 = chunk）
    ├── transforms/                   # SQLMesh 项目：raw → bronze → silver
    │   ├── config.yaml               # Trino 网关 + PG 状态库（sqlmesh 库 / state schema）
    │   ├── external_models.yaml      # 三张外部表声明（2 raw + 1 bronze.doc_text）—— 跨仓只传表 + 列
    │   └── models/
    │       ├── bronze/doc_asset.sql     # FULL，一 asset 一行，按 ingested_at 取最新
    │       ├── bronze/record_event.sql  # FULL，一 event 一行，按 (源, event_id) 收重复接入
    │       ├── silver/doc_object.sql    # 增量 upsert，一对象一行（业务键）
    │       ├── silver/record_current.sql # 增量 upsert，一记录一行当前态（迟到事件不回写）
    │       ├── silver/doc_chunk.sql     # FULL，正文按空行切块 + char 区间（P1 薄切）
    │       └── silver/evidence_anchor.sql  # FULL，锚点独立成表：locator 是 JSON，resolved 真算
    ├── docs/
    │   ├── table-catalog.md          # ← 表清单（契约冻结）：改表先改它，顺序不能反
    │   └── adr/
    │       ├── 0001-table-catalog-and-naming.md  # 命名规范 / PG 12 张 / bronze 用 FULL 的理由
    │       ├── 0002-evidence-anchor.md           # 锚点为什么必须独立成表
    │       └── 0003-lexical-index.md             # 词法索引：为什么编 pg_bigm / 为什么不能写 ILIKE
    ├── parse/                        # 解析层：字节 → 归一化文本（纯函数 + 一个作业）
    │   ├── extract.py                # content_type + bytes → 文本；失败编码成 status，不抛异常
    │   └── run.py                    # 读 bronze.doc_asset（走 Trino）→ bronze.doc_text，按内容指纹幂等
    ├── lakehouse/
    │   ├── catalog.py                # 唯一的 Iceberg 入口（含三个坑的规避 + ref 支持）
    │   ├── raw_tables.py             # raw 表定义（唯一真相：结构 + 分区 + 幂等键）
    │   ├── parsed_tables.py          # bronze.doc_text 定义（解析层的出口，EXTERNAL 给 SQLMesh）
    │   ├── rows.py                   # 契约报文 → raw 行（拍平 + 幂等键取值 + Arrow 组装）
    │   └── refs.py                   # tag / log / rollback —— 回看与回退只从这走
    ├── tests/                        # 契约测试：doc_asset 1 正 6 反 / record_event 1 正 5 反
    ├── verify/
    │   ├── m1_raw_tables.py          # DoD：raw 层四项（结构断言遍历所有表）
    │   ├── m2_ingest.py              # DoD：接入作业六条
    │   ├── m3_bronze.py              # DoD：薄切下游六条
    │   ├── m5_silver.py              # DoD：silver 五组（含重建安全回归）
    │   ├── m6_multi_source.py        # DoD：多源六组（含跨源同内容不互吃的回归）
    │   ├── m7_record.py              # DoD：加一张表六条（含「重导出不重复入库」）
    │   ├── m8_record_silver.py       # DoD：记录事实表九组（迟到事件 / 重开 / 跨租户）
    │   ├── m9_parse_chunk.py         # DoD：解析与切片八组（失败可见 / 块数同口径 / 锚点逐字回指）
    │   └── m10_evidence_anchor.py    # DoD：证据锚点七组（双向覆盖 / resolved 判别力 / 跨实现）
```

---

## 下一步（等这一步过了再说）

候选（会按做完这一步的实际情况定，不提前排）：

1. ~~**bronze → silver**~~ —— **已做（2026-12-03）**：`silver.doc_object` 用
   `INCREMENTAL_BY_UNIQUE_KEY`，一对象一行；两个失败的「只读新行」方案记在 `silver` 那节；
2. ~~**第二个源**~~ —— **已做（2026-12-03）**：欧非库只加了一个 YAML 就通了，
   顺带查出 bronze 跨源合并的真 bug。见「第二个源：把『只改 YAML』这句话拿去验」；
   ~~**剩下的尾巴：控制面还是单 asset**~~ —— **也已做（2026-12-03）**：每源一个 `raw_<source>`
   asset，扇入按契约，见「编排层 · 按源拆 asset」；
3. ~~**第二个契约**~~ —— **已做（2026-12-03）**：`record_event` 从契约一路到 `bronze.record_event`。
   见「第二张表：把『加一张表』拆开看」。
   ~~**没做的是它的 silver**~~ —— **也已做（2026-12-03）**：`silver.record_current` 一记录一行，
   口径是「只由 `occurred_at` 最大的那条事件决定」，见「记录事实表：同一套问题，换了个『流水』」；
4. ~~**调度**~~ —— **已做（2026-12-03）**：`ingest_all_hourly` 每小时整点跑 `ingest_all`
   （全部源一次 run，不含探针源）；`dagster-daemon` + PG 存储 + `max_concurrent_runs: 1`。
   见「调度：从『按需跑』变成『每小时自己跑』」。**没做的是 retry 与告警** ——
   现在 run 失败了没人知道，那是下一步；
5. ~~**Nessie 的 version store 要持久化**~~ —— **已修（2026-12-03）**：换 JDBC version store，
   commit 图存进 PG 的 `nessie` 库（`objs` / `refs` 两张表）。实测 `docker restart nessie`
   之后引用、数据、commit 历史一条不少，`load_table(..., ref=<tag>)` 照样读得回旧版本。
   注意它解决的是「重启不丢」，**不是**「删了能恢复」——`make clean` 连 PG 卷一起删，照样归零；
6. ~~**SQLMesh state 换 PG**~~ —— **已做（2026-12-03）**：搬到 PG 独立库 `sqlmesh`，
   `contexta_sqlmesh` 角色独占，业务角色连不上、它也碰不到业务表。
   见「state：从 duckdb 文件搬到 PG」。**并发也量过了**：见「并发：量过了」，
   结论是一部分人报错、不是静默坏掉（撞的是 SQLMesh 自己的 `_snapshots_pkey`）；
7. ~~**Dagster run storage 换 PG**~~ —— **已做（2026-12-03）**：搬到 PG 独立库 `dagster`，
   `contexta_dagster` 角色独占，CLI 与 UI 共用一份 run 记忆。见
   「控制面：run storage 从 SQLite 搬到 PG」。上 daemon 的两个前提（run storage 与 state
   都不在本地）现在都齐了；**并发量过了**，见「并发：量过了」，结论是一部分人报错、不是静默坏掉；
8. ~~**silver for record**~~ —— **已做（2026-12-03）**：见第 3 条；
   ~~**调度**~~ —— 见第 4 条；
   ~~**run 失败没重试没通知**~~ —— **已做（2026-12-04）**：三类 asset 挂 `RetryPolicy`，
   失败写告警文件、可推 webhook。见「失败之后：重试与告警」；
   ~~**daemon 只在想起来时活着**~~ —— **已做（2026-12-04）**：容器化 + `restart: unless-stopped`，
   从容器内部打死进程能自己回来。见「常驻：daemon 不能靠记性」；
   **还剩一条**：compute log 还写本地（容器里是命名卷），要不要进 S3 是个产品决定；
9. **告警真的推出去** —— **技术侧已就绪（2026-12-08），剩「填地址 + 选谁收」**。
   今天修掉了一个比「没地址」更前置的问题：`docker-compose.yml` 的
   `dagster-daemon.environment` 里**根本没有** `CONTEXTA_ALERT_WEBHOOK` ——
   也就是说，哪怕有人已经在 `infra/.env` 里填好了地址，**容器里的告警也永远不会发**。
   而症状极其安静：宿主机 `make verify` 跑得通（`WITH_ENV` 会加载 .env），
   容器里只是继续「只落文件」，而那是设计好的降级路径 —— 不报错、不红、像没出事。
   现在 compose 透传了这两个变量（默认空 = 保持原行为），`.env` 里填上即可生效
   （容器要 `make down && make up` 一次）。
   配套加了 `make alert-test`：用一条假告警走**真** `deliver()`，三种结果分得开 ——
   没配退 **2**（明说只落文件，不假装通过）、发失败退 1（打印
   `http-error:404` / `error:URLError`）、发出去了退 0（`sent:200`）。
   它和 m11 是互补的，不是替代：m11 验「代码会发」（自己起接收端，验完拆掉），
   `alert-test` 验「**你这台机器上填的那串地址**能发」。前者进回归，后者不能进 ——
   进了就等于让 CI 依赖别人的服务在线。
   **仍然缺的那一半是人的事**：得有一群人愿意被打扰，而且得说清楚
   「失败 run 该找谁」。这是团队约定，不是代码问题 —— 现在至少「配了但没生效」
   这一种失败被消掉了，剩下的只有「没人填」；
10. ~~**tag 清理约定**~~ —— **已做（2026-12-08）**：`serve/refgc.py` + `make refgc`
    + `verify/m29_refgc.py`（32 条断言）。先说量到的数：**691 个 tag**，
    其中 689 个是接入锚点 —— 待办写下时那句「还来得及」早就过期了。
    （**这两个数是结案当天上午的**。同日收盘已是 792 / 790 —— 每跑一轮 DoD 就多一批。
    判断口径没变，变的只是分母；引这两个数时带上时间。）
    判据最后定成「**谁还指着它**」，不是「多老了」：`release_*` 永久、回程票留最近 3 张、
    接入锚点**每个源各留 20 个**（全局留会被 421 个 `seed_verify` 锚点吃干净）、
    名字不认识的先不动。默认 `safe` 档只删「没人指着」的，实测 **0 个** ——
    这不是工具没干活，是这次终于把账算清楚了：剩下 689 个全被
    `ops.run_evidence.detail->>'tag'` 指着，而**删掉它们等于让那条审计记录永久不可重放**
    （`hash` 不能当 ref 用）。所以这个入口的主要产出不是「删了多少」，是三笔账：
    `reclaimable_now` / `blocked_by_evidence`（689，欠账）/ `orphan_evidence`
    （**32，已经丢了的可寻址性**）。最后一笔是顺手量出来的事故：历史上某几次重跑改名，
    让「拿 `detail->>'tag'` 读那一批」这条路在 721 次里**已经失败了 32 次**，
    而此前没有任何一处同时看「证据」和「引用」两边，所以它一直不可见。
    要动那 689 个得用 `--tier aged`，代价是那 32 条变 721 条 —— 那是保留期政策，
    不是一条命令行参数该顺手做的决定；
11. ~~**解析 + 切片（P1 的第三截）**~~ —— **已做（2026-12-04）**：正文第一次进湖仓。
    `bronze.doc_text`（EXTERNAL，解析作业写）+ `silver.doc_chunk`（FULL，按空行切、带 char 区间锚点）。
    实测 48 份解出正文、60 份 pdf/docx 明确标 `unsupported_format`、196 份历史版本标 `object_missing`；
    锚点 132/132 逐字回指。编排侧 `parse_doc_asset → silver_doc_chunk` 已接进每小时的链。
    见「解析与切片：正文第一次进湖仓」；
12. ~~**证据锚点独立成表**~~ —— **已做（2026-12-04）**：`silver.evidence_anchor`（FULL），
    locator 存 JSON，`resolved` 按区间截回原文真算而不是填占位。147 个 chunk 全覆盖、
    无孤儿锚点，三种改坏方式（偏移 / 长度 / 0-based）都全部失配。
    这一步排在索引和 RAG 之前做，理由只有一句：**上层一旦建在「锚点内联」的窄版形态上，
    P2 就要连着改四处**（表、API、索引 evidence 字段、评测集 id 格式）。
    见「证据锚点：resolved 必须是算出来的，不是标的」。
    顺带把 P0 一直没做的第三件事补了：**表清单与 ADR（`data-model/docs/`）**——
    那里现在是改表的入口，改表先改它，顺序不能反；
13. ~~**词法索引薄切**~~ —— **已做（2026-12-04）**：`idx.chunk_lexical` + `idx.index_release`，
    `pg_bigm` 编译进 PG 镜像，两个 GIN 分别管正文和标识符。批次号由内容算出（重建不产生新批），
    `data_release_id` 钉在 Nessie commit 上。见「词法索引：中文查得到，而且索引真的在干活」。
    一个只有两组数字值得记：两万行里索引返回的候选数 **200（= 真命中）** vs pg_trgm 的 **20000（= 全表）**；
    以及 `ILIKE` 会让索引**静默失效**（结果全对、速度全无）。
14. ~~**P1 的最后一截：RAG 骨架**~~ —— **已做（2026-12-04）**：`serve/{rag,citations,llm,idempotency,tools,api}.py`。
    五字段（`answer / citations / evidence_ids / release_id / trace_id`）+ mock provider + 无锚点拒答。
    G1 门通：`chat → retrieve → generate → citations`，假数据也带引用。见「RAG 骨架：一条命中的三种结局」。
    落地的三个判断值得记：
    ① **拒答用 200 不用 4xx**（它不是错误，是有理由的结果，重试对它没用）；
    ② **校验做不了就拒答**（Trino 挂 → `anchor_check_unavailable`，不放行）；
    ③ **幂等是唯一约束不是日志**（`INSERT ... ON CONFLICT` 抢，不「先查再写」）。见 ADR 0004。
    **P1 的三段（解析切片 / 索引 / RAG）到此齐了**，剩下的都是 P2：
15. ~~**索引还没进定时任务**~~ —— **已做（2026-12-04）**：`build_lexical_index` 挂在
    `silver_doc_chunk` 下游，全局一个 asset（不按契约拆 —— `ready` 唯一约束是全局语义）。
    接它的理由不是省事，是**配对会静默过期**：索引批次钉着 Nessie commit，
    手动跑的时候「改完文档忘了重建索引」不会报错，只会答旧内容。
    m10 加了两条断言：run 之后仍有 ready 批次，且 `data_release_id == 当前 Nessie main`。
    资产名随后改成 `build_index` —— 它现在建两路，叫 lexical 就是在名字上撒谎。
16. ~~**索引批次会累积**~~ —— **已做（2026-12-07）**：`serve/recycle.py` + `make recycle` +
    `verify/m26_recycle.py`（35 条断言）。判据最后定成了三条叠在一起：
    **①** 四类保护集各有理由（当前 ready / 指针指向的 / 最近 KEEP 个 / 硬约束），
    分开写是因为「为什么留这个」是回收唯一会被追问的问题，而这个问题的答案
    决定你是去调 `--keep` 还是根本不该删；
    **②** 硬约束是「删完必须还剩至少 1 个可回目标」，不满足就**整批不删** ——
    不是一个一个删到刚好，「删了 3 个才发现第 4 个不该删」比不删更难收拾；
    **③** 回收真正的前提是第三件：能从 manifest 的 `data_snapshot` 重建那一批，
    而重建要求「能按旧 commit 读数据」（待办 33）。所以这两件必须一起做、顺序不能反。
    实测：428 行 / 3 批 → 144 行 / 1 批（和语料块数 1:1）。
17. ~~**向量路（M3）**~~ —— **已做（2026-12-04）**：`idx.chunk_embedding`（0009）+ `serve/vector_index.py` + `serve/embedding.py`，
    与词法同一个批次、同一个事务。融合在 `serve/fusion.py`（RRF，k=60），检索默认 hybrid。
    三处没做完的写在 ADR 0005「未决」里，最要紧的是下面两条。
18. ~~**没有真实语料，也没有评测集**~~ —— **已做（2026-12-07 / 结案 2026-12-08）**。
    这条曾写着「目前**最大的**阻塞」，而它其实在 2026-12-07 就解除了 —— 只是没人回来改字。
    **①真语料**：`data-model/seeds/corpus/` 15 篇运维手册（支付错误码 / 网关重启 / 证书轮换 /
    限流 / 库切换 / 备份恢复 / 升级 / 发布回滚 / 消息积压 / 退款审批 / 租户隔离 / 数据保留 /
    记录 SLA / 监控阈值 / 值班升级），每篇 12–19 段，走完整链路进湖仓。
    **②评测集**：`evals/golden_v1.yaml` **41 条、100% 标注、0 条 unlabeled**
    （6 error_code / 10 procedure / 11 policy / 6 multi_hop / 8 no_answer），
    标注方式是「按 `object_uri` 查块列表、按内容挑锚点」—— **先标注再检索**，
    避免「跑一遍看看命中了什么，然后把命中的标成答案」。
    **③切分**：`split:` 块（哈希分层，不随机）→ dev 26 / holdout 15，见待办 36。

    **它当初说「无法验证」的三条，现在的状态**（这才是结案该写的东西，不是打个勾）：
    - **B12（`hybrid ≥ vector + 5pt`）**：可验证了，而且**结论是负的** ——
      切分后两个切分上都复现负增益，真因是「基准选错了」（拿一个拒答 0% 的模式当尺子），
      见待办 36 / 坑 88。**能验证的第一次，就证明了原来那句要求本身有问题。**
    - **B16（错误码 top5 ≥90%）**：6 条 error_code 题，够看出方向，不够卡 90% 的线
      （一条 = 16.7pt）。
    - **B13（rerank 对比）**：仍未做。它是纯比较实验，现在有标注意味着**做得出来**，
      但 41 条的规模只够判「有没有大变化」，不够判「提升了 5%」。
    语料侧剩下的账（探针占银层 55%、退役表空转）见坑 90。

19. ~~**编码器还是 mock**~~ —— **已做（2026-12-08）**：换成硅基流动 `bge-m3`（`serve/embedding.py`
    的 `SiliconFlowEmbedder`，`name = "bge-m3-siliconflow"`）。当时的两个要求都兑现了：
    接口不变、维度仍是 1024；融合门槛按新分布从 **0.20 重量到 0.58**（噪声上界 0.5415 /
    真实下界 0.6407，间隔 0.0335 → **0.0991**，近 3 倍）。
    这一条留在列表里的价值是它当时那句话：**「任何关于召回质量的话都不能拿它说事」** ——
    现在可以说了，而且说出来的是实测数（命中率 69.7% → 81.8%）。
    代价也记在那里：云嵌入**逐字节不可重建**（同文本 20 次出 8 个版本），
    所以 m15/m17 的判据从「md5 相同」改成「余弦 ≥ 0.9999」，见 `EMBEDDING_SWITCH.md`。
20. ~~**索引可重建性（B14）**~~ —— **已做**：`verify/m17_rebuild_index.py`，真的 `TRUNCATE` 三张表再重灌，
    验完把清空前的三张表**原样放回**（22 条断言；退路不烧，见坑 83）。
    最有价值的一条在清空之后、重灌之前：**必须查不到任何东西** —— 能查到就说明索引数据有第二处存放地，
    而那才是致命的架构泄漏（它不报错，只在「重建索引」这种罕见操作时暴露一次）。
21. ~~**发布控制面（B15）**~~ —— **已做**：`serve/release.py` + `ops.{release_manifest,release_pointer,eval_report}`。
    **`make release` 现在会拒绝**，理由 `no_eval_evidence` —— 这不是 bug，是它在工作。
    补出评测集之前这个项目发不出去新版本，这是刻意的（见 ADR 0006 末尾）。
22. ~~**评测 runner（C5 / C3）**~~ —— **已做（2026-12-04）**：`serve/evaluate.py` + `data-model/evals/golden_v0.yaml`。
    三态判分（`hit` / `miss` / **`unlabeled` 不进分母**）+ 无答案类不足 10% 拒收。
    最有价值的实测：两个库里都不存在的问题 → 词法拒答 100% / **向量 0%** / 融合 100%。
    **数字还没成**：6 条样本 4 条没填锚点，三个指标只有一个算得出来。
23. ~~**请求台账 + 坏例回捞（C8 / C10）**~~ —— **已做（2026-12-04）**：`ops.{chat_log,bad_case}`（0011）+ `serve/badcase.py`。
    核心是 `retrieval` 快照：回放不是「再答一遍」，而是把 chunk_id 序列逐条比，变量减到一个（索引）。
    三个新指标（P95 / 覆盖率 / 成本）的取数源就是它。**流量还没成**：`origin=api` 现在 0 行（之前那 33 行是 DoD 流量冒充的，已改标 verify 并清理，见坑 60）。
24. ~~**回归门（C11）**~~ —— **已做（2026-12-04）**：`serve/eval_gate.py` + `data-model/evals/gate.yaml`。
    **`make gate` 现在返回 `pass`**（2026-12-08 实测，41 条全标注、核心指标 0.6667 ≥ `min_value` 0.65）。
    它曾经长期返回 3（没法比）—— 因为金标集没标注，核心指标是 null。那个「没法比」态留着是对的。
    按 ADR 0008-D2，「核心指标不可比」时不降级成 pass。这是实话，不是故障。
25. ~~**埋点（C9）**~~ —— **已做**（结构 2026-12-04 / 去处 2026-12-07）：`serve/tracing.py` + `verify/m22_trace_spans.py`。三段 span 结构成立，业务 trace_id 与 OTel trace_id 并存。
    **span 现在有去处了**：`CONTEXTA_OTEL_EXPORT=file|console|otlp`，默认仍不导出（没 collector，开了也是静默失败）。`file` 不依赖新包，m22 ⑨ 用干净子进程 + 对照组验。
    `/healthz` 的 `tracing` 改成三态 `off / on:discarded / on:file:…` —— `on` 本身不是答案（坑 61）。
26. **P2 剩下的三件，都不是「再写点代码」能推进的**：
    **B13（rerank 对比）** 现在**做得出来了**（41 条全标注），但它回答不了「提升了 5%」——
    41 条上一条 = 2.4pt，要判 5pt 得先扩样本；**B16（错误码 top5 ≥90%）** 同理，
    6 条 error_code 一条 = 16.7pt，只能看方向不能卡线；**C6（CI 双流水线）** 要 GitHub Actions
    真跑一次才算验过，本地写完只能保证 YAML 语法对；**C7（`make gate g1`）** 和现在的
    `make verify` 高度重叠，做之前要先想清楚它到底多提供什么。
    **共同点没变：这三件卡的不是代码，是「样本量」和「有没有第二台机器」。**
27. ~~**上线检查清单（C13）**~~ —— **已做（2026-12-07）**：`serve/checklist.py` + `make checklist`。
    五项各带判据/证据/结论，三态 ok / warn / blocked；现在真实结论 2 通过 / 2 待定 / 1 阻断。
    **故意不进 `make verify`**：它必然有阻断项，天天红的 DoD 会教育所有人「红是正常的」。
28. ~~**C13 还欠一小步：清单只能靠人跑一遍看输出**~~ —— **已做（2026-12-08，坑 85）**：
    原来每一项都是「取数 + 判定」缠在一个函数里，于是它没有判据可言 ——
    只能跑一遍、看一眼、觉得合理。「人看一眼」不是判据，是**审阅**；而审阅的问题是
    它一次只看得到一个世界（库里此刻恰好长什么样），而清单要回答的是「换个状态它判得对吗」。
    那些状态大多数不会自己出现（索引落后于数据、指针悬空、权限给多了），
    等它们真出现时，你希望这份清单早就被验过。

    **拆法**：每个 check 拆成 `collect_*()`（连库/连文件，只管读到了什么）+
    `judge_*()`（纯函数，只吃一份 facts）。判据文案挪进 `CRITERIA`，五项一处登记在 `CHECKS`。
    `check_*()` 保留成组合，调用方不用知道分层。

    **`verify/m28_checklist.py`（47 条断言）验七件事**：结构成对 / **判定层是纯函数** /
    22 个分支逐一构造 / 判据不随结论变 / 取数失败 ≠ 通过 / 幂等 / 冒烟。
    其中「纯函数」不是靠注释声明的 —— ② 把 `lx.pg_conn` / `psycopg.connect` /
    `rb.state` / `rb.targets` / `eg.gate` 全打成「一调就抛」，再跑一遍 22 个用例，
    全过才算。**反事实实测过**：给 `judge_cost` 偷偷加一句 `lx.pg_conn()`，② 当场报 3 条红。

    **顺带修掉一个一直没人注意的不一致**：同一个 check 在 ok 分支和 blocked 分支
    写的判据是两句略有差别的话（ok 那句多一个「且声明行数 == 实际行数」）。
    读者没法拿两行对照 —— 因为摆在他面前的两行说的不是同一件事。
    现在每个 check 一句判据，所有分支共用，并由 m28 ④ 钉死。

    它进了 `quick` 档（0.79 秒）—— 纯判定部分不碰库，冒烟只跑一次 `run_all()`。
29. ~~**语料里堆了探针副本，而它们会影响标注**~~ —— **已做（2026-12-07）**：
    `serve/retire.py` + `idx.retired_asset` + `serve/corpus.py` + `make retire` / `make corpus-check`。
    **根因**：`m13` 的探针正文里没有时间戳（只有标题有），所以每跑一次回归就多一份同文副本。
    现在正文每段都带 stamp，同文副本恒为 1（m13 里写了为什么必须落在正文而不是标题）。
    **存量**：退役 43 个探针资产，最大同文副本 22 → 2。退役不动 raw/silver —— 那是账，不是缓存。
    **没做的那半**：m2 每轮还往 `_verify/<时间戳>/` 造 3 份新文档（内容各不相同，不产生副本，
    但总量在涨）。彻底收敛要动 raw 的生命周期（只追加层上的 TTL / 分区淘汰），那是另一件事。

30. ~~**`serving` 还没用来硬过滤索引**~~ —— **已做（2026-12-07）**：`lexical_index.read_chunks()`
    现在多一个 `include_test_sources` 开关，默认 **False**，白名单从
    `registry.serving_sources()` **现读**（不是拷一份常量 —— 常量会忘记更新，而忘记更新的
    表现是「新加的测试源悄悄进了生产视图」）。`build()` 透传同一对开关。
    连带必须动的地方正是当初写下的那两个：
    **①** `m13` ⑦⑧ 要显式 `build(force=True, include_test_sources=True)` —— 它们验的是
    探针链路，探针源现在**按结构性声明就不该进生产视图**，不显式开就等于自断输入；
    **②** 新增 `m13` ⑩「视图边界」四条断言：生产视图里没有 `serving=false` 的源、
    反事实验证「闸在动」（显式开开关时它们确实会进来）、少掉的正好是非 serving 源、
    当前 ready 批次也是干净的。
    效果是具体的：`_verify` 从生产索引里整源消失，`03-certificate-rotation.md` 不再被
    「重启网关」搜出一份探针副本。
    **仍然要做的是**：`serving` 现在只覆盖「源级」；同一源里按 asset 退役是另一道闸
    （`retired_asset`），两者必须都在，因为它们在回答两个不同的问题 ——
    「这个源算不算生产语料」和「这一份/这一批还算不算当前内容」。

31. ~~**测试源在服务视图里还会慢慢涨**~~ —— **已做（2026-12-07）**：`retire prune --keep-batches 3`。
    `suggest()` 治的是「同文副本」，而 `m2` 每轮造 3 份**内容各不相同**的文档 —— 不是副本，
    suggest 抓不到。所以补一条按**批次目录**退的路径：测试源只留最新 3 批，其余全退，
    比例从 22% 压回 7%。它挂在 `make verify` 开头（`prune-verify`），和 `purge-verify` 成对：
    开头清台账、开跑前收探针。
    **为什么放开头不放结尾**：放结尾的话，下一次单独跑 `make verify-rag` 会因为
    「上一轮刚被清干净」而红，而那种红和「检索坏了」长得一模一样。
    **仍然没治的是 raw**：只追加层上的 TTL / 分区淘汰还没做，退役只是把可见部分压住。

32. ~~**「superseded 批次是回滚的退路」这句话没有门**~~ —— **已做（2026-12-07）**：
    `serve/rollback.py` + `make rollback` + `verify/m25_rollback.py`（29 项 DoD / 32 条断言）。
    三件事一次说清：
    **①** 门本身：`rollback_to()` 在**一个事务**里同时改 `idx.index_release` 和 `ops.release_pointer`。
    只改一个的后果是「指针说 A 版、检索用 B 版」，两个读者都不报错（m25 ④ 用 `switch_pointer` 造出这个状态，
    断言体检判 `drifted` —— 这是「两个读者」这个说法的唯一实证）。
    **②** 清单不再撒谎：`checklist.check_rollback()` 从「数 superseded 行数」改成问 `rollback.state()`，
    并且要求至少有 1 个带 manifest 的可回目标（坑 66）。m25 用它做**反事实**：
    一致时判 ok、drifted 时判 blocked —— 一行代码证明这一项不再是常量。
    **③** `serving` 的缺省值顺手修了：dataclass 上曾有 `serving: bool = True`（坑 67）。
    **没做的是数据侧**：回滚之后索引钉旧 commit、Nessie main 还在新的那个上，所以「数据也退了」不成立。
    体检里 `data_lag` 单独一档显示，不并进 verdict（并进去的话，人会去修本来正确的那一半）。

33. ~~**数据侧也得能退，回滚才算三件套**~~ —— **已做（2026-12-07）**：`serve/nessie.py` +
    `ops.service_rollback`(0014) + m25 ⑩。这一条原本挂着一个问题：
    「回滚的目的是『服务答得对』还是『仓库里的数据也退回去』」。
    答案在实验里：**两个可以同时要**，因为 assign 是移动引用不是重写数据，
    「退回去」本身也是非破坏的 —— 和 ADR 0009「退役而非删除」是同一个思路。
    顺带否掉了原方案里「让读者按 manifest 钉的 commit 读」这条路：
    Trino 认不出 `catalog@ref`（CATALOG_NOT_FOUND），而 Iceberg 层的 time travel
    在这个项目里根本用不上（`silver.doc_chunk` 是视图，物理表只有 1 个 snapshot）。
    **尾巴（2026-12-08 已收）**：`_probe_data()` 原来只查两张表的行数，不校验 MinIO 里的
    文件是否被 GC —— 而实测那两句 `count(*)` 的**物理输入是 0 B**（读的是 manifest 的
    `record_count`，连 parquet 都不打开）。现在两道闸：真读一列 + 逐个 HEAD manifest
    声明的每个文件（存在 + 大小一致），见 `serve/datafiles.py` / `make data-files` / 坑 91。

34. ~~**语料是假的，所以分数也是假的**~~ —— **已做（2026-12-07，ADR 0012）**：
    `seeds/corpus/` 15 篇真实运维手册 + `make seed-corpus`；`evals/golden_v1.yaml` 41 条
    （6 error_code / 10 procedure / 11 policy / 6 multi_hop / 8 no_answer，全标注）。
    **先标注再检索**，避免「跑一遍看命中了什么，再把命中的标成答案」。
    真实读数：`top_k_hit_rate` lexical 33% / vector 85% / hybrid **70%**、
    `citation_accuracy` **100%**、`refusal_accuracy` **0.375**。
    顺带修了两个设计缺陷：**首次发布死锁**（没有基线 → `insufficient_evidence` → 拒绝发布
    → 永远没有基线；改成判绝对下限 + `reason: "first_release"`）和
    **`top_k_hit_rate` 的口径**（原来取的是 citations，那是过滤后的结果）。
    **留着的真缺口**：`refusal_accuracy` 0.375 不是阈值问题，是编码器问题 ——
    `mock-hash-v1` 是字面相似，没有「语义不相关」这个概念。`gate.yaml` 里已把它下调到 0.0
    并写死恢复条件（接真嵌入后必须回到 0.80 以上并重标无答案类）。
    **这一项要一直红着**，调低门禁不等于达标。

35. ~~**回滚窗口里的写入者还没有制度化的停法**~~ —— **已做（2026-12-07）**：
    `serve/writers.py` + `make svc-rollback ROLLBACK=writers` + m25 ⑪（16 条断言）。
    三件套真跑时，回滚完成 4 秒后 dagster 把 Nessie main 又写回去了（坑 76）；
    而回滚脚本**不知道自己是不是站在那个窗口里**。现在它知道了。

    **做了什么**：执行前探一次窗口（正在跑的 run / SCHEDULER 心跳 / schedule 状态），
    有 run 正在跑就拒（`writer_busy`），其余情况把结论写进回滚账的 `window` 那一件。
    三种「不拒但要说」的状态各自有名字：`queued` / `scheduled` / `stale`，
    加上 `unknown`（读不到 Dagster，这一项**没看成**）。

    **没做什么，以及为什么**：**没有自动暂停 schedule**。两个理由 ——
    ① 回滚脚本去改调度器状态，是让恢复动作顺便承担一个新的写入职责，
       而它自己崩在中间时，留下的状态是「调度停着、没人知道」，那时没有任何 DoD 会红；
    ② README 早就写过「生产上停整个调度器是错误答案」。只停一个 schedule 是对的方向，
       但那是调度层的能力（按环境/按源暂停），不该长在回滚脚本里。

    所以这次交付的是**知情的门**：它不替人做决定，它让人在动手前就知道自己是不是裸奔。
    **仍然手工的那一步**：真要让 `main` 待在你退回去的位置，还是得
    `docker stop ctx-dagster-daemon`（本地）或暂停该环境的 schedule（生产）。
    但现在报告会写明「这次回滚是在窗口里有写入者的情况下做的」——
    坑 76 那句「报告还写着 complete」不会再出现。

    **附带发现**：`ingest_all_hourly` 的真实状态是 `DECLARED_IN_CODE` 而不是 `RUNNING`，
    以及 `QUEUED` 不能算硬冲突 —— 两条都写进坑 82 了。

36. ~~**融合现在是负增益：hybrid 比 vector 单路低 15 个点**~~ —— **已做（2026-12-08，坑 88）**：

    原记录（2026-12-07，41 条全量）：

    | 模式 | top_k_hit_rate（k=5，41 条） |
    |---|---|
    | lexical | 0.333 |
    | vector | **0.849** |
    | hybrid | 0.697 |

    计划写的是 `hybrid ≥ vector + 5pt`，实测 `-15.2pt`。当时的诊断是
    「等权 RRF 前提不成立：两路质量悬殊，33% 稀释 85%」。

    **切分之后先看到的是：这个诊断只说对了一半，而且基准选错了。**

    切分（`golden_v1.yaml` 的 `split:` 块，哈希分层，不随机）：dev 26 条 / holdout 15 条。

    | 模式 | dev 26 条 | holdout 15 条 |
    |---|---|---|
    | lexical | 33% | 25% |
    | vector（无门槛，旧行为） | 76% | **92%** |
    | hybrid（旧行为） | 67% | 75% |

    负增益在两个切分上都成立（−9.5pt / −16.7pt），**不是过拟合**。到此为止和原诊断一致。

    但接着做反事实时，撞到了真问题（坑 88 的第二节）：

    **`-15.2pt` 是拿一个「拒答 0%」的模式当基准算出来的。** 无门槛的 vector
    命中率最高，是因为它**永远返回 k 条** —— 库里没有的问题它也答。
    拿它当基准，任何有拒答能力的模式都显得差。

    把门槛下移到检索层（`rag._gate_by_top1`）让单路也能说「没有」之后：

    | 模式 | dev 命中 | dev 拒答 | holdout 命中 | holdout 拒答 |
    |---|---|---|---|---|
    | lexical | 33% | 40% | 25% | 33% |
    | **vector（有门槛）** | 67% | **80%** | 75% | **100%** |
    | hybrid | 67% | 40% | 75% | 33% |

    **hybrid 与 vector 的命中率逐条相同，拒答率低 40~67pt。**
    也就是说：hybrid 能拒答，靠的不是融合，是那道门；
    融合本身在这套编码器下的独立贡献是**零**（词法路还会稀释）。

    **做了什么**：
    - `serve/evaluate.py`：`--split dev|holdout|full`，`split` 落 `ops.eval_report`
      （迁移 `0016`），`holdout_runs()` 让「这份验收集被看过几次」变成能 SELECT 的数
    - `serve/tune.py`：只在 dev 上搜，**报分布不报冠军**（26 条，1 条 = 3.8pt，
      90 组里最好那组几乎必然是噪声）；`split != 'dev'` 直接抛
    - `serve/fusion.py`：`cutoff_scope`（query/candidate）、`weights`
      （归一化，所以参数空间没有冗余方向）
    - `serve/rag.py`：`_gate_by_top1()`，门槛从融合层下移到检索层
    - `verify/m30_split_tune.py`：34 条

    **没做什么，和为什么**：
    - **没改 `DEFAULT_MODE`**（仍是 hybrid）。数据上 vector 更好，但「重启网关」
      这类查询的 top1 落在噪声区（0.189~0.222），vector 会拒它、hybrid 靠词法捞回来。
      **这是真实的功能损失，不是指标问题** —— 26+15 条不足以判这个取舍。
    - **没改默认权重**。dev 上 `w_lexical=0.3` 能把命中率从 67% 抬到 71%，
      但那是 **1 条**（21 条分母，1 条 = 4.8pt）。用 1 条之差改默认值，
      换来的只是「看起来调过了」。
    - **没换门槛数值**（仍 0.20）。它同时是噪声防线（`m16 ⑧` 断噪声上界 < 门槛），
      调低会让「不存在的概念」穿过去。要动它得先换编码器。

    **真正的结论**：这套编码器（`mock-hash-v1`，字面相似）下，融合没有可融合的东西。
    要拿到 `hybrid ≥ vector + 5pt`，前置条件是**换真嵌入**，不是继续调参。
    在那之前，这条的正确状态是「已知无增益，保留结构等真模型」，
    而不是「已优化」或「已放弃」。

    **换模型那天的作业清单已经写好了**：`infra/EMBEDDING_SWITCH.md`。
    里面是接口的四样契约、**九个跟着编码器走的量**（门槛 / 两条放宽的断言 /
    gate 下限 / 调参网格 / 维度 / 容量基线）、十步顺序，以及「哪些红是预期内的」。
    顺带在整理过程中挖出坑 89（模型开关在容器里读不到），已修。

37. ~~**编码器上限导致两条断言只能放宽，且放宽处必须写明恢复条件**~~ ——
    **已恢复（2026-12-08，换真嵌入当天）**。当时放宽的两条：
    m15 ⑥「top-5 里有相关」（正解 0.175 < 噪声上界 0.182）、
    m16 ⑧「间隔 > 0」（实测 0.0335）。恢复后：
    m15 ⑥ 收回「top-1 相关」且新增「相关/无关间隔 ≥ 0.15」；
    m16 ⑧ 收回「间隔 ≥ 0.05」（实测 **0.0991**，近 3 倍）。
    判据「把**不可满足的要求**和**还没满足的要求**分开写」这条**保留**，它是这轮的方法论；
    但具体动作已经执行完了，所以整条划掉。
    换编码器时的完整步骤仍留在 `infra/EMBEDDING_SWITCH.md` 第 3、4 条。

38. ~~**`m17` 每跑一次全量，就烧掉一次回滚退路**~~ —— **已做（2026-12-08，坑 83）**：
    原来只记了「续接修好指针、修不了退路」，把「退路被烧」当成**代价**接受了。
    它其实是**缺陷**：每跑一次全量，上一次发布的上一版（发布出问题时唯一能回去的地方）
    就永久消失，`ops.release_manifest` 还会多一块墓碑。实测跑完一轮：5 份 manifest
    4 份是墓碑，可回目标 1 → 0，而 31 项 DoD 全绿。

    **做了什么**：`serve/index_keep.py` + m17 改成
    **拷一份 → 清空 → 重建 → 比对 → 原样放回**。语义一字不改
    （「清空后查不到任何东西」那条照样靠真 TRUNCATE 才证得出来），
    只是把代价从**永久销毁**变成**临时占用**。放回是一个事务；
    `⑥` 组新判据是「可回目标数与清空前**相等**」（不是 `> 0`）。

    **为什么不是原来那两条路**：独立 schema 要改 `build()` 签名和所有读路径，
    还多出一条不变量「服务读哪个 schema」；`DESTRUCTIVE=1` 默认跳过等于承认
    这条总探针日常不验。拷贝不碰任何接口，而且**比重建便宜一个数量级**。

    **配套**：`idx.keep_*` 残留闸（有残留 → 退出码 6，**拒绝开始**，
    因为再清一次会覆盖三张表唯一的副本）+ `make index-restore` / `make index-keep`。

    **顺带解决了**：`m17` 现在幂等 —— 连跑两次可回目标都是 1 个。
    重建失败也不再是「必须人工介入」，`finally` 会从备份放回。

    **遗留现状（2026-12-08）**：改完那一刻库里是 **0 个可回目标** —— 那是**修复之前**
    烧掉的，新 m17 不会再让它变少，但也补不回来。当时 `⑥` 是 `0 == 0`：
    真的通过、也是**空转** —— 它保证「不比现在差」，保证不了「有退路」。

    同一天的全量跑完之后，退路自己长回来了：`m10` 真跑 `ingest_all`，数据往前走一版，
    `verify-rebuild` 建出的批次号随之改变，旧的 ready 批次被顶成 superseded，
    而它仍被 prod 指针的 manifest 指着 —— 可回目标 0 → **1**，`⑥` 从 `0 == 0`
    变回真的 `1 == 1`。

    这件事把「相等」这个判据的边界说清楚了：**它防减少，不防本来就没有。**
    「本来就没有」得靠另一条判据，而那不是 DoD 能给的 ——
    它要么来自一次真实发布，要么来自巡检（`make svc-rollback list` 打出来全是 ✗ 时就该发一版）。

    改 m17 时还撞出一个更深的 bug（坑 84）：`recycle.plan()` 只保护**当前 env**
    的指针，而 `idx.*` 是共享的一份索引 —— 于是 `m26` 以 `env='verify'` 跑回收，
    把 `prod` 指针指着的批次删了。已修，并加了反事实断言 `m26 ⑪`。

    **仍然没做**：备份是**全表拷贝**，真实语料下是 2× 临时磁盘占用。
    现在 698 行是毫秒级；到了 10 万块（约 300MB）也还能接受，
    真到千万级就该换成「只拷 index_release + 按批次流式拷贝」——
    但那是另一件事，不是现在。
