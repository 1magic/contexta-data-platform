# Contexta

> **这份手册住在 `data-platform/infra/README.md`，但讲的是整个工作区**（`Contexta/`，它本身不是 git 仓）。
> 文中所有路径一律相对**工作区根**书写：`data-model/…`、`data-platform/…`、`.venv/…`。
> 它和 Makefile 放在一起，是因为两者回答同一个问题——**怎么把这一摊跑起来**。

企业级 AI 数据平台。两个仓，一条边界——**谁写数据，谁负责**：

| 仓 | 独占写 | 一句话 |
|---|---|---|
| `data-model` | Iceberg 全部表（raw 由接入写，bronze/silver/gold 由 SQLMesh 写） | 数据真相的生产者 |
| `data-platform` | PG 全部表（idx / ops / gov）+ 对外 API | 服务态的生产者 |

跨仓只穿过两样东西：**catalog 里的表** + **Dagster asset key**。代码、配置、镜像都不算依赖。
连配置文件都不共享：`data-model` 有自己的 `.env.example`，不去读 `data-platform/infra/.env`。

---

## 当前状态（2026-12-03）

| 阶段 | 状态 | 证据 |
|---|---|---|
| **G0 地基** | ✅ 通过 | Trino × Nessie(REST) 能建 schema / 表 / **view** / 读回；元数据真落进 MinIO |
| **raw 层** | ✅ 成立 | 结构对、写得进、**按 tag 真的读得回旧版本**、Trino 读得到同一份数据 |
| **PG 结构 + 权限边界** | ✅ 成立 | 迁移幂等；受限角色能写 3 张表、不能 DDL / DELETE / ALTER |
| **版本锚点决策** | ✅ 落定 | 锚点 = `(ref, commit hash)` 二元组；A 案（接受 Nessie 语义）已落地，见下文第三条边界 |
| **接入作业** | ✅ 成立 | 四段式（fetch→gate→land→record）跑通：门禁拦得住、重跑不重复、锚点读得回、失败不丢批 |
| **G1 薄切下游** | ✅ 成立 | SQLMesh 从 `raw` 产出 `bronze`：Trino 读得到、去重真的生效、无改动不重刷 |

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
make up             # 起 postgres / minio / nessie / trino
make health         # 四项连通性

make probe          # G0：Trino × Nessie 能不能建 view
make test           # 契约测试：1 正 5 反

make migrate        # PG 迁移（只有 data-platform 能跑 DDL）
make raw            # 建 raw 表（data-model，幂等）
make verify-pg      # DoD：结构 + 迁移幂等 + 权限边界
make verify-raw     # DoD：raw 层结构 / 写入 / 锚点 (ref,hash) / 跨引擎

make seed           # 造 20 份假文档进 landing 桶（2 份故意坏的）
make ingest         # 跑一次接入：make ingest [SRC=...] [BATCH=...] [FULL=1]
make sources        # 注册表里有哪些源
make verify-ingest  # DoD：门禁 / 幂等 / 锚点 / 提交式推进 / 失败可见 / 跨引擎

make plan           # SQLMesh 只出计划不落库：看它打算做什么
make transform      # 重算 bronze（数据进了 raw 之后必须显式触发）
make verify-bronze  # DoD：稳定名字 / 口径 / 去重 / 无改动不重刷

make refs           # 有哪些 branch / tag
make refs-log N=20  # 最近 20 个 commit（message 里能看出是哪张表被动了）
make tag NAME=xxx   # 打 tag —— 回滚前、发版时、想回看某一点时
make rollback HASH=xxx YES=1   # ⚠️ 分支级回退，该分支上所有表一起回去
```

---

## 这一层的三条边界

### 1. 结构归平台，数据归生产者

`ops` / `gov` / `idx` 三个 schema 的 DDL **永远只有 `data-platform` 能跑**（`infra/migrations/`）。
但接入作业必须记游标、记运行证据、记坏数据——所以 `data-model` 通过受限角色 `contexta_model`
对这 3 张表有写权限：`ops.ingest_state`、`ops.run_evidence`、`gov.contract_violation`。

它**拿不到**：任何 DDL、任何 DELETE、`idx` 全部、迁移记账表 `mig.*`。
`make verify-pg` 会逐条验证「越界真的写不进」，不是只验证「该写的写得进」——否则给多了权限也照样全绿。

### 2. 迁移只增不改

`data-platform/infra/migrate.py` 会比对**已应用迁移文件的 checksum**。改历史迁移直接报错退出（码 6）。
理由很实在：改了历史迁移，别人的库和你的库就悄悄长得不一样了。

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

## transform 层：SQLMesh 在这里干什么

```
raw.doc_asset  ── SQLMesh (FULL) ──▶  bronze.doc_asset  ──▶  Trino / 下游读
（接入作业写）                         （一 asset 一行）
```

bronze 只做两件事：把 append-only 的 raw 收成「一个 asset 一行」，把类型固化下来。
不改名、不拼业务字段、不算指标——那是 silver 的事，改动频繁，不该污染这一层。
去重按 `ingested_at` 取最新（不是 `source_updated_at`：源侧时间会迟到、补录、乱序）。

三条硬约束，都是踩出来的：

### 1. 引擎走 Trino 网关，不直连 Iceberg REST

`infra/conf/trino/iceberg.properties` 里已经钉死「Trino 是全平台唯一的写入 gateway」。
SQLMesh 如果绕过 Trino 直接写 Nessie，平台就出现了第二个写入者——回滚、权限、审计全要重做。
所以宁可多一跳网络：`sqlmesh → Trino → Iceberg REST → Nessie`。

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
现在放在本地 `transforms/.state/contexta.duckdb`，够单机跑通；多人协作 / 多 worker 时必须换 PG
（那时 DDL 权归 data-platform，属于 G2 的事）。


---

## 七个坑（都踩过了，别再踩第二遍）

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

### 坑 7：duckdb 状态库的文件名不能叫 `sqlmesh.duckdb`

```
_duckdb.BinderException: Binder Error: Ambiguous reference to catalog or schema "sqlmesh"
- use a fully qualified path like "sqlmesh.sqlmesh"
```

duckdb 用**文件主干**当 catalog 名，而 SQLMesh 的 state schema 也叫 `sqlmesh`，
于是它分不清 `sqlmesh` 指的是 catalog 还是 schema。报错位置还特别误导——
出现在 migrate 的 rollback 分支里，看着像状态库迁移坏了。

改文件名即可（现在是 `.state/contexta.duckdb`）。schema 名是 SQLMesh 定的，改不了。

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
│   │   ├── docker-compose.yml      # postgres / minio / nessie / trino
│   │   ├── conf/trino/iceberg.properties   # catalog.type=rest（不是 nessie）
│   │   ├── migrate.py              # 迁移执行器（checksum 防改历史）
│   │   └── migrations/
│   │       ├── 0001_extensions.sql
│   │       ├── 0002_schemas.sql
│   │       ├── 0003_ops_state.sql  # ingest_state / run_evidence / contract_violation
│   │       ├── 0004_roles.sql      # 受限角色 contexta_model
│   │       └── 0005_nessie_anchor.sql  # 锚点列 last_ref/last_commit_hash + 约束
│   └── verify/
│       ├── probe_catalog.py        # G0 探针，退出码有语义
│       └── m1_pg_state.py          # DoD：结构 + 幂等 + 权限边界 + 锚点约束
└── data-model/        (git)
    ├── contracts/data/doc_asset.schema.json
    ├── sources/                      # 源注册表：加源只改这里
    │   ├── seed_s3_apac.yaml         # 假数据源（20 份，含 2 份坏样本）
    │   └── seed_verify.yaml          # verify-ingest 专用源
    ├── ingest/                       # 接入作业
    │   ├── registry.py               # YAML → SourceSpec
    │   ├── fetch.py                  # ① 取清单（元数据 + 自己算 sha256）
    │   ├── gate.py                   # ② 过契约（jsonschema）
    │   ├── land.py                   # ③ 落湖仓（一批一次 append + 打 tag）
    │   ├── db.py                     # ④ 三张 ops/gov 表的写口（受限角色）
    │   └── run.py                    # 编排 + 提交式推进
    ├── seeds/make_seed.py            # 造假数据源
    ├── transforms/                   # SQLMesh 项目：raw → bronze
    │   ├── config.yaml               # Trino 网关 + duckdb 状态库
    │   ├── external_models.yaml      # raw.doc_asset 的列声明（跨仓只传表 + 列）
    │   └── models/bronze/doc_asset.sql   # 一 asset 一行，按 ingested_at 取最新
    ├── lakehouse/
    │   ├── catalog.py                # 唯一的 Iceberg 入口（含三个坑的规避 + ref 支持）
    │   ├── raw_tables.py             # raw 表定义（唯一真相）
    │   └── refs.py                   # tag / log / rollback —— 回看与回退只从这走
    ├── tests/                        # 契约 1 正 5 反
    ├── verify/
    │   ├── m1_raw_tables.py          # DoD：raw 层四项
    │   ├── m2_ingest.py              # DoD：接入作业六条
    │   └── m3_bronze.py              # DoD：薄切下游六条
```

---

## 下一步（等这一步过了再说）

候选（会按做完这一步的实际情况定，不提前排）：

1. **编排**：把「raw 落盘 → 触发 transform」交给 Dagster，让 `make transform` 从手动步骤
   变成 asset 依赖。现在这一步是手动显式触发的，上了量就会漏跑；
2. **bronze → silver**：第二张表，顺手把「增量」这件事真正做起来
   （现在的 bronze 是 FULL，每次全量重算；数据量上来必须换 `INCREMENTAL_BY_UNIQUE_KEY`）；
3. **第二个契约 / 第二个源**：`raw_ticket_event` 之前先写契约（一次只写一个），
   顺手验证「加源只改 YAML」这句话是真的；
4. **tag 清理约定**：`release_*` 长期保留、`pre_rollback_*` 90 天、`seed_*.<batch>.*`
   随批次过期。tag 会堆积，现在只有 main + 几个批次 tag，还来得及定规矩。
