# Contexta 使用手册

> **这份文档回答「怎么用」。** 「为什么这样做」在 [`README.md`](README.md)（5300 行，
> 记的是坑与设计理由）。两份不重叠：这里只写入口、参数、预期输出、出错先看哪。
>
> 所有示例输出都是**真跑出来的**（2026-12-08，本机），不是示意。
>
> **开发到发布的流程契约**（环境、生命周期、并发/回滚、P2/P3/P4 接口）见
> [`WORKFLOW.md`](WORKFLOW.md)；本文只讲“怎么用”。
>
> **ADR 0014 起模型边界已改**：`data-model` 只放模型包；SQLMesh 运行时工程由 `ctx model compose` 合成（见 `docs/plans/model-platform-boundary-migration.md`）。

---

## 0. 先回答那个问题：有没有 UI

**没有自研前端。** 整个仓库里没有一行 HTML / TSX / Vue，没有 `static/` 也没有 `templates/`。
对外只有一套 JSON 接口。

但「没有 UI」不等于「只能盲敲命令」—— 现成能用的界面有五个，都是别人给的：

| 界面 | 地址 | 怎么起 | 能干什么 | 不能干什么 |
|---|---|---|---|---|
| **API 文档（Swagger）** | http://127.0.0.1:8000/docs | `make api` | 手点调 6 个接口、看请求/响应结构 | 不是给终端用户的产品界面 |
| **Dagster UI** | http://localhost:3000 | `make dagster` | 看 asset 依赖图、run 历史、日志、手动触发 | 启动慢；**和容器 daemon 冲突，见下方警告** |
| **Trino UI** | http://localhost:8080 | 随 `make up` 起 | 跑 SQL、看查询计划与物理读数 | 只有查询，没有数据管理 |
| **MinIO Console** | http://localhost:9001 | 随 `make up` 起 | 浏览桶、看对象、下载 parquet | `minioadmin` / `minioadmin`（本地开发凭据） |
| **Nessie UI** | http://localhost:19120 | 随 `make up` 起 | 看分支 / tag / 提交历史 | 只读浏览 |

> ⚠️ **`make dagster` 与容器里的 `dagster-daemon` 是二选一，不是叠加。**
> `dagster dev` 自己会起一个 daemon；容器里那个也在跑。两个 daemon 看同一份 PG 里的
> schedule 状态，**同一个整点会被 tick 两次**（同一小时跑两遍全量）。
> 想看 UI：先 `make daemon-down`，看完 `make daemon-up` 恢复。
>
> 只想让它按点跑、不想开界面 → `make daemon-status` 查心跳就够了，不用起 UI。

**为什么没有自研 UI**：这套东西的使用者是「做数据的人」，不是「查资料的客服」。
P1 的验收标准是链路带电（能采、能洗、能答、能回滚），UI 排在接口稳定之后。
真要给终端用户用，接 `/copilot/chat` 即可 —— 一个聊天框 + 引用列表就够，不需要新造后台。

---

## 1. 五分钟上手

### 1.1 前置

```bash
cd /Users/meng/Projects/git/Contexta
cp data-platform/infra/.env.example data-platform/infra/.env   # 只需一次
cd data-platform/infra
make env          # 建 .venv 并装两个仓的依赖（.venv 在 Contexta/ 根，两仓共用）
make up           # 起 PG / MinIO / Nessie / Trino + 常驻 daemon（首次会构建镜像）
make migrate      # PG 侧建表（只有 data-platform 能跑 DDL）
```

### 1.2 确认它活着

```bash
make health
```

```
[1/4] 容器状态
NAME                 STATUS
ctx-dagster-daemon   Up About a minute
ctx-minio            Up 3 days (healthy)
ctx-nessie           Up 3 days (healthy)
ctx-postgres         Up 3 days (healthy)
ctx-trino            Up 3 days (healthy)

[2/4] Nessie /api/v1/config      OK
[3/4] MinIO 桶                   contexta/  contexta-landing/
[4/4] Trino SELECT 1             1
```

四项有一项红就先修它，别往下走 —— 后面的每条命令都依赖这四样。

### 1.3 三条最短路径

| 我想…… | 命令 | 花多久 |
|---|---|---|
| 看检索效果 | `make api` → 打开 `/docs` → 调 `/rag/answer` | 1 分钟 |
| 灌一批新文档走完全链路 | `make seed-corpus` → `make ingest` → `make parse` → `make index` | 10~15 分钟 |
| 确认系统没退化 | `make verify` | 12 分钟（34 项 DoD，近千条断言） |

### 1.4 双栈：测试环境跑同一套 SQLMesh 脚本

**一份代码、一个 `transforms/` 项目，跑在两套互不相干的栈上。** 所有命令加 `STACK=test`
就切到测试栈；不加就是生产（`prod`），旧命令一字不用改。

> **两种用法都支持**：只起一套（最常见）或两套同时跑（同一个脚本要在两边各跑一遍）。
> 测试栈的端口已经和生产错开，所以同时起不冲突；只起一套时这些端口也无害 ——
> 它让「跑错栈」表现为 Connection refused，而不是悄悄连上另一套并写进去。

```bash
make up       STACK=test        # 起测试栈（生产栈可以同时在跑）
make migrate  STACK=test        # 建 ops/gov/idx（测试栈自己的 PG）
make ingest SRC=biz_test STACK=test
make plan     STACK=test        # 只出计划
make transform STACK=test       # 应用 + restate（EXTERNAL 表必须显式触发）

make stack    STACK=test        # 随时看「这条命令会打到哪个地址」
make down     STACK=test        # 停掉测试栈（保留数据卷）
```

隔离靠四样东西，端口只是其中最不容易出错的那一道：

| | 生产 | 测试 |
|---|---|---|
| compose 项目 / 命名卷 | `contexta` / `contexta_pg_data` | `contexta-test` / `contexta-test_pg_data` |
| 容器名前缀 | `ctx-` | `ctx-test-` |
| bucket / warehouse | `contexta` | `contexta-test` |
| 宿主端口 | 8080 / 5432 / 9000 / 19120 | 8081 / 5433 / 9100 / 19121 |

测试 BI 连对应栈的 Trino 查 silver 表（视图是 `CREATE OR REPLACE VIEW`，切换原子）：

```sql
-- 测试栈: localhost:8081   （生产栈: localhost:8080）
SELECT * FROM iceberg.silver.doc_object;
SELECT * FROM iceberg.silver.record_current;
SELECT * FROM iceberg.silver.doc_chunk;
```

**什么会随栈变、什么不会：**

| 内容 | 随栈变？ |
|---|---|
| `transforms/models/**/*.sql` / `external_models.yaml` | ❌ 完全不改 |
| 模型名 / `gateway: trino` / `dialect` / `start` | ❌ 它们进 snapshot metadata，改了 = breaking |
| Trino / PG 的连接（host·port），SQLMesh state 库 | ✅ `.env.test` + `SQLMESH__*` 覆盖 |

**三条红线**（少一条就会串台，而且都不报错）：

1. **state 库必须是另一个 PG 实例**（compose 项目名隔离命名卷 + `PG_PORT` 错开）。
   共用 state 时，测试栈 `plan` 完，生产栈会认为「模型没变、表都在」而**静默跳过**。
2. **桶必须分开**（`S3_BUCKET` 不同）。Nessie 的 warehouse location 是单值，两个 catalog
   指向同一批 S3 路径会互相把对方的文件当孤儿。
3. **容器名 / compose 项目名必须分开**（`CTX_CONTAINER_PREFIX` / `COMPOSE_PROJECT_NAME`）。

**dev 环境怎么用**：`make plan-dev STACK=test` 把视图建到 `silver__dev`，生产的
`silver.doc_chunk` 不受影响，用来验「这段 SQL 语义对不对」。
⚠️ dev 环境**不要** `--restate-model`：同一个栈里 dev 和 prod 共享物理表
（fingerprint 相同就复用），restate 会真的重写它，生产视图跟着变。

**发布到生产**：SQLMesh 没有跨栈 promote。测试栈验过之后，在生产栈重跑同一份代码：

```bash
make plan STACK=prod && make transform STACK=prod
```

`transforms/` 在两边跑出的是同一批 fingerprint，只是写进各自的 Nessie / warehouse。

---

## 2. 功能地图

按「数据从哪来 → 到哪去 → 谁能用」排：

| 能力域 | 一句话 | 主入口 | 验收 |
|---|---|---|---|
| **接入** | S3 落地桶 → 门禁 → raw 表，提交式推进 | `make ingest` | `make verify-ingest` |
| **转换** | raw → bronze → silver，SQLMesh 管口径与快照 | `make transform` | `make verify-bronze` / `verify-silver` |
| **解析** | 字节 → 正文 → 切块 + 逐字锚点 | `make parse` | `make verify-parse` / `verify-anchor` |
| **索引** | 切块 → 词法索引 + 向量索引，可整批重建 | `make index` | `make verify-index` / `verify-vector` / `verify-rebuild` |
| **检索** | 两路召回 + RRF 融合 + 噪声门槛 | `/rag/search` | `make verify-hybrid` |
| **问答** | 检索 → 引用校验 → 生成，证据不成立就拒答 | `/rag/answer` | `make verify-rag` |
| **评测** | 41 条标注集，三态判分，dev/holdout 分离 | `make eval` | `make verify-eval` |
| **回归门** | 新报告 vs 基线，阴跌要拦 | `make gate` | `make verify-gate` |
| **发布** | 六组件齐 + 评测证据 + 红线，缺一拒发 | `make release` | `make verify-release` |
| **回滚** | 代码 / 索引 / 数据三件一起退 | `make svc-rollback` | `make verify-rollback` |
| **治理** | 同文副本退役、索引批次回收、引用 tag 回收 | `make retire` / `recycle` / `refgc` | 各自 `verify-*` |
| **观测** | 请求台账、坏例回捞、埋点、告警 | `make ledger` / `badcases` / `alert-test` | `make verify-ledger` / `verify-trace` |

全量命令列表：`make help`（110 个目标，每个带一行注释）。

---

## 3. 数据接入

### 3.1 先认识数据源

```bash
make sources
```

```
seed_s3_apac     doc_asset@1.0.0      s3://contexta-landing/seed_s3_apac/     [生产]
seed_s3_emea     doc_asset@1.0.0      s3://contexta-landing/seed_s3_emea/     [生产]
seed_record_apac record_event@1.0.0   s3://contexta-landing/seed_record_apac/ [生产]
seed_record_emea record_event@1.0.0   s3://contexta-landing/seed_record_emea/ [生产]
seed_verify      doc_asset@1.0.0      s3://contexta-landing/_verify/          [测试]
```

**`[测试]` 那个是你该用的。** 它 `serving: false` —— 灌多少轮都不会进生产检索。
验证、试错、跑 DoD 一律用它，否则测试数据会混进线上答案，而且不会报错。

新增一个源 = 在 `data-model/sources/` 加一个 YAML。`serving` 字段**必填且没有缺省值**
（曾经写成默认 `true`，结果漏写就静默进生产）。

### 3.2 造数

```bash
make seed SRC=seed_verify              # 20 份假文档，其中 2 份故意坏的
make seed-corpus                       # 真实运维文档（seeds/corpus/，15 篇）
make seed-corpus ONLY=09               # 只传第 9 篇
```

「2 份故意坏的」是给门禁用的 —— 接入作业必须拒掉它们，否则 `make verify-ingest` 会红。

### 3.3 跑一次接入

```bash
make ingest SRC=seed_verify            # 增量（按水位）
make ingest SRC=seed_verify FULL=1     # 忽略水位，全量重扫
make ingest SRC=seed_verify BATCH=batch_20261208_01   # 指定批次号（重跑同一批）
```

四步走，输出就是这四行：

```
① fetch   2 个对象
② gate    过 2 条，拒 0 条
③ land    落 0 行，重复跳过 2 行
④ record  水位推到 2026-12-08T07:18:29Z
```

**「落 0 行、跳过 2 行」不是失败，是幂等生效。** 判据是「同一批数据跑两遍，第二遍行数不变」。
看到这个说明是对的。

水位是**提交式推进**：只有 land 成功才推水位。中途挂了下次会重扫，不会漏数据。

### 3.4 验收

```bash
make verify-ingest
```

六条：门禁真的拒了坏数据 / 幂等 / 锚点是 (ref, hash) / 提交式推进 / 失败可见 / 跨引擎可读。

---

## 4. 转换与清洗

### 4.1 只看不动

```bash
make plan        # SQLMesh 只出计划，不落库
```

**改任何 `.sql` 之前先跑这个。** 它会告诉你「打算重算哪几张、影响多少行」，
比改完直接 apply 再后悔便宜。

### 4.2 重算 bronze

```bash
make transform
```

两步，缺一不可：

1. `sqlmesh plan --auto-apply` —— 应用模型定义变更（没改就是一句 `No changes`）
2. `sqlmesh plan --restate-model bronze.doc_asset --restate-model bronze.record_event` —— 强制重算

**为什么必须显式 restate**：`bronze` 的源是 EXTERNAL 表（raw 表），SQLMesh 看不见它的
**内容**变化，只看得见定义变化。不 restate 就停在旧快照上，看起来跑了其实没生效。
更坑的是：带 `--restate-model` 的 plan **不做模型 diff** —— 所以改完 SQL 直接 restate
会静默沿用旧 snapshot。这就是必须跑两次的原因。

### 4.3 解析与切块

```bash
make parse
```

同样是两步：`parse.run`（按内容指纹幂等）→ `restate silver.doc_chunk`。

输出：

```
解析完成：写入 0 行，跳过 913 行
```

**「跳过 913」= `bronze.doc_text` 的总行数** —— 这个数对不上就说明没真读到数据。
写入 0 是因为全解析过了。

### 4.4 验收

```bash
make verify-bronze     # 稳定名字 / 口径对 / 去重真生效 / 无改动不重刷
make verify-silver     # 当前态 / 一对象一行 / upsert 不追加 / 重建不丢
make verify-parse      # 失败可见 / 块数同口径 / 锚点逐字回指 / id 稳定
make verify-anchor     # 双向覆盖 / resolved 有判别力 / locator 结构受控
```

### 4.5 看血缘

```bash
# 表级：模型之间谁依赖谁，生成一张 HTML
../../.venv/bin/sqlmesh -p ../../data-model/transforms dag /tmp/lineage.html

# 列级：某列从上游哪张表的哪列来
../../.venv/bin/python -c "from sqlmesh.core.context import Context; from sqlmesh.core.lineage import column_dependencies as c; x=Context(paths='../../data-model/transforms'); x.load(); print({k: sorted(v) for k, v in c(x,'silver.doc_object','current_asset_id').items()})"
```

两条都**不用 infra 起着**——只读模型定义，不查 Iceberg、不碰 state（实测把 Trino 和状态库都指到死端口，
照样出结果）。三个坑：① `dag` 是**表级**，没有列；② 它的 JS 从 unpkg CDN 拉，断网打开是白纸，
输出放 `/tmp`（仓里没有 `build/`，也没 ignore 它）；③ 列级只给**直接上游一跳**，多跳自己递归，
而且改完模型**要重新 `load()`** 才看得见——同一个 Context 不 reload 会一直返回旧值，不用重启进程但要 reload。

### 4.6 引擎：SQLMesh 只走 Trino；Spark 是独立作业

**当前拓扑**：SQLMesh 只有一个网关（trino）。Spark **不在网关里**——它由独立作业（Dagster asset）
执行，产出表在 `data-model/transforms/external_models.yaml` 里声明只读，和 `raw.*`、
`bronze.doc_text` 完全同一条路径（「能力决定归属」：纯 SQL 能算的交给 SQLMesh 拿血缘，
算不出来的由作业写、SQLMesh 只声明）。

为什么不是「加个 Spark 网关」：SQLMesh 0.236.4 的 Spark 适配器在 Iceberg v2 表上写入会**静默失效**
（建出空表、0 snapshot、plan 照样报成功）。根因与取证见 `infra/ROADMAP.md` §5.3。

`config.yaml` 里三个键的现状：

| 键 | 管什么 | 现在 |
|---|---|---|
| `default_gateway` | 谁建虚拟层、谁的连接给 CLI 兜底 | trino（建视图必须它） |
| `model_defaults.gateway` | 模型的计算在哪个引擎上跑 | trino |
| `model_defaults.dialect` | 模型 SQL 按哪种方言渲染 | trino |

⚠️ `model_defaults.gateway` 看着和 `default_gateway` 完全是冗余，但**不能删**：它会被写进
每个模型的 metadata（渲染 SQL 头部有一行 `gateway trino`），删掉会判为 breaking change。
2026-12-10 实测：删了立刻报 `Directly Modified: silver.record_current (Breaking)`。

#### 验这个环境能不能跑 Spark 作业

```bash
make spark-setup                   # 第一次/换机器：下 jar + 写宿主机 hosts
make verify-spark                  # 宿主机：五段
make verify-spark WHERE=container  # 容器里同一套
```

五段：java/pyspark → jar 存在 → catalog 连得上 → 真读一张表 → **真写 scratch 表并提交 snapshot**。
最后一段才是判据：读全绿、写失败完全可能。

**两边都要跑**，因为这是两套网络（宿主机得靠 hosts 文件把 minio 指到 127.0.0.1，
容器里 minio 是真主机名）。「宿主机全绿、容器全红」是这套环境最可能的失败形态。

| | 宿主机 | 容器 |
|---|---|---|
| jar | `~/.cache/contexta-spark/jars/` | `/spark-cache/jars/`（只读挂载，同一份文件） |
| Nessie REST | `http://localhost:19120/iceberg/` | `http://host.docker.internal:19120/iceberg/` |
| S3 端点 | `http://localhost:9000` | `http://minio:9000`（容器网络直接解析） |
| hosts 覆盖 | `JAVA_TOOL_OPTIONS=-Djdk.net.hosts.file=…`（`make` 注入） | 不注入（minio 是真主机名） |

探针是**独立脚本**，不读 `config.yaml`：默认宿主机视角，容器地址由 `make verify-spark` 传参。
刻意如此——它验的是「这个环境」，不是「某个配置文件写得对不对」。

四个坑，都踩过：

① **jar 版本是咬死的**。`iceberg-spark-runtime-3.5_2.12` 对应 Spark 3.5 + Scala 2.12，
和 `requirements-dev.txt` 里钉的 `pyspark 3.5.x` 是一对。单独升其中一个，症状是
`NoClassDefFoundError` / `NoSuchMethodError`，报错里全是 Spark 内部类名，看不出是版本问题。

② **宿主机要 hosts 覆盖**：Nessie 的 `/v1/config` 把 `s3.endpoint` 下发成 `http://minio:9000`
（容器内主机名），宿主机解析不到，而且**客户端覆盖不掉**（`s3.endpoint` 设成 localhost 也没用）。
做法是用 `-Djdk.net.hosts.file` 把 `minio` 指到 `127.0.0.1`：不动 `/etc/hosts`、不要 sudo。
这个文件**只该在宿主机生效**（容器里 minio 是真的），所以不能写进作业代码，
而是 `make` 目标里用 `JAVA_TOOL_OPTIONS` 注入（`infra/Makefile` 的 `WITH_ENV`）——
pyspark 的 gateway 是 `bin/spark-submit` 起的子 JVM，环境变量一路继承，一个变量就够。
将来对象存储换成公网 DNS（OSS 等），这条自然失效，连同 `make spark-setup` 里那行一并删掉。

③ **不需要 aws-java-sdk-bundle**。Iceberg 的 `S3FileIO` 自带 shaded AWS SDK v2，
`iceberg-aws-bundle` 已经包含；`hadoop-aws` 那条路（约 290 MB）是给 `fs.s3a` 用的，走不到。

④ **容器里改模型后 plan 会挂**（和 Spark 无关，但同一个坑面）：SQLMesh 把模型定义缓存写在
**项目目录**的 `.cache/` 下，容器里 `/ctx` 是只读挂载 → 缓存未命中要写新条目时
`[Errno 30] Read-only file system`，整个 plan 挂掉。**模型没变时完全正常**（全命中、不写盘），
所以症状是「改完模型，容器里的整点 run 开始红，宿主机 `make plan` 一直是好的」。
compose 里已经用 `SQLMESH__CACHE_DIR=/tmp/sqlmesh-cache` 解决。

#### 给 Spark 作业加一张表（C 方案的落地清单）

1. **作业写表**：落到 `iceberg.<schema>.<table>`；表结构的唯一真相在 `data-model/lakehouse/*_tables.py`
2. **声明只读**：在 `data-model/transforms/external_models.yaml` 加一段
   （`name` + `description` + **全部 `columns`**）—— EXTERNAL 不执行查询，列类型推不出来，必须写全
3. **下游引用**：SQLMesh 模型里 `FROM iceberg.<schema>.<table>`，血缘自动接上
4. **编排触发**：Dagster asset 的 `compute_kind` 用 `"spark"`；下游 sqlmesh asset 照抄
   `_make_bronze_asset` 的 `--restate-model` 写法

第 4 条是 C 方案**唯一**需要人工记住的一条：**SQLMesh 看不见外部表的内容变化**，
所以重算必须由编排层显式触发 —— 这也正是 Dagster 存在于这条链上的理由。

#### 已落地的第一个作业：`mig.clean_doc_asset`（2026-12-10）

上面的清单已经不是纸面的了，有一张表走完了全程。**它是后续所有迁移作业的样板**：

| 文件 | 职责 |
|---|---|
| `data-model/mig/spark.py` | Spark 会话工厂（作业侧唯一一份 conf，环境变量 + 默认值） |
| `data-model/mig/clean_doc_asset.py` | 作业本体：`raw.doc_asset` → `mig.doc_asset` |
| `data-model/lakehouse/mig_tables.py` | `mig` 层表结构真相（列与分区**照抄 raw**） |
| `data-model/transforms/external_models.yaml` | SQLMesh 侧的只读声明（14 列） |
| `data-platform/orchestration/definitions.py` | `mig_doc_asset` asset + `MIG_JOBS` 注册表 |

为什么拿这个当第一个作业：它的清洗逻辑（`ROW_NUMBER` 去重）已经有 Trino 版
（`bronze.doc_asset`），**能对拍**。对拍是这条链路唯一的正确性证据 —— 「跑绿了」
什么都证明不了（SQLMesh Spark 网关那次就是跑绿、有表、0 行，见 ROADMAP §5.3）。

```bash
# 宿主机
cd data-model && python -m mig.clean_doc_asset

# 容器里（整点 run 走的就是这条）
docker exec -e CONTEXTA_SPARK_CACHE=/spark-cache -w /ctx/data-model \
    ctx-dagster-daemon python -m mig.clean_doc_asset

# 经编排层触发（会顺带验证 subprocess + JSON 那条接线）
dagster asset materialize -f orchestration/definitions.py --select mig_doc_asset
```

实测结果（2026-12-10，1029 行）：

| 环境 | 耗时 | 写入 |
|---|---|---|
| 宿主机直跑 | 33 s | 1029 行 |
| 宿主机经 Dagster | 56 s | 1029 行 |
| 容器内直跑 | 30 s | 1029 行 |

**对拍**：`mig.doc_asset` 与 `bronze.doc_asset` 双向 `EXCEPT` 均为 **0 行**，
内容逐行一致（不是只比行数）。重复跑幂等：`INSERT OVERWRITE`，行数不变。

两个必须知道的点：

① **容器里要 `CONTEXTA_SPARK_CACHE=/spark-cache`**。作业默认按宿主机视角找
`~/.cache/contexta-spark/jars`，容器里那份是只读挂到 `/spark-cache` 的。
compose 里已经配好；漏了的症状是 `ClassNotFoundException: …SparkCatalog`，
看着像「镜像缺 jar」，实际是路径指错，而宿主机一切正常。

② **Iceberg 的 `$snapshots` 只有 1 条，这是平台级现象，不是丢历史**。控制台查：

```sql
SELECT * FROM iceberg.mig."doc_asset$snapshots"   -- 只有 1 行，parent 为空
```

`raw.doc_asset`（被接入作业 append 过多次）也一样，所以是 Nessie 的 Iceberg REST
实现每次 commit 重写 metadata 文件所致，与 Spark 无关。**历史在 Nessie 的 commit 链里**：

```bash
curl -s "http://localhost:19120/api/v1/trees/tree/main/log?max-records=20"
# Update ICEBERG_TABLE mig.doc_asset / Create ICEBERG_TABLE mig.doc_asset …
```

真正的判据是「**写过 / 没写过**」：写过 → `snapshots≥1` 且有 `$files`；
没写过 → `snapshots=0` 且 `files=0`（那个 bug 的空壳表就是这样）。
时间是查 Nessie commit，不是查 `$snapshots` —— 这也是 `lakehouse/refs.py` 里
「换引用 = 换时间点」那句话的实际含义。

#### 第二个作业，也是第一个 **join**：`mig.clean_record_activity`（2026-12-10）

样板升级：从「单表去重」到「事件流 LEFT JOIN 记录当前态」。旧平台那批清洗脚本
大多长这样（流水 + 主档关联 + 派生指标），所以这个比第一个更能代表真实迁移。

| 文件 | 职责 |
|---|---|
| `data-model/mig/clean_record_activity.py` | 作业本体：`raw.record_event` → `mig.record_activity` |
| `data-model/lakehouse/mig_tables.py` | `_record_activity()`：27 列，四段结构 |
| `data-model/transforms/external_models.yaml` | SQLMesh 只读声明（27 列） |
| `data-platform/orchestration/definitions.py` | `MIG_JOBS` 加一行 → 自动生成 `mig_record_event` asset |
| `data-platform/verify/m34_mig.py` | `make verify-mig`：六项对拍 + 判别力自检 |

**列分四段，顺序不是随意的**：1-13 事件本体（与 `raw.record_event` 同序 → 可 EXCEPT 对拍）、
14-15 从 payload 解出（`event_status` / `event_assignee`）、16-24 记录维度
（与 `silver.record_current` 同义 → DISTINCT 后逐列对拍）、25-27 派生
（`event_seq` / `is_latest_event` / `seconds_since_created`）。
分段是为了「哪一段出错一眼可辨」，混在一起只能靠肉眼。

**两个相互独立的对照物**（这是选它的真正理由，不是因为它简单）：

| 对拍 | 比什么 | 能抓到的错 |
|---|---|---|
| ↔ `raw.record_event`（13 列双向 EXCEPT） | join 有没有改变左侧 | 列被 CAST 掉、别名覆盖、丢行 |
| ↔ `silver.record_current`（DISTINCT 后 9 列双向 EXCEPT） | 聚合口径有没有漂 | `GROUP BY` 漏 `tenant_id` → 跨租户串单 |

⚠️ **时间列：两边显示差 8 小时，这不是 bug，但会骗人**（实测结论）：

| 环节 | `occurred_at` 显示 |
|---|---|
| Trino（原值） | `2026-11-20 08:00:00 UTC` |
| Spark（会话时区 Asia/Shanghai） | `2026-11-20 16:00:00` |
| Spark 写回后 Trino 读 | `2026-11-20 08:00:00 UTC` ✅ 往返无损 |

成因：Iceberg 的 `timestamptz` 落 Spark 就是 `timestamp`（无时区），Spark 按会话时区
显示；Trino 按 UTC 显示。**存储安全，比对危险** —— 所以 `verify-mig` 全部在 Trino 侧执行，
两端落在同一个时钟上。别两边各看各的，会误判成「迁移整体偏移 8 小时」。

实测结果（621 事件 / 58 记录）：

| 环境 | 耗时 | 写入 |
|---|---|---|
| 宿主机直跑 | 35 s | 621 行 |
| 宿主机经 Dagster | 37 s | 621 行 |
| 容器内直跑 | 41 s | 621 行 |

`make verify-mig` 的输出（六项全 PASS）：

```
① mig.doc_asset：1029 行 / snapshots=1 / files=6
   mig.record_activity：621 行 / snapshots=1 / files=43
② 双向差集 mig→bronze=0、bronze→mig=0
③ 双向差集 mig→raw=0、raw→mig=0
④ 双向差集 mig→silver=0、silver→mig=0
⑤ 序号违规 0 张 / latest 违规 0 张
⑥ raw 621 行 → 输出 621 行
⑦ 判别力自检：把 event_count 加 1 → 比出 58 行差异
```

第 ⑦ 项值得单独说：它**故意造一处已知差异**，证明 ④ 那条对拍不是恒真式。
如果两边 SELECT 都因为某个条件返回空集，`EXCEPT` 两个空集恒等于 0，脚本会一直绿着
但不工作 —— 恒真的断言比缺失的断言更坏。

还有一条业务口径值得记住，从实测里看到的真实分布：**105 条关闭类事件，但只有 1 条记录
当前处于终态**。也就是说绝大多数记录都是「关闭后被重开」，这些记录的 `record_closed_at`
必须回到 NULL 而不是留着上次的关闭时间。这个口径和 `silver.record_current` 完全一致
（④ 已经验过），也是这个 join 最有业务价值的一列：**事件发生时的状态 ≠ 记录当前状态**。


---

## 5. 索引

### 5.1 建索引

```bash
make index          # 增量：语料没变就空转（秒级）
make index-force    # 强制重建：改了抽取/规范化逻辑、或换了编码器
```

两路一起建：`idx.chunk_lexical`（Postgres 全文 + 子串）和 `idx.chunk_embedding`（HNSW 向量）。
批次号形如 `irx_e33f1cbaa061113e`，从数据指纹 + 编码器名算出来 —— 所以「同一份数据 + 同一个编码器」
永远得到同一个批次号，这是可重建性的基础。

### 5.2 看账

```bash
make index-stats
```

```
irx_e33f1cbaa061113e  ready        349/349   data=8c70912d3511  2026-12-08 08:12:42
irx_b3872558a52eda22  superseded   349/349   data=fd7873c9a136  2026-12-08 08:08:19
irx_556fd045aafec3dc  superseded   349/349   data=be7abeb94a80  2026-12-08 01:48:29
```

三列要看：`ready` 的是服务正在用的；`349/349` 是「向量数 / 块数」，对不上就是半成品；
`data=` 是它从哪版数据建的。

### 5.3 重建与残留

```bash
make verify-rebuild    # 真清空 idx.* 再重灌，检索结果必须逐条一致
make index-keep        # 看有没有残留的备份表
make index-restore     # 把备份放回真表（只有重建崩在半路时才需要）
```

`verify-rebuild` 是索引可信的唯一硬证据：清空后重灌，同样的问句必须返回同样的结果。
它依赖编码器**确定性** —— 换真嵌入模型时这条最容易先红（见 `EMBEDDING_SWITCH.md`）。

### 5.4 换编码器

```bash
cat infra/EMBEDDING_SWITCH.md
```

**只改 `CONTEXTA_EMBEDDING_MODEL` 一行是不够的**：九个量出来的数会一起失效，
包括「确定性」（远程 API 按 batch 最长序列 padding，同一句单独编 vs 混编可能差在第 7 位）。
清单里有十步顺序和「哪些红是预期内的」。

---

## 6. 检索与问答（API）

### 6.1 起服务

```bash
make api                  # 127.0.0.1:8000
make api PORT=9000        # 换端口
```

打开 http://127.0.0.1:8000/docs 可以直接点。下面是 curl 版。

### 6.2 接口清单

| 接口 | 方法 | 干什么 | 幂等键 |
|---|---|---|---|
| `/healthz` | GET | 我还活着、我看的是哪一批 | — |
| `/release/current` | GET | 发布指针认为在跑哪一版 | — |
| `/rag/search` | POST | 给**候选**，不校验引用 | 否 |
| `/rag/answer` | POST | 给**结论**，每条带可点开的引用 | 否 |
| `/copilot/chat` | POST | 单轮会话（answer + 会话外壳） | **必填** |
| `/tool/call` | POST | 结构化工具（如查记录） | **必填** |
| `/feedback` | POST | 对某次回答表态（只记差评） | — |
| `/replay/{trace_id}` | GET | 用 trace_id 复现当次检索 | — |
| `/ops/summary` | GET | 延迟 P95 / 覆盖率 / 单次成本 | — |

**为什么分成这么多个而不是一个 `/ask`**：它们失败的方式不一样。
search 挂了是索引问题，answer 拒答是数据问题，tool 挂了是上游系统。
合成一个接口，所有失败都长成 500。

### 6.3 健康检查

```bash
curl -s http://127.0.0.1:8000/healthz | python3 -m json.tool
```

```json
{
  "status": "ok",
  "pg": "ok",
  "release_id": "irx_e33f1cbaa061113e",
  "data_release_id": "8c70912d35114a005a623c43030d371bfeb81adc468566fa1fc51e81216d2366",
  "chunk_count": 349,
  "published_release_id": "rel_20261208_015258_rd6eb1",
  "tracing": "on:discarded"
}
```

**它永远返回 200，坏消息写在 body 里。** 一个健康检查在依赖挂掉时返 500，会让编排器
重启一个本来好好的进程 —— 而真正的问题在依赖。

`status` 三种值，处置完全不同：

| 值 | 意思 | 该做什么 |
|---|---|---|
| `ok` | 正常 | 不用管 |
| `no_index` | 还没建索引（不是坏了） | `make index` |
| `degraded` | PG 连不上 | 查 PG |

`tracing` 也有三种，别当成一个开关看：`off`（没装）/ `on:discarded`（装了但没去处，span 被丢弃）/
`on:file:/path`（真在写）。

### 6.4 问答

```bash
curl -s -X POST http://127.0.0.1:8000/rag/answer \
  -H 'Content-Type: application/json' \
  -d '{"q":"证书轮换的步骤是什么","top_k":3}' | python3 -m json.tool
```

真跑出来的结果：

```
answer: 依据 3 条材料回答「证书轮换的步骤是什么」：
        - [1] # TLS 证书轮换流程
        - [2] 平台对外域名使用 90 天有效期的证书，由 `certbot` 自动续期，…
        - [3] ## 步骤三：切换主证书
refused: False
release_id: irx_e33f1cbaa061113e
trace_id: 810a2ebf7d2f4613
query_strategy: hybrid:term
provider: mock
evidence_ids: ['anc_5ED395E86DBBA2DA', 'anc_9B68DE2EBB01C67F', 'anc_34A7BE171F8380DC']
```

响应字段：

| 字段 | 含义 |
|---|---|
| `answer` | 回答正文（mock provider 是「摆原文 + 编号」，不编结论） |
| `citations[]` | 每条含 `n` / `chunk_id` / `asset_id` / `object_uri` / `evidence_id` / `locator{start,end}` / `quote` |
| `evidence_ids` | 这次用到的锚点 id |
| `release_id` | 用的哪批索引 |
| `trace_id` | 拿它去 `/replay` 或 `/feedback` |
| `refused` / `refusal_reason` | 拒答标志与理由（`no_hits` / `no_evidence` …） |
| `degraded` / `degraded_reason` | 生成侧挂了但检索还在 → **降级不是拒答** |
| `query_strategy` | `hybrid:ident` / `hybrid:whole` / `hybrid:term` / `hybrid:none` |
| `provider` | 这次用的生成器（`mock` / `openai-compatible`） |
| `unknown_citation_numbers` | 模型编出来的、原文里不存在的引用号 |

### 6.5 拒答长什么样

```bash
curl -s -X POST http://127.0.0.1:8000/rag/answer \
  -H 'Content-Type: application/json' \
  -d '{"q":"公司年会在哪里举办","top_k":3}'
```

```
answer: 没有检索到与该问题相关的资料。
refused: True
refusal_reason: no_hits
evidence_ids: []
query_strategy: hybrid:none:gated
```

**拒答也是 HTTP 200。** 用 4xx 表达拒答的后果：客户端要么把「没找到资料」当 bug 报给用户，
要么在 catch 里把它和服务故障混在一起重试 —— 而重试对拒答毫无用处。

**`query_strategy` 末尾的 `:gated` 是「被门槛挡了」，不是「没查到」。** 两者对排查意味着完全不同的动作：

| strategy | 含义 | 该去查什么 |
|---|---|---|
| `hybrid:none` | 两路都有话说，正常作答 | —— |
| `hybrid:none:gated` | 词法没命中，向量 top1 低于门槛 **0.58** | 问题是否超出语料范围；语料是否该补 |
| `lexical` / `vector` | 单路模式（`CONTEXTA_RETRIEVAL_MODE`） | —— |

### 6.6 生成侧判定：材料够不够回答问题（默认关）

检索层能说的只有「这个词/这段意思在不在语料里」，说不了「语料回答了这个问题没有」。
实测 8 条无答案题的向量 top1（0.6063~0.7359）与有答案题（最低 0.6407）**区间重叠**，
所以再加一道：让模型读命中的材料，回答「够不够」。

```bash
# 打开（写进 infra/.env 或临时前缀）
CONTEXTA_JUDGE_PROVIDER=deepseek

# 只判灰区（默认 0.75 以下才判，省调用）
CONTEXTA_JUDGE_CEILING=0.75
# 单进程调用上限，超了停止判定并放行
CONTEXTA_JUDGE_MAX_CALLS=200
```

判掉时长这样（和 `no_hits` 的区别是**资料找到了，但没有答案**）：

```
answer: 检索到的资料没有涵盖该问题的答案，因此不作答。
refused: True
refusal_reason: judge_unanswerable
judge: deepseek
judge_answerable: False
judge_reason: 材料只涉及退款失败处置和回滚内容，未提及退款到账时间。
```

四个字段的读法：

| 字段 | 含义 |
|---|---|
| `judge` | **空 = 没判**（关着 / 灰区之外 / 服务不可用 / 预算用完）。非空 = 真判了 |
| `judge_answerable` | 判定结论；没判时为 `null`，不是 `false` |
| `judge_reason` | 一句话理由，排障时先看它 |
| `refusal_reason` | `judge_unanswerable` = 判定拒的；`no_hits` = 检索就没找到 |

**判定挂了会放行，不会拒答**（fail-open）。和引用校验的 fail-closed 是相反的，
而且必须相反：引用校验挂了说明「证据不可核实」，那确实不该答；判定挂了只说明
「多出来的那道保险今天不上班」，证据本身没变。

实测（2026-12-09，41 条金标，DeepSeek `deepseek-flash`，思考关闭）：

| | top-5（旧口径） | top-10（现口径） | 现口径 + 生成侧切真模型 + 判据放宽 |
|---|---|---|---|
| 检索命中率 | 81.8% | **100%**（救回 6 条） | 100% |
| 引用准确率 | — | 93.9% | **97.0%** |
| 拒答准确率（判定开） | 100% | 100% | 100% |
| **误拒率**（有答案且命中里被拒的） | 看不见 | 6.06%（2/33） | **3.03%**（1/33） |
| 报告口径的总体正确（hit + refused_ok） | 33/41 | 41/41 | 41/41 |
| **实际答对** | 33/41 | **39/41** | **40/41** |

最后两列的变化来自两件独立的事，别混着读：

1. **判据放宽**（`judge_name` 从 `deepseek` 变 `deepseek:combo`）：m-101 救回，
   误拒率 6.06% → 3.03%。实测 82 次调用，**8 条无答案题一条都没掉**（0/8 → 0/8）。
2. **生成侧切真模型**（`llm_name` 从 `mock` 变 `deepseek`）：指标**一个数都没动** ——
   因为 `citation_accuracy` 量的其实是「校验后的证据集合」，不是答案正文里的引用（坑 101）。
   答案确实变了（从模板拼装变成带编号的结构化回答，还会说「材料中没有」），
   但报告里没有任何一栏反映它。

所以「四个指标全绿」在切生成侧那天**什么也没证明**。这条要记牢。

**误拒率那个 6.06% 曾经是「修不了」的**：m-101 / m-102 要的是「把两块材料组合起来推」，
而判定器的判据是「材料明确包含」。当时的判断是「放宽会让 8 条无答案题掉下来」——
后来量了，没掉。剩下的 m-102 需要模型判断「回滚失败属不属于升级情形」，
它没做这一步；再放宽就得动反例条款，而那是 8 条无答案题唯一 100% 的依靠。


判据是「**向量过线 OR 词法精确档**」（`rag._hybrid_verdict`）。词法的宽档（撞上一两个词）
不算「有答案」的证据 —— 实测 33 条有答案题里，宽档有答案的那 13 条向量路全部同时过线，
所以这个取舍的误伤是 0。

**已知边界：这套机制挡不住「语义相近但没答案」的问题。** 实测 8 条无答案题里仍有 5 条作答，
例如：

```
q: 退款多久能到账        → 答了，引用「## 退款失败的处置」
```

语义上确实很近（都在讲退款），但一个问的是到账时间、一个讲的是失败后怎么办。
这 5 条的向量分是 0.6063~0.7359，而有答案题最低是 0.4994（靠词法精确档救回）/ 0.6305 ——
**两段区间重叠，不存在任何门槛能同时满足两边**。要再往下压只能靠生成侧判定（让模型对着
命中的块回答「这些内容是否回答了问题」），那是 B 组待办，不是调参数能解决的。

### 6.6 检索（只看候选）

```bash
curl -s -X POST http://127.0.0.1:8000/rag/search \
  -H 'Content-Type: application/json' -d '{"q":"证书轮换","top_k":2}'
```

```
query_strategy: hybrid:whole   items=2
 - chk_0C9BCE67516D623E  # TLS 证书轮换流程
 - chk_5E9FFE76293C818A  平台对外域名使用 90 天有效期的证书…
```

和 answer 的区别：**search 不做引用校验**（它不构成断言，只是候选）。
所以它可能返回空列表，也可能返回「不太相关」的东西 —— 那是它的职责。

`retrieval_mode` 可切 `hybrid` / `lexical` / `vector`。暴露成请求参数不是为了给终端用户用，
是为了让「融合到底有没有用」能在**同一个进程、同一份数据**上对比出来。

### 6.7 工具调用与幂等

```bash
KEY="doc-demo-$(date +%s)"
for i in 1 2; do
  curl -s -X POST http://127.0.0.1:8000/tool/call \
    -H 'Content-Type: application/json' \
    -d "{\"tool\":\"get_record\",\"params\":{\"record_id\":\"T-1001\"},\"idempotency_key\":\"$KEY\"}"
  echo
done
```

```
replayed= False | executed_at= 2026-12-08T08:17:09.622623+00:00
replayed= True  | executed_at= 2026-12-08T08:17:09.622623+00:00
```

**`executed_at` 两次逐字节相同，就是「没重跑」的证据。** 看 `replayed` 字段不够 ——
那只是个自述；时间戳不变才是事实。

同一个 key 配不同请求 → **409**，不是静默返回旧结果。那是客户端 bug，藏起来只会在别处以
「数据不对」的形式出现。

---

## 7. 反馈与坏例回捞

### 7.1 报一条差评

```bash
curl -s -X POST http://127.0.0.1:8000/feedback \
  -H 'Content-Type: application/json' \
  -d '{"trace_id":"810a2ebf7d2f4613","helpful":false,"note":"引用对不上原文"}'
```

**只处理差评。** 好评返回 `{"recorded": false}` —— 待办的语义是「有人要动手」，
一条好评要谁动手？混进去只会让人以后不看列表。

差评 severity 直接给 3（最高）：规则捞的坏例有几百条，人报的只有一条，
而人报的那一条一定最疼。

### 7.2 看与捞

```bash
make badcases                    # 未处理的坏例，按严重度倒序
make replay TID=810a2ebf7d2f4613 # 用当次快照重跑检索，四种结论
make sweep                       # 按规则扫台账，批量捞
make ledger                      # 延迟 P95 / 覆盖率 / 单次成本
make ledger ORIGIN=api WINDOW="30 days"
```

`replay` 的价值在于：它比的是**当次检索快照**和**现在重跑的结果**。
「改了之后有没有变好」只有这个能回答，否则只能靠感觉。

---

## 8. 评测与回归门

### 8.1 标注集

`data-model/evals/golden_v1.yaml`，41 条，分 dev 26 / holdout 15。

```bash
make label CASE=e-001            # 列出这条的候选锚点（不改文件）
make label-pick CASE=e-001 ANCHORS=anc_xxx,anc_yyy   # 写入
make label-check                 # 锚点还在不在当前批次、同文副本填全没
```

**dev 用来调参，holdout 不许碰。** 这不是纪律问题，是结构约束：
`run(split='holdout', fusion_kwargs=...)` 会直接拒收。

### 8.2 跑评测

```bash
make eval                        # 全量
make eval-split SPLIT=dev        # 只跑 dev
make eval-split SPLIT=holdout MODE=vector
make eval CMP=1                  # 三路对比（hybrid / lexical / vector）
```

结果落 `ops.eval_report`，可以 `SELECT` 出「验收集被看过几次」。

### 8.3 回归门

```bash
make gate                        # 新报告 vs 基线
make gate BASELINE=eval_20261207_070145_hybrid
make gate JSON=1
```

三种结论，**别混成两种**：

| 结论 | 意思 | 处置 |
|---|---|---|
| `pass` | 没退化 | 可以发 |
| `fail` | 退化超阈值 | 拦 |
| `insufficient_evidence` | **没法比**（没基线 / 分母为 0） | 先去立基线，不是「通过」 |

把「没法比」当成「通过」，是这个门最容易被绕过的方式。

### 8.4 调融合参数

```bash
make tune GRID=quick
```

只在 dev 上搜。**它报分布不报冠军** —— 26 条上 1 条 = 3.8pt，90 组里最优的那组
几乎必然是噪声。要看的是「哪些参数区间稳定偏高」，不是一个数。

---

## 9. 发布与回滚

### 9.1 发布

```bash
make release             # 生成 manifest；六组件齐 + 评测证据 + 红线，任一不过就拒绝
make release-current     # 看服务此刻认为自己在跑哪一版
make release-switch REL=rel_xxx BY=你的名字
```

被拒时会说清理由（哪个组件缺、哪条红线没过）。**它是拒绝，不是警告** ——
所以不要加 `--force` 绕过，那等于把清单撕了。

### 9.2 上线清单

```bash
make checklist
```

每项都带判据、证据、结论，三态：

```
✓ 通过    ⚠ 待定（现在判断不了，理由写在结论里）    ✗ 阻断（必须处理完才能上线）
```

**「待定」不是通过。** 至于「阻断」，有一条必须提前知道，否则会白跑一趟：

**跑完 `make verify` 之后，「回滚可用」必定显示阻断 —— 这不是回归把自己跑坏了。**

`verify-schedule`（m10）会真跑一次 `ingest_all` job：数据前进 → `build_index` 建新批次 →
`ready` 换成新的；而**发布指针只在人发版时才动** → 两边不一致（`drifted`）。

这恰恰是生产的常态：每小时 job 跑一次，索引就前进一次，指针落后是正常的。清单判 blocked
的口径是对的 —— 它的语义是「上线前得让发布版本和实际在跑的一致」，不是「你坏了」。

> **2026-12-09 傍晚更新：这一条不再成立。** m10 现在跑完会把
> **数据版本和 ready 批次一起退回跑之前**（`verify/_state.py`），
> 因为「跑一次回归就得重新发一次版」是笔不该付的账：回归要验的是调度器，
> 数据前进只是它的副作用。
>
> 于是 `make verify` 之后 `make checklist` 仍然是 **4 通过 / 1 待定 / 0 阻断**，
> 而且**上一份评测报告不会变 stale** —— 不必为了发版重跑那 1 分 45 秒。
> 机制本身由 `verify-isolation`（m33）逐段真造一次，见 README 坑 105。
>
> 什么时候仍然需要重跑评测：**数据真的前进了**（比如你手工跑了 `make ingest`，
> 或者容器里的整点 job 跑过）。

所以顺序是**先跑回归、再发版**：

```bash
make verify                  # 全绿之后才发版

# ① 评测证据必须是「真跑 + 钉在当前批次」的 —— 两条都会被发布门检查
make eval REAL=1 PUB=1       # 约 1 分 45 秒；默认的 replay 报告会被拒

# ② 用上一步打印出来的报告 id（带 @split 后缀）
make release ARGS="--eval-report eval_20261209_083243_hybrid@full \
                   --error-rate 0.02 --p95 1500 --refusal-rate 0.15"

# ③ 切指针
make release-switch REL=<新 id> BY=<你的名字>
make checklist               # 这时才是「4 通过 / 1 待定 / 0 阻断」
```

**为什么必须 `REAL=1`**（2026-12-09 加，当天下午收紧）：`make eval` 默认走回放，
一次网络调用都不发。那种报告的数值和真跑逐位相同（实测四个指标一致），
但它证明的是「夹具对应的那次运行通过了」，不是「此刻的系统通过了」。

`RECORD=1` 也不行，这一点容易想错：它**不是全真跑，是增量补缺** ——
已有的键直接读盘，只有缺的键才真调。所以第二次 `RECORD=1` 的报告，
数字是混合来源（一部分夹具、一部分真调），而名字上看不出哪条是哪种。

发布门现在只认 `live` 产出的报告，拒绝理由是 `eval_report_not_live`。

**数据前进过就必须重跑评测**。报告里记着它评的是哪个索引批次（迁移 0022），
批次对不上会拒，理由是 `eval_report_stale`；2026-12-09 之前的报告没有这一列，
一律拒，理由是 `eval_report_unversioned` —— 「不知道评的是哪批」不是「评的就是这批」。

发布门现在有五种拒绝理由，各说各的事，看到哪个就知道该做什么：

| 理由 | 意思 | 怎么办 |
|---|---|---|
| `no_eval_evidence` | 没给报告 id | 跑 `make eval REAL=1 PUB=1` |
| `eval_report_failed` | 报告 passed=false | 先修指标，别发 |
| `eval_report_empty` | 规模为 0 的空报告 | 同上 |
| `eval_report_not_live` | 回放或增量录制，不是真跑 | `make eval REAL=1 PUB=1` |
| `eval_report_unversioned` / `_stale` | 不知道评的哪批 / 评的不是这一批 | 重跑评测 |

反过来做（先解阻断、再跑回归）以前会出事：回归把 `ready` 又推一次，阻断当场回来 ——
2026-12-08 就这么白跑过一趟。**现在 m10 会自己退回，所以这个顺序不再是硬约束**；
但「先回归、再发版」仍然更省事：回归要是红了，你不想已经发出去的版本作废。

**要区分的两种红**：`dangling`（指针指的批次**不存在**，服务在骗人）是真故障；
`drifted`（索引比指针新）是活着的系统本来的样子。处置完全不同，所以它们从来不该是同一个红。

### 9.3 回滚

```bash
make svc-rollback                 # 体检：现在能不能回、回到哪
make svc-rollback ROLLBACK=list   # 有哪些版本可回
make svc-rollback ROLLBACK=history
make svc-rollback ROLLBACK="to <id>"      # 真回滚
make svc-rollback ROLLBACK=writers        # 谁可能在写（窗口体检）
```

回滚是**三件一起退**：代码（Nessie 引用）、索引（`ops.release_pointer`）、数据（Iceberg 分支）。
只退一件是「看起来回滚了」—— 指针说一套、检索用另一套，两个都不报错。

拒绝时不会留半成品：探针失败会**自动退回原位**。

### 9.4 数据文件校验

```bash
make data-files
make data-files JSON=1
```

逐个 HEAD manifest 声明的每个 parquet，校验「对象存在」且「大小与 manifest 记的一致」。
退出码三态：

| 码 | 意思 | 处置 |
|---|---|---|
| 0 | 文件都在、大小都对 | — |
| 1 | 数据坏了（missing / mismatch） | 查存储，别回滚 |
| 2 | 探针没电（endpoint / 凭据不对） | 换机器或换凭据，**别动数据** |

**只判 `exists()` 不够** —— 被截断、半写入的对象仍然存在，只在读的时候炸。

---

## 10. 数据治理

### 10.1 语料体检（先跑这个）

```bash
make corpus-check
```

```
  源                   块数      占比
  seed_s3_apac       307    88%
  seed_s3_emea        42    12%

全量语料  809 块（银层，含已退役）
差额      460 块 ＝ serving 闸挡掉 460 ＋ 退役闸挡掉 0
退役清单  0 条：有效 0 ｜ 空转 0
同文副本  最多 2 份（1 是健康值；这就是标一条要填几个锚点）
```

「差额」要拆成两个数看，因为处置相反：serving 挡得多是**健康**的（测试源不进索引），
退役挡得多是**跑偏**的（真语料被误杀）。

### 10.2 退役同文副本

```bash
make retire              # 预览
make retire APPLY=1      # 真写库（下次 make index 生效）
make retire-list         # 看清单
make retire-undo ASSET=doc_xxx
make retire-gc APPLY=1   # 清空转的记录（作用在 serving:false 源上的）
```

同文副本（内容完全相同的两份文档）会让检索把同一个答案出现两遍，也会让标注变成
「一条要填两个锚点」。退役**不是删数据**，是让索引不再收它。

### 10.3 索引批次回收

```bash
make recycle RECYCLE=plan
make recycle RECYCLE=apply KEEP=1 BEFORE=2026-12-07T07:00
```

`plan` 只读。没有可回目标时**整批不删** —— 删了就没法回滚了。

### 10.4 引用 tag 回收

```bash
make refgc REFGC=plan      # 792 个 tag 里哪些能删（实测：可删 0 / 被证据挡 790）
make refgc REFGC=apply BEFORE=2026-11-01
make refgc REFGC=audit     # 欠账：证据指着但没有引用 = 32 条
```

**删 tag 删的是「可寻址性」，不是数据。** commit 还在历史里，但 `hash` 不能当 `ref` 用 ——
「按那一批重读」只有具名引用做得到。所以被 `run_evidence` 指着的 tag 一律不删。

`apply` 必须先有范围（`--before` 或显式 `--all`）。保护集五类：main / `release_*` /
被证据指着的 / 每个源最近 20 个 / 名字不认识。

### 10.5 空壳物理表清理与模型 audits

```bash
make tablegc          # 只读：列出 0/0 空壳与当前视图保护集
make tablegc APPLY=1  # 删除未被当前视图引用的 0/0 表
make verify-shell     # DoD：视图不得指向空壳；未引用空壳数应为 0
make audit            # 关键模型 SQLMesh audits（prod）
```

`tablegc` 只删 `$snapshots=0` **且** `$files=0` 且未被任何当前视图引用的 SQLMesh 物理表；
保护集由视图定义现解析（`serve.datafiles.resolve`）。历史 `release_*` / `pre_rollback_*`
tag 的旧视图可能指向被删表，这是已知 caveat。

`make audit` 不在 GitHub CI 里跑（bot 的 PR 环境不跑 audits），在部署机执行；
`make verify` 包含 `verify-audit` 与 `verify-shell`。

---

## 11. 观测与告警

```bash
make alert-test          # 真发一条假告警
make ledger              # 三个指标
make probe               # P0 探针：CREATE SCHEMA/TABLE/VIEW 再读回
```

`alert-test` 三个退出码分开：**没配 = 2 / 发失败 = 1 / 发出去了 = 0**。
「没配」和「发失败」合成一个 1 的后果是：你会以为通道坏了去修通道，其实只是没配。

告警配置在 `.env`：

```bash
CONTEXTA_ALERT_WEBHOOK=
CONTEXTA_ALERT_FORMAT=
```

**容器里必须显式透传**（`docker-compose.yml` 的 `dagster-daemon.environment`）——
容器不读 `.env`。这是本项目反复踩的坑（坑 87 / 89 / 92）。

---

## 12. 调度

```bash
make daemon-status       # 调度活着没：查 PG 里的心跳与 tick，不看进程名
make daemon-up           # 起容器常驻服务
make daemon-down         # 停（手动停了不会被自动拉回来，这是刻意的）
make daemon-restart      # 改完 definitions / 配置后用（代码是挂载的，不用重建镜像）
make dagster             # 起 UI（http://localhost:3000）—— 与 daemon 二选一！
make orchestrate SRC=seed_verify   # 手动跑一次完整链路（宿主机，约 12 分钟）
```

`ps | grep dagster` 是骗人的：`dagster dev` 自带一个 daemon，手工起的另一个长得一模一样。
**查心跳，不查进程名。**

容器里跑 `dagster job launch` 要用 `-f`，不能用 `-m`：

```bash
docker exec -w /ctx/data-platform ctx-dagster-daemon \
  dagster job launch -f /ctx/data-platform/orchestration/definitions.py -j ingest_all
```

`workspace.yaml` 用的是 `python_file`，location 名是 `definitions`，不是模块路径。
用 `-m` 会入队成功但 daemon 报 `DagsterCodeLocationNotFoundError` —— 「入队成功」和
「跑得起来」是两件事。

---

## 13. 三个常用剧本

### 剧本 A：来了一批新文档

```bash
make seed-corpus                      # 或把文件丢进 s3://contexta-landing/<源>/ 再 make ingest
make ingest SRC=seed_s3_apac
make parse                            # 解析 + 重切
make index                            # 建索引（语料变了才会真跑）
make index-stats                      # 确认新批次 ready
make corpus-check                     # 看新文档贡献了多少块
```

### 剧本 B：想确认系统没退化

```bash
make verify          # 34 项 DoD，约 12 分钟
```

`make` 遇错即停 —— **跑到最后一项就说明前面都过**，不用翻日志找红。

单项排查用 `make verify-<名字>`，比如 `make verify-rag`。

### 剧本 D：日常改代码，不想每次都花钱

**默认就是这条路，什么都不用加。** `make eval` / `make gate` 默认走 `replay`，
所有编码和 LLM 调用都从 `fixtures/` 读，**一次网络请求都不发**：

```bash
make eval          # 3.9 秒（真跑是 1 分 40 秒）
make gate          # 2.8 秒
make verify-eval   # 13 秒（真跑是 4 分 47 秒）
```

什么时候会需要真跑，机制会告诉你 —— 回放缺夹具会直接报错，不会静默扣钱：

```
回放缺夹具：kind=judge model=deepseek:deepseek-flash key=3381ca591ba2…
  要么这是新输入（改了 prompt / 换了证据 / 换了模型），要么夹具没跟着提交。
  重新录制：make eval RECORD=1（会真调用并写盘）
```

三种模式：

| 命令 | 干什么 | 什么时候用 |
|---|---|---|
| `make eval` | 只读夹具，缺了就报错 | 日常。改了检索 / 指标 / 门禁 |
| `make eval RECORD=1` | 真调用，把**缺的**补齐（已有的复用） | 改了 prompt、换了模型、语料重建后 |
| `make eval REAL=1` | 真调用，不读不写 | 临时想看「模型今天怎么答」 |

`RECORD=1` 是增量的：键没变的夹具直接复用，所以它只会补新输入，
不会把整套重录一遍。要强制覆盖用 `CONTEXTA_FIXTURE_REFRESH=1`。

**为什么键是 prompt 全文的哈希**：所以「改了什么」决定了「要不要重录」，
不需要人记。改 prompt 模板 → 键变 → miss；语料重建导致证据变 → prompt 里含证据
→ 键变 → miss；只改指标算法 → 键不变 → 命中 → 零调用重算。

**回放的报告不会被当成真实基线**：它的三列带 `:replay` 后缀
（`bge-m3-siliconflow:replay` / `deepseek:combo:replay` / `deepseek:replay`），
`eval_gate.baseline()` 的过滤条件天然把它们分开。

**有两个脚本必须真跑**：`verify-vector` / `verify-rebuild` 测的是
「同一段文本编两次是否一致」，走夹具等于把恒真式写成绿灯。它们显式走 `live`。

### 剧本 C：线上答错了，要定位

```bash
make badcases                                  # 有没有人报
make replay TID=810a2ebf7d2f4613               # 复现当次检索
make eval CMP=1                                # 三路对比，看是检索问题还是生成问题
make gate                                      # 跟基线比，是退化还是本来就这样
```

判据：`refused=true` 是**数据问题**（没检索到），`degraded=true` 是**生成侧挂了**，
`unknown_citation_numbers` 非空是**模型编引用**。三种处置完全不同。

---

## 14. 排障对照表

| 症状 | 先看 | 常见原因 |
|---|---|---|
| `make health` 有红 | 对应那一项的输出 | 容器没起 / 端口占用 |
| 采集「落 0 行」 | `make index-stats` 无关，看 ingest 输出 | **正常**，幂等生效 |
| 检索总是空 | `make index-stats` | 没有 ready 批次 / 编码器换了 |
| 答案总是「没有相关资料」 | `make corpus-check` | 语料被 serving 闸挡光 / 索引空 |
| 改了 SQL 没生效 | `make plan` | EXTERNAL 表要显式 restate（第 4.2 节） |
| 定时任务失败但手动能跑 | `make daemon-status` + 容器 env | 配置没传进容器（坑 87/89/92） |
| `make release` 被拒 | 它自己说的理由 | 组件缺 / 评测证据不过 / 红线 |
| `make checklist` 阻断 | 那一项的「结论」行 | 指针与实跑不一致（第 16 节） |
| 容器里 Trino 连不上 | `docker exec ... env \| grep TRINO` | `TRINO_HOST` / `CONTEXTA_TRINO_HOST` 两套名字 |
| 索引重建后结果不一致 | `EMBEDDING_SWITCH.md` | 编码器不确定（batch padding） |

---

## 15. 端口与环境变量

### 端口

| 端口 | 服务 | 界面 |
|---|---|---|
| 5432 | Postgres | — |
| 9000 / 9001 | MinIO（API / Console） | http://localhost:9001 |
| 19120 | Nessie | http://localhost:19120 |
| 8080 | Trino | http://localhost:8080 |
| 8000 | Contexta API | http://127.0.0.1:8000/docs |
| 3000 | Dagster UI（`make dagster`） | http://localhost:3000 |

### 关键环境变量（`infra/.env`）

| 变量 | 默认 | 说明 |
|---|---|---|
| `PG_USER` / `PG_PASSWORD` / `PG_DATABASE` | `contexta` / `contexta_dev` / `contexta` | 主库 |
| `MODEL_DB_USER` / `_PASSWORD` | `contexta_model` / `contexta_model_dev` | 接入作业用的受限角色（无 DDL、无 idx） |
| `DAGSTER_PG_HOST` | `localhost` | 宿主机用它；**容器里必须是 `host.docker.internal`** |
| `TRINO_HOST` / `CONTEXTA_TRINO_HOST` | — | 两个名字，两个仓各读一个；容器里都要配 |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | `minioadmin` / `minioadmin` | 本地开发凭据 |
| `CONTEXTA_EMBEDDING_MODEL` | 空（= `mock-hash-v1`） | 换真模型前先读 `EMBEDDING_SWITCH.md` |
| `CONTEXTA_LLM_PROVIDER` | 空（= mock） | 换真生成模型只改这一行 |
| `CONTEXTA_ALERT_WEBHOOK` / `_FORMAT` | 空 | 告警通道；容器里要显式透传 |
| `CONTEXTA_API_HOST` / `_PORT` | `127.0.0.1` / `8000` | 对外暴露时要改 host |
| `CONTEXTA_RECORD_ORIGIN` | `api` | 台账来源；DoD 设成 `verify` 以免测试流量拉偏 P95 |

**`.env` 不进版本库。** `.env.example` 里只能写空值。

---

## 16. 当前已知缺口（2026-12-08 实测）

上线前必须知道的六件事（前两行是「已处理但要知道来龙去脉」，后四行是真缺口）：

| 项 | 现状 | 卡在什么上 |
|---|---|---|
| **回滚可用** | **会回来的，不是修一次就完**：跑完 `make verify` 后必红（原因见 9.2），上线前 `make release` 一次即回到 `consistent`。2026-12-08 实测：解完 → 跑全量 → 又红 → 再 release 才稳 | 它验的是「发布版本 == 实际在跑的」，不是「系统坏了」。别把它当成一次性修复项 |
| ~~p-101 锚点全丢~~ | **已修（2026-12-08）**：5 个锚点是 12-07 文档改版（ramp 10/50/100 → 5/25/100）前的产物，旧版本数据消失时一起没了，而 `gold_answer` 还写着旧档位。已按当前批次重锚 | 修完 `top_k_hit_rate` 0.6667 → **0.7273**。多出的 1 条不是它带来的，是「用今天的数据重量了一次」 |
| 融合增益 | dev 81.8% / holdout 83%（bge-m3，2026-12-08） | **两边方向相反**（dev vector 86% 更高，holdout hybrid 更高），增益仍不成立 |
| 拒答 gate 下限 0.80 | **已恢复（2026-12-09，判定开）**：实测 100% | 判定关着时仍是 0.375，所以 `gate.yaml` 里分了 `min_value`（0.0）和 `min_value_judged`（0.80）两个数 —— 两种配置本来就不是同一个量 |
| 多跳题被判定掉 | 3 条 → 2 条（抬窗口）→ **1 条**（判据放宽） | 只剩 m-102「因为回滚失败被叫去值班，要不要升级」：它要判断「回滚失败属不属于升级情形」，模型没做这一步。m-101 已救回（判据加了「组合可推出」） |
| ~~这两次误拒在报告里看不见~~ | **已修（2026-12-09）**：加 `false_refusal_rate`（分母 = 有答案且命中，实测 6.06%）+ `by_kind.ok` 改成「命中且没被拒」 | by_kind 的 multi_hop 从 6/6 掉到 4/6 —— 那 2 条一直是错的。**修法只有一句：报告里不存在的状态，会被就近算进好的一格里** |
| 误拒率本身会抖 | 3.03%（1 条）↔ 6.06%（2 条） | 判定器是模型，同一批题两次给不同答案。1 条 = 3.03pt，所以 `max_rise: 0.06` 的含义是「涨 1 条过、涨 2 条挂」 |
| ~~判定 prompt 放宽到「材料足以推出」~~ | **已做（2026-12-09）**：`judge_name` → `deepseek:combo`，误拒率 6.06% → **3.03%** | 当时的顾虑是「会失去 8/8 无答案题」。**实测没失去**（0/8 → 0/8）：无答案题的材料话题都不重叠，没有可组合的东西。41 条 × 2 份 prompt = 82 次调用量出来的，见坑 100 |
| **`citation_accuracy` 名不副实** | 未修（坑 101） | 它取的是 `validated.citations`（校验后的全部证据），不是答案正文里的 `[n]`。所以它量的是「证据集合覆盖」，对生成质量完全瞎 —— **切真模型那天四个指标一个数都没动**，就是因为这个。修法：拿答案正文的编号反查锚点，但那是一次换尺子，得单独一轮 |
| 生成侧没有质量指标 | 未做 | 答案对不对（金标集里有 `gold_answer`）在报告里没有位置，现在只能靠人看日志 |
| 判定的稳定性 | 跨轮次会在边界上翻转 1 条 | 已在 `max_rise` / `max_drop` 容差内，但它是**唯一一个会让门禁自己抖的指标**。要彻底稳得加判定缓存，而那会把「判定是模型给的」降级成「上次那个模型给的」 |
| B13 rerank 对比 | 未做 | 41 条样本量不够 |
| C6 CI 双流水线 | 未做 | 需要第二台机器 |

`make release` 不带参数会拒（`no_eval_evidence`）。要显式给评测报告和三条红线：

```bash
make release ARGS="--eval-report <最新的 passed 报告 id> \
  --error-rate 0.02 --p95 1500 --refusal-rate 0.15"
make release-switch REL=<新 id> BY=<你的名字>
```

报告 id 从 `ops.eval_report` 里取最新一份 `passed=true` 的，形如
`eval_20261208_082735_hybrid@full`（`@` 后面是 split，要带）。

**红线是阈值（SLO 上限），不是实测值** —— 声明的是「这一版的红线是 2% / 1500ms / 15%」。
两条命令都成功之后，`make checklist` 的「回滚可用」才会从阻断变通过。

---

## 附：这份文档没写的

- 每个坑的来龙去脉 → `README.md`
- 换编码器的完整顺序 → `EMBEDDING_SWITCH.md`
- 每个模块为什么这么设计 → 各文件头部的 docstring（`serve/*.py` 都写了）
- 全量命令 → `make help`
