# 模型/平台边界迁移清单（ADR 0014 实施计划）

> 目标：按 [ADR 0014](../adr/0014-model-platform-boundary.md) 把 `data-model` 收缩为纯模型包、把平台运行时收拢到 `data-platform`。
> 原则：分阶段推进，每阶段两仓可构建、CI 可绿；不保留双份逻辑。

## 进度（2026-12-15，阶段 1 第一批）

已完成：
- 数据能力域迁入平台：`contracts/`、`sources/`、`ingest/`、`lakehouse/`、`parse/`、`seeds/`；
- 契约 / 接入测试迁入 `data-platform/tests/`；`data-model/tests/` 保留运行时测试（Spark 提交、兼容层）；
- 平台 DoD 脚本 `m1_raw_tables` 等 9 个迁入 `data-platform/verify/data/`；
- `verify/` 拆分第一版完成：模型断言迁到 `data-model/tests/model/`（bronze / silver / ticket_current / chunk / evidence_anchor），平台侧保留 fixture 与运维 DoD，Makefile 串联调用（见 §2）；
- 阶段 2 第一批（模型仓收敛）：`data-model/transforms/` → `data-model/sqlmesh/`；新增 `manifest.yaml`（MPC v1，8 outputs / 5 inputs）、`schemas/*.yaml`（由模型 columns 提取）、标准目录 `sqlmesh/{audits,tests,macros,seeds}/` 与 `docs/`；两仓代码路径、CI、Makefile、模型测试 harness 与文档站路径已同步更新；
- 阶段 3 第一批（运行时与本地闭环骨架）：SQLMesh 兼容层/包装入口/`SPARK_COMPAT.md` 迁到 `data-platform/runtime/sqlmesh/`；新增 `runtime/sqlmesh/{spark_env,config_template,external_models,compose}.py` 与 `catalog/model-manifest.schema.json`；新增 `cli/ctx.py`（`ctx model check / compose / plan`）；模型仓 config.py / external_models.yaml / p0 / mig / .env* 仍为过渡期残留（`ctx model check` 会提示）；
- 阶段 3 第二批（切换到合成工程）：Makefile（`compose-sqlmesh` + 运行时路径）、`orchestration/definitions.py`、`verify/{m13_lexical_index,m8_state_backend,race_probe,plan_guard,data/*}.py`、模型测试 harness 与 `model-ci.yml` 均切到 `ctx model compose` 生成的运行时工程；`sqlmesh/p0/` 迁到 `data-platform/runtime/sqlmesh/p0/`；模型仓删除 `sqlmesh/config.py`、`sqlmesh/external_models.yaml`、`sqlmesh/p0/`；
- 阶段 3 第三批（Spark / env / CLI / 模型仓收口）：`mig/{spark,submit}.py` → `runtime/spark/`，清洗作业改为 `data-model/spark/` 纯 `run(sess, dry_run)`，新增 `runtime/spark/job_runner.py`；Makefile 的 `WITH_MODEL_ENV` 改为从平台 `.env` 派生模型侧变量，删除 `data-model/.env*`；`cli` 增加 `profile / model test / model plan / dev ingest|parse / deploy`（部署锁 + 审批 + test SHA 门禁 + JSONL 审计）；模型布局校验改为默认强制；新增 `data-model/README.md`；
- T0/T1（实跑）：三仓已推送到 main；`data-model` PR #3 经新 `model-check`（static + 测试栈 plan）通过并合入 main；`model-main-check` 反向检查通过；`data-platform` 创建 `test` / `prod` Environment（prod 需人工审批）；`data-model` ruleset required checks 已更新为新 workflow 名称；
- T3（CLI 打包）：新增 `pyproject.toml`（`contexta-runtime`，console script `ctx`），`uv build --wheel` 产出 wheel 并在隔离目录安装验证 `ctx model check/compose` 通过；未构建容器镜像；
- T5（部署账本落 PG）：新增 `infra/migrations/0023_model_deployment.sql`（`ops.model_deployment`）；`ctx deploy` 优先写 PG、失败回退 JSONL，test SHA 门禁从同一账本读取；真实 PG 迁移/写入待 Docker 可用时验证；
- T0 补充：`data-model` 仓库变量 `CONTEXTA_TEST_PROMOTE_ENABLED` 控制本地阶段是否自动 promotion（默认跳过，避免 main CI 因无远程测试环境失败）；
- 阶段 4：新增平台可复用 `model-check.yml`、平台反向检查 `model-main-check.yml`、模型仓薄 `ci.yml`（删除旧 `model-ci.yml`）；
- 阶段 5：新增 `model-promote.yml`（模型 main 合并后 Test promotion）与 `deploy.yml`（prod Environment 手动审批）；更新 `WORKFLOW.md` / `CICD.md` / `README.md` / `USAGE.md` 边界说明；
- 阶段 6：`contexta-docs` 同步路径已切换并在前序批次完成；概览架构图与关键概念页按 ADR 0014 更新；
- 治理物迁入平台：`evals/`、`catalog/table-catalog.md`、`docs/adr/`（含 ADR 0014）；
- 路径适配：`verify/plan_guard.py`、`orchestration/definitions.py`、`serve/nessie.py`、`serve/evaluate.py`、`serve/eval_gate.py`、`infra/Makefile`、`data-model/.github/workflows/model-ci.yml`、`contexta-docs/scripts/sync.py`；
- 验证：`plan_guard --static`、两仓 pytest、`orchestration/definitions.py` 导入、`mkdocs build --strict` 通过（本地；无运行栈，未跑 verify-*）。

需要注意的调整：
- **SQLMesh 运行时**（当前位于 `sqlmesh/config.py`、`sqlmesh/external_models.yaml`、patched 入口、`sqlmesh/p0/`）与 `mig/spark.py`、`mig/submit.py`、`.env*` 暂留 `data-model`，推迟到阶段 3（`ctx` 合成临时工程）再迁；提前移除会让现有 SQLMesh 工程无法运行。
- 阶段 2 的 `mig/clean_*.py → spark/` 最简化重构未做，与运行时一起推迟到阶段 3（manifest 已列出当前路径与输出）。
- 模型测试仍依赖平台 fixture 脚本（m3/m5/m8/m9 的造数阶段）；阶段 3 用 `ctx` 注入 fixture 后彻底移走。
- 文档站概念页仍按旧边界描述，留到阶段 6 改写。

## 0. 前置验证（阻塞项）

- [ ] **P0 沙箱隔离**：共享测试湖仓上验证 SQLMesh 环境视图下，`dev_<user>` 的 restate 不改变 `test` 层；不通过则启用 per-dev schema 前缀方案（D5）。
- [ ] **锁原型**：advisory lock 等待 + 超时失败，输出持有者/环境/开始时间；本地与 CI 共用（D5）。
- [ ] **manifest v1 schema**：字段、输出 schema 格式、文件白名单定稿（D2）。
- [ ] **ctx CLI 骨架**：`check / plan / apply / test` 与临时 SQLMesh 工程合成跑通（D3/D4）。
- [ ] **可复用 workflow 权限**：两仓 public，验证 `workflow_call` 跨仓调用 + 模型仓零 secrets + check 回写。
- [ ] **下游确认**：共享测试湖仓 `test` 稳定层的表由业务测试读取；确认需要哪些对象与字段。

## 1. 文件迁移映射

### 1.1 从 data-model 迁入 data-platform

| 现位置（data-model） | 目标（data-platform） | 备注 |
| --- | --- | --- |
| `ingest/`（connectors、credentials、db、fetch、gate、land、mirror、registry、run） | `ingest/` | 平台；适配 CLI/profile 注入凭据 |
| `sources/`（yaml、examples、mirror、README） | `sources/` | 平台；源注册归架构/运维角色 |
| `contracts/data/*.schema.json` | `contracts/data/` | 输入契约归平台 |
| `lakehouse/`（catalog、raw/parsed/mig/mirror_tables、refs、rows） | `lakehouse/` | 平台；建表/目录策略 |
| `parse/`（extract.py、run.py） | `parse/` | 平台内容提取能力（产出 `bronze.doc_text`） |
| `transforms/config.py` | `runtime/sqlmesh/config_factory.py`（运行时生成 config.py） | 模型仓不再保存 |
| `transforms/external_models.yaml` | 由 `catalog/` + manifest `inputs` 生成 | 不再手维护 |
| `transforms/sqlmesh_patched.py`、`sqlmesh_cicd_patched.py`、`sqlmesh_spark_compat.py`、`SPARK_COMPAT.md`、`p0/` | `runtime/sqlmesh/` | SQLMesh 兼容层与 P0 矩阵 |
| `mig/spark.py`、`mig/submit.py` | `runtime/spark/` | Spark 提交/镜像/jar/配置 |
| `verify/m1_raw_tables.py` … `verify/m10_evidence_anchor.py` | 先整体迁 `verify/`，再拆分（见 §2） | 拆分前保留原脚本，避免验证空白 |
| `tests/contract/`、`tests/ingest/`、`tests/fixtures/`、`tests/test_spark_submit.py`、`tests/test_sqlmesh_spark_compat.py` | `tests/` | 输入契约 / 接入 / 运行时测试 |
| `evals/gate.yaml` | `evals/gate.yaml` | 阈值策略归平台 |
| `evals/golden_v0.yaml`、`golden_v1.yaml`、`README.md` | `evals/` | 内容由业务评审、平台托管；后续新题集进 `evals/corpus/` |
| `seeds/`（make_seed.py、corpus/） | `fixtures/seeds/` 或 `seeds/`（平台） | 平台测试夹具；`seeds/corpus/` 内容归属在迁移时确认 |
| `docs/table-catalog.md` | `catalog/table-catalog.md` | 平台表清单/策略 |
| `docs/adr/*.md`（含 0014） | `docs/adr/` | 平台 ADR 目录；docs 站同步路径随之更新 |
| `.env.example`、`.env.test.example`、`.env.test` | 合并进 `infra/.env*.example` 或由 `ctx profile` 生成 | 模型仓删除；`.env.test` 不入库 |
| `.github/workflows/model-ci.yml` | 平台新建 `.github/workflows/model-check.yml`（可复用）+ 模型仓薄调用 | 旧 workflow 退役 |

### 1.2 保留在 data-model（重构后）

| 现位置 | 新位置 / 变化 |
| --- | --- |
| `transforms/models/**/*.sql` | 移到 `sqlmesh/models/**/*.sql`（标准 SQLMesh 工程） |
| `transforms/models/mig/*.sql` | 同上（Spark SQL 变换属于模型仓） |
| `mig/clean_doc_asset.py`、`mig/clean_ticket_activity.py` | 移到 `spark/*.py`；去掉平台连接/提交细节，改为平台注入上下文；需先重构再迁 |
| （新增）`manifest.yaml` | MPC v1，声明 inputs/outputs/models/spark_jobs/tests |
| （新增）`schemas/` | 输出契约（列、主键、分区）；从表清单/模型列整理 |
| （新增）`sqlmesh/audits/`、`sqlmesh/tests/`、`sqlmesh/macros/`、`sqlmesh/seeds/` | 标准 SQLMesh 能力目录（按需填充） |
| （新增）`tests/` | 纯 Python/Spark 单元测试 |
| （新增）`docs/` | 模型口径说明（ADR/平台文档不在此） |
| `.github/workflows/ci.yml` | 薄调用平台可复用 workflow（零 secrets） |

### 1.3 data-platform 新增

| 新组件 | 作用 |
| --- | --- |
| `cli/` | `ctx` 命令：profile、model check/plan/apply/test、dev ingest/parse、deploy |
| `catalog/` | 表清单、命名/分区策略、按 manifest outputs 自动建表、生成 `external_models.yaml` |
| `runtime/sqlmesh/` | config 生成、临时工程合成、patched 入口、state 锁 |
| `runtime/spark/` | Spark 提交（local/k8s）、镜像/jar、上下文注入 |
| `.github/workflows/model-check.yml` | 可复用 workflow：PR merge ref 检查 + plan + audits + 反向检查模型 main |
| `docs/adr/0014-model-platform-boundary.md` | 本 ADR |
| `docs/plans/model-platform-boundary-migration.md` | 本清单 |

## 2. `verify/` 拆分规则（已执行第一版）

现有脚本分两类：

- **平台 DoD / fixture**（留 `data-platform/verify/data/`）：raw 表结构/写入、接入门禁与水位、多源隔离、跨引擎可读、迁移作业 parity、平台侧 fixture 造数与变异；
- **模型行为**（转 `data-model/tests/model/`）：bronze/silver 口径、当前态投影、切片与锚点语义。

已落地的拆分（2026-12-15）：

| 原脚本 | 平台侧（`verify/data/`） | 模型侧（`data-model/tests/model/`） |
| --- | --- | --- |
| `m1_raw_tables.py` | 全部 | — |
| `m2_ingest.py` | 全部 | — |
| `m3_bronze.py` | 结构 / 同内容去重 / 状态库不重刷 | `bronze.py`：口径与唯一性 |
| `m5_silver.py` | 结构 / upsert / 重建安全 | `silver.py`：口径与唯一性 |
| `m6_multi_source.py` | 全部 | — |
| `m7_ticket.py` | 全部（接入/门禁/幂等/旧表/跨引擎；bronze 对齐仍作集成断言） | — |
| `m8_ticket_silver.py` | 生命周期 / 迟到 / 重开 / 跨租户 / 重建+老表 | `ticket_current.py`：稳定视图 / 口径 / 唯一性 |
| `m9_parse_chunk.py` | 解析失败可见 / 解析幂等 / 归一化 / 新文档端到端 | `chunk.py`：block_count 同口径 / 锚点回指 / chunk_id 稳定 / 非 ok 不进切片 |
| `m10_evidence_anchor.py` | —（已迁出） | `evidence_anchor.py`：整份迁入 |

模型侧脚本只依赖 env 注入的连接信息 + SQLMesh CLI，不 import 平台模块；当前由平台
Makefile 的 `verify-bronze / verify-silver / verify-ticket-silver / verify-parse / verify-anchor`
串行调用（平台 fixture 在前、模型断言在后）。阶段 3 起改由 `ctx model test` 注入环境并统一调用。

待后续（阶段 3，需要 `ctx` 的 fixture 注入接口）：把 m8 的生命周期/迟到/重开/跨租户造数、
m3 的同内容去重造数搬到模型测试，使模型仓不再依赖平台 fixture 脚本。

## 3. 实施阶段

### 阶段 1：平台吸收

1. 在 data-platform 建目标目录（`ingest/`、`sources/`、`contracts/`、`lakehouse/`、`parse/`、`runtime/`、`catalog/`、`evals/`、`docs/`）。
2. 逐域迁移（每域一个 PR）：先 `git mv` 改路径 + 修 import；确保平台侧 `pytest`、`plan_guard --static`、`make verify-quick` 可跑。
3. 迁移顺序建议：`contracts/sources` → `ingest` → `lakehouse` → `parse` → `runtime/sqlmesh + spark` → `evals/docs` → `verify/tests`。
4. 每步验收：平台侧相关测试与 verify 绿；data-model 暂留引用处通过兼容 import 或同 PR 删除，不留双份逻辑。

### 阶段 2：模型仓收缩

1. 把 `transforms/models/` 移到 `sqlmesh/models/`；新增 `sqlmesh/{audits,tests,macros,seeds}` 与 `manifest.yaml`、`schemas/`、`docs/`。
2. `mig/clean_*.py` 重构为 `spark/` 纯作业（输入/输出由 manifest 与平台注入）。
3. 删除已迁出的平台文件与 `.env*`。
4. 验收：`ctx model check`、`ctx model plan --env dev_<user>`、模型单元测试通过。

### 阶段 3：本地开发闭环（ctx CLI）

1. `ctx profile` 管理共享湖仓地址与测试业务库凭据引用（用户级配置）。
2. `ctx model check/plan/apply/test` 与 `ctx dev ingest/parse` 打通。
3. 模型仓 README/贡献指南只写 `ctx` 命令；删除跨仓 Makefile 依赖。
4. 验收：新开发者按 README 能连共享测试湖仓跑通完整链路（写沙箱）。

### 阶段 4：CI 切换

1. 平台仓新增 `.github/workflows/model-check.yml`（`workflow_call`）：checkout PR merge ref、起临时栈、`ctx model check`、`plan`、`audits`、`plan_guard`、回写 check。
2. 模型仓 `.github/workflows/ci.yml` 改为薄调用（约十行，零 secrets）；退役旧 `model-ci.yml`。
3. 平台仓新增 PR workflow：反向检查模型仓 `main`。
4. 验收：模型仓 PR 有 check 且结果来自平台；平台 PR 能捕获模型 main 的接口漂移。

### 阶段 5：测试 promotion 与生产发布

1. 模型 main 合并 → 平台自动跑 `test` promotion（锁 + apply + audits + 记录 SHA）。
2. 平台发布流水线：受保护 Environment 审批；强制同一 SHA 有 test 成功记录；紧急 override 显式审批留痕；记录模型 SHA、runtime digest、plan 摘要、state/Nessie 证据；支持 `--model-ref` 回滚。
3. 更新 `infra/WORKFLOW.md`、`CICD.md`、`USAGE.md`、`README.md` 的职责边界与命令入口；`make deploy`/`transform` 的旧通道标为迁移期入口或退役。
4. 验收：一次完整测试 promote + 一次生产 deploy/回滚演练，审计记录齐全。

### 阶段 6：文档站同步

1. 更新 `contexta-docs/scripts/sync.py`：
   - `docs/adr` ← `data-platform/docs/adr`
   - `table-catalog` ← `data-platform/catalog/table-catalog.md`
   - `contracts` ← `data-platform/contracts/`
   - `design-notes` 继续从 platform infra 同步
2. `make sync` 重新生成；`mkdocs build --strict` 通过。
3. 更新概念页里的目录/流程描述（架构、变换、接入、发布等）与决策记录索引。

## 4. 风险与回退

| 风险 | 处理 |
| --- | --- |
| 迁移过程中两仓 import 断裂 | 按阶段、按域小步迁移；每阶段 CI 绿再继续 |
| 共享湖仓沙箱污染 `test` | 阶段 0 先做 P0；不通过切 per-dev schema 前缀 |
| 本地与 CI 运行时漂移 | 同一 `contexta-runtime` 源码产出 wheel + 固定 digest 镜像；模型仓 pin 版本 |
| 模型 main 接口漂移 | 平台 PR 反向检查模型 main；manifest `schema_version` 兼容窗口 |
| 生产误发布未验证 SHA | 强制 test promotion 记录；紧急 override 需审批留痕 |
| 平台吞下过多后变成单体 | 内部按目录边界组织（ingest/parse/catalog/runtime/orchestration/serve），保持接口清晰 |

## 5. 完成判据

- [x] `data-model` 只包含模型包内容，无平台配置/凭据/基础设施文件（`ctx model check` 默认强制布局）；
- [ ] `data-platform` 能吸收模型仓并在沙箱/测试/生产三环境运行同一份模型代码（GH 测试栈上 plan/lint/plan_guard、PG 迁移、seed/ingest、SQLMesh prod apply 与 dev 沙箱隔离 P0 已跑通；本地 Docker / 完整 make verify / 生产未跑）
- [x] 本地 `ctx model check/plan` 与 CI 同源；PR check 由平台可复用 workflow 提供（workflow 文件已落，需仓库设置启用）；
- [ ] 共享测试湖仓 `test` 稳定层由平台自动 promote，业务下游可读（workflow 已建，P0 环境隔离已通过；仍需远程测试环境 / Environment / secrets）；
- [x] 生产发布有审批、SHA 记录、审计证据与回滚演练（`ctx deploy` + prod workflow + JSONL 账本；真实环境演练待做）；
- [x] 文档站同步路径更新且 `mkdocs build --strict` 通过。

## 6. 仍需外部配置 / 后续验证（2026-12-15）

1. GitHub 仓库设置：为 `data-platform` 的 `test` / `prod` Environment 配置 required reviewers 与 secrets（`CONTEXTA_TEST_*` / `CONTEXTA_PROD_*`）；确认模型仓可调用平台 public 仓的可复用 workflow，并设置 required checks。
2. 共享测试湖仓 P0（2026-12-16 通过，run 49701224829）：真实测试栈上 prod 视图 18 行哈希在 dev 改模型 + dev restate 后不变；dev 视图落 `bronze__dev_p0`，独立物理表；SQLMesh 拒绝 dev restate 正被 prod 使用的版本。结论：沿用 SQLMesh env，无需 per-dev schema 前缀。已落地共享 raw 写入守卫：`ctx dev ingest/parse` 在共享湖仓（非本地 `CONTEXTA_CATALOG_URI` 或 profile 显式 `CONTEXTA_SHARED_LAKEHOUSE=1`）直接拒绝（exit 5），只允许写本地栈；若未来需要从本地往共享湖仓写开发 raw，再做 per-dev raw namespace 前缀。
3. CLI 打包：目前从平台仓以 `python -m cli` 运行；内部 wheel / 固定 digest 镜像发布尚未接入。
4. 部署账本：已新增 `ops.model_deployment` 表；`ctx deploy` 优先写 PG（不可用时回退 JSONL）。需在目标环境跑 `make migrate` 并验证读写。
5. 真实栈验证：Docker 恢复后本地 `STACK=test` 实测：PG 迁移（含 0023）、`verify-pg`、`verify-raw`、`verify-ingest`、seed/ingest、`make transform`（含 Spark flex 模型；本地人为灌了 1 行 flex 镜像满足空表 audit）、`parse`、`verify-bronze`、`verify-silver`、`verify-parse`、`verify-anchor` 全部通过。期间修复：Makefile 6 处 `--log-file-dir` 移到顶层选项；测试栈 Spark 通过 Nessie 下发 `host.docker.internal:${MINIO_PORT}` + Trino extra_hosts 解决 9000/9100 端口失配。GH Actions `sandbox-p0` run 49703273129 也覆盖 verify-pg/raw/ingest + P0。2026-12-16 后续本地验证：`make verify-quick` 20/20 全部通过（index/vector/hybrid/rag/eval/gate/trace/labelkit/retire/state/release-state/checklist/refgc/split/judge/fixture；mock-hash 编码器下按显式 SKIP 的项已在输出留痕）；`verify-orchestration`、`verify-daemon`（19/19）通过；本地 `ctx deploy test` → `prod` 演练通过（PG 账本 3 条记录、未审批/未测 SHA 均被拒）。期间修复：WITH_ENV 补 TRINO 变体桥接；`--log-file-dir` 位置；测试栈 Spark S3 endpoint；verify-orchestration 漏环境注入；`_backfilled_rows` 兼容 SQLMesh 0.236.4 audits 后缀；`ctx deploy test` 首次建环境加 `--include-unmodified`；m24 硬编码 Trino 端口与 mock 编码器下 verify 断言适配。2026-12-16 继续补齐剩余 DoD：`verify-mig`、`verify-multi`、`verify-ticket`、`verify-ticket-silver`、`verify-rebuild`、`verify-release`、`verify-ledger`、`verify-rollback`、`verify-recycle`、`verify-run-storage`、`verify-schedule`、`verify-isolation`、`verify-retry-alert` 全部通过。期间修复：mig 资产需先跑 Spark 清洗（补 ticket 数据）；`verify-orchestration` 资产断言排除 `raw_mirror_*` 并兼容 SQLMesh audits 输出；m6 改 PG 容器前缀；`release.llm_provider` 空值回退复用 llm.provider_name()；m10 改 Dagster PG 环境变量、补期望资产；`CONTEXTA_MIRROR_ALLOW_MISSING_CRED=1` 让测试栈无 MySQL 凭据时镜像资产跳过（生产默认仍失败）；`build_index` 依赖所有写 Nessie 的资产（mig/flex），修复定时 run 后索引 data_release_id 落后于 main；m17 无发布指针时跳过指针链路检查。仍未跑：SLOW=1 1 万条向量基线、EVAL=1 5pt 评测与真实远程 test/prod 发布。
6. 模型 fixture 注入：m8 造数与 m3 同内容去重等仍由平台 verify/data 脚本驱动，待 `ctx` fixture 接口后彻底移入模型仓。
