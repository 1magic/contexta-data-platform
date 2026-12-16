# ADR 0014：按角色重构双仓边界 —— 模型包与平台运行时

- 状态：已采纳（2026-12-15）
- 影响范围：`data-model` / `data-platform` 两个仓的目录、CI、环境与发布流程；`infra/WORKFLOW.md`、`infra/CICD.md`、`infra/README.md`、`infra/USAGE.md`、`infra/Makefile`；`data-model/.github/workflows/model-ci.yml`；`contexta-docs/scripts/sync.py`
- 相关：ADR 0001（表清单与命名）、0002（证据锚点）、0003（词法索引）、0005（混合检索）、0006（发布控制面）、0007（请求台账）、0008（回归门）、0010（回滚两道门）、0013（数据开发流程）
- 修订：本 ADR 修订 ADR 0013 / `WORKFLOW.md` §1 / `CICD.md` §1 中的职责边界；环境不变量、并发写、三层回滚等契约继续有效，并在 D5/D7 中扩展。

## 背景

当前两个仓按「谁写哪种存储」切分：

- `data-model` 独占写 Iceberg，于是它同时拥有模型 SQL、源注册、契约、接入作业、Iceberg 表定义、解析作业、SQLMesh 运行时配置、评测集、DoD 验证脚本；
- `data-platform` 独占写 PG，拥有基础设施、Dagster 编排、服务层、守卫脚本和 CI 测试栈。

这导致数据开发为了改一个转换模型，必须接触连接串、接入、表结构、网关、parse、verify 和跨仓 Makefile；而平台运行时的策略（`config.py`、`external_models.yaml`）散落在模型仓，两边互相耦合。

目标：

1. 数据开发只关注**数据转换模型与模型测试**；
2. 数据平台（架构/运维角色）负责**接入、解析提取、目录建表、运行时、编排、环境、发布、观测**；
3. 两个角色需要**硬隔离**：两仓独立权限，模型仓零凭据、零生产写权限；
4. 测试环境可本地连接共享测试湖仓跑完整流程，业务测试下游读取稳定测试层；
5. 生产环境保持严格发布与审计。

## 决策

### D1：按角色双仓硬隔离（保留现有仓名）

- `contexta-data-model` 收缩为**模型包**：manifest、SQLMesh 工程、Spark 转换代码、输出 schema、模型测试、模型文档。
- `contexta-data-platform` 吸收**平台运行时**：接入、解析提取、目录与建表、SQLMesh/Spark 运行时、编排、服务层、基础设施、发布/回滚、观测、平台 DoD。
- 依赖方向：平台读取并编排模型包；模型包不 import 平台内部代码。
- 不新建第三/第四个仓；保留 `data-model` / `data-platform` 名称与 remote，减少历史断裂。

### D2：模型包契约（MPC v1）

模型仓以 `manifest.yaml` 为唯一接口：

- 声明 `schema_version`、`project`、`owner`；
- `inputs`：逻辑表名（由平台解析到实际 catalog 表并校验存在）；
- `outputs`：输出表名、层（layer）、schema 引用、材料化方式、主键、分区；
- `models` / `spark_jobs`：代码路径与 `engine` 提示（只是提示，平台可按环境覆盖）；
- `tests`：模型测试入口。

规则：

- 输入只写逻辑名；连接、凭据、水位全部由平台解决；
- 输出必须声明；模型写出未声明的表在 plan 阶段直接失败；
- 输出表由平台校验命名（命名空间已表达层，不重复前缀）/分区策略后**自动建表**；
- 涉及输出 schema 或命名策略的改动走平台 CODEOWNERS 审核；
- 模型仓禁止出现 `.env`、`config.py`、`external_models.yaml`、`lakehouse/`、`ingest/`、`parse/`、平台 DoD、Dagster 定义、compose 与平台 Makefile；
- manifest JSON Schema 由平台维护并随 `ctx` 发布，模型仓 CI 用 `ctx` 校验；接口破坏性变更按 `schema_version` 提供兼容窗口。

### D3：标准 SQLMesh 工程 + 平台注入运行时

模型仓保留标准 SQLMesh 目录：

```text
data-model/
├─ manifest.yaml
├─ sqlmesh/            # 标准 SQLMesh 工程（不含 config.py / external_models.yaml）
│  ├─ models/
│  ├─ audits/
│  ├─ macros/
│  ├─ seeds/
│  └─ tests/
├─ schemas/            # 输出契约
├─ spark/              # 独立 Spark 作业的纯转换代码
├─ tests/              # 纯 Python 单元测试
└─ docs/               # 模型口径说明
```

- `sqlmesh/config.py`（或 `config.yaml`）与 `external_models.yaml` 不提交在模型仓：平台在运行时把模型仓 `sqlmesh/` 复制/挂载到临时工程，注入平台生成的配置、网关、state 与外部表声明（由 catalog + manifest 的 inputs 生成）。
- 模型仓保留 `audits/`（模型质量断言）、`tests/`（SQLMesh 单元测试）、`macros/`、`seeds/` 的标准能力；审计失败时的**阻断/告警策略**由平台配置，不在模型仓写死。
- 解析提取（字节→文本，产出 `bronze.doc_text`）是平台能力；切块/锚点模型（`silver.doc_chunk`、`silver.evidence_anchor` 等）归数据开发。

### D4：本地开发能力与工具分发

- 先采用 **CLI-only**：平台发布 `contexta-runtime`，提供 `ctx` 命令；模型仓不依赖平台 Python 包。薄的 `contexta-model-sdk`（仅 manifest 校验 + `build_config()`）作为后置选项，只有当需要裸 `sqlmesh` 本地体验时再引入。
- 分发：内部 **wheel**（本地 `ctx model check` 等秒级检查）+ **同源固定 digest 镜像**（CI/生产执行）；模型仓在 dev 依赖中 pin CLI 版本；生产审计记录镜像 digest。
- 本地能力分层：
  - `ctx model check`：不连栈，校验 manifest / 文件白名单 / 输出 schema / SQL 静态检查 / `sqlmesh test` 单元测试；
  - `ctx model plan`：合成临时 SQLMesh 工程，对共享测试湖仓的沙箱环境出计划（不落库）；
  - `ctx model apply --env dev_<user>`：仅允许写沙箱；
  - `ctx dev ingest/parse --env dev_<user>`：本地跑完整链路时写沙箱前缀。
- pre-commit 可调用 `ctx model check`；完整 `plan` 需要共享测试湖仓与 state，不默认塞进 pre-commit。
- 模型仓不保存连接配置；本地 profile 放用户级目录（如 `~/.config/contexta/`）或环境变量，由 `ctx` 读取并注入。

### D5：共享测试湖仓的环境模型与隔离

共享测试湖仓划分逻辑层：

| 环境 | 用途 | 写入方 | 读取方 |
| --- | --- | --- | --- |
| `test` | 稳定测试层，供业务下游验证 | 平台 CI（合并后自动 promote） | 业务测试、模型开发（只读） |
| `dev_<user>` / `pr_<n>` | 模型开发沙箱 / PR 环境 | 开发者本地 `ctx` 或平台 CI | 仅本人 / PR |
| `prod` | 生产湖仓 | 平台部署流水线 | 生产服务 |

确定规则：

1. **写入范围**：共享 raw/bronze 对开发者只读；本地 `ingest/parse` 与模型输出都写沙箱前缀；共享 raw 的测试数据由平台 CI 统一灌入。
2. **沙箱隔离**：先用 SQLMesh 环境视图 + 单写者锁实现；合并前必须完成 P0 验证（沙箱 restate 不污染 `test` 稳定层）。不达标则启用平台管理的 per-dev schema 前缀兜底。
3. **命名**：SQLMesh 环境名 `dev_<user>` / `pr_<n>` / `test` / `prod`；兜底 schema 前缀 `dev_<user>_raw` / `dev_<user>_bronze` / `dev_<user>_silver`（PR 用 `pr_<n>_*`）；用户名小写并替换非法字符。
4. **单写者锁**：同一 state 的 `plan/apply` 串行；拿不到锁就等待，超时失败并打印持有者/环境/开始时间；本地与 CI 共用。
5. **promotion**：模型仓 `main` 合并且 required checks 通过后，平台自动将同一 commit SHA 应用到 `test`；下游只读 `test`，看不到沙箱。
6. **凭据分权**：开发凭据只读共享 raw/bronze、只写自己的沙箱；`test` 写权限与 `prod` 写权限只存在于平台流水线。

### D6：治理物与评测资产归属

- ADR、表清单、输入契约迁入 `data-platform`：`docs/adr/`、`catalog/table-catalog.md`、`contracts/`；`contexta-docs` 改为从平台仓同步。
- 金标语料（题集、参考答案、人工锚点、无答案题、dev/holdout 切分）放平台仓 `evals/corpus/`；**业务参与评审、维护内容**。
- 评测 runner、指标口径、`evals/gate.yaml` 阈值归平台；模型仓只留模型口径文档。
- 解析提取归平台（产出 `bronze.doc_text`）；切块/锚点属于模型。

### D7：生产发布与审计

- **审批**：平台 CI 使用 GitHub 受保护 Environment（required reviewers）；模型仓零生产凭据、零生产写权限。
- **SHA 门禁**：平台默认吃模型仓 `main`，但部署时解析为**精确 commit SHA** 并固定；应用要求同一 SHA 在 `test` 有成功 promote 记录；紧急 override 需显式审批并留痕。
- **发布记录/审计**至少包含：模型仓与 commit SHA、manifest/schema 摘要、runtime 镜像 digest、plan 摘要、审批人/时间、SQLMesh state / Nessie commit 或 `prod-<ts>` tag、测试与审计结果。
- **restate / backfill**：manifest 可声明默认策略，平台可覆盖；生产 restate 需显式审批。
- **与评测解耦**：模型 deploy 只负责数据层；评测、索引重建、服务发布沿用既有独立流程，不强制在模型 deploy 中联动 eval。
- **回滚**：模型代码回滚 = `ctx deploy prod --model-ref <旧SHA>`（默认 main，但允许指定历史 SHA）；数据/索引/指针回滚沿用既有三件套（ADR 0010 / `WORKFLOW.md` §5）。
- 既有 `WORKFLOW.md` 的 prod state 单写者、dev 禁止 restate、三层回滚契约继续有效；`deploy` 的人工门语义保留，入口迁到平台 CLI/流水线。

### D8：模型仓 CI 接入

- 模型仓 workflow 只保留约十行触发壳，调用平台仓可复用 workflow（`workflow_call`）；模型仓零 secrets。
- 平台 workflow 负责 checkout PR merge ref、运行 `ctx model check` / 测试 / `plan` / `audits`、回写 PR check；Breaking 仍由 `plan_guard` 阻断，`allow-breaking` 放行规则沿用。
- 平台仓 PR 反向检查模型仓 `main`，尽早发现接口漂移。
- 生产部署是独立的受保护流水线，不受模型仓 CI 控制。

## 后果

- `data-model` 大幅收缩；`ingest`、`sources`、`contracts`、`lakehouse`、`parse`、SQLMesh 运行时配置、`evals`、平台 DoD、`table-catalog`、ADR 等迁入 `data-platform`。
- 平台新增：`ctx` CLI、`catalog/` 建表与策略、`runtime/sqlmesh` 配置生成与 runner、`runtime/spark` 提交层、可复用 CI workflow。
- `contexta-docs` 的 `scripts/sync.py` 需改从 `data-platform` 同步表清单/契约/ADR。
- 迁移采用分阶段推进（见 `docs/plans/model-platform-boundary-migration.md`），每阶段保持两仓可构建、CI 可绿。

## 未做 / 明确待验证

1. **共享测试湖仓的 P0 隔离验证（2026-12-16 已通过）**：`verify/p0_sandbox_isolation.py` + `.github/workflows/sandbox-p0.yml` 在真实测试栈验证：prod 视图 18 行哈希在 dev 改模型与 dev restate 后不变，dev 视图落 `bronze__dev_p0`、独立物理表；SQLMesh 还拒绝 dev 对正被 prod 使用的版本做 restate。结论：模型变换沿用 SQLMesh 环境隔离，无需 per-dev schema 前缀。共享 raw 写入守卫已落地：`ctx dev ingest/parse` 检测到共享湖仓（`CONTEXTA_SHARED_LAKEHOUSE=1` 或非本地 `CONTEXTA_CATALOG_URI`）时直接拒绝（exit 5），本地栈允许写入；若未来需要本地对共享湖仓写开发 raw，再实现 per-dev raw namespace 前缀。
2. `manifest.yaml` 的 v1 字段与输出 schema 文件格式定稿。
3. `ctx` CLI 命令集与临时工程合成实现；内部 wheel 与镜像发布流程。
4. `verify/` 脚本拆分：哪些是模型行为测试（迁模型仓）、哪些是平台 DoD（留平台）。
5. Spark 作业本地测试边界（纯 pytest + 共享湖仓真实 Spark 运行）。
6. 金标语料在平台仓 `evals/corpus` 的业务评审/提交流程。
7. 既有 `WORKFLOW.md` / `CICD.md` / `USAGE.md` / `README.md` 按本 ADR 更新，避免与迁移后的边界冲突。
8. staging 环境、P2/P3/P4 不在本 ADR 范围内（继续按 ADR 0013 / `WORKFLOW.md` 演进）。
