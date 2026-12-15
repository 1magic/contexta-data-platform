# CI/CD 开发与发布流程

> 一句话：**CI 只回答「这次变更的 plan 长什么样」，上线由部署机上的发布动作决定。**
> 当前刻意不做自动部署、不自动合并。

本文讲的是「引入 SQLMesh 官方 CI/CD Bot 之后」的完整流程：
改了模型怎么自检、PR 上 CI 跑什么、合并后怎么上线、出问题怎么回滚。
基础设施本身的启动方式见 [`USAGE.md`](USAGE.md)，设计取舍见 [`README.md`](README.md)。

> **流程契约以 [`WORKFLOW.md`](WORKFLOW.md) 为准**：环境不变量、并发写锁、三层回滚、
> 与 P2/P3/P4 的接口都在那里；本文只保留 CI 与发布的具体操作。

---

## 0. 适用范围

| 项 | 现状 |
|---|---|
| CI 平台 | **GitHub Actions**。官方 bot 只支持 GitHub（`cicd_bot.type` 只有 `github`） |
| SQLMesh 项目 | 模型仓 `sqlmesh/`（由平台 `ctx model compose` 合成运行时工程） |
| 项目配置 | 平台生成 `runtime/sqlmesh/config_template.py` → 合成工程的 `config.py`（模型仓不保存） |
| 工作流 | 模型仓 `.github/workflows/ci.yml` 薄调用平台可复用 `model-check.yml`；平台 PR 由 `model-main-check.yml` 反向检查模型 main |
| 守卫脚本 | `data-platform/verify/plan_guard.py` |

> **GitLab 不支持这个 bot。** 迁到 GitLab 只能跑普通 `sqlmesh` 命令 + `plan_guard.py`，
> MR 注释、PR 环境摘要、自动部署这些都得自己实现。见文末附录。

---

## 1. 两个仓各自负责什么

| 仓 | 负责 | 在这次 CI/CD 里的角色 |
|---|---|---|
| `data-model` | 模型包（manifest / `sqlmesh` 模型 / schemas / spark 作业 / 模型测试） | **触发 CI**（薄调用平台可复用 workflow）；零 secrets、无生产凭据 |
| `data-platform` | 接入、解析、目录、运行时、编排、服务层、守卫与发布流水线 | 提供可复用 workflow、测试栈、`plan_guard`、`ctx` CLI；**唯一持密方** |

关键约定（ADR 0014）：

- 模型包改动只发生在 data-model；PR 上的检查由平台可复用 workflow 执行，平台 PR 反向检查模型 main。
- 连接地址、账号密码只出现在 data-platform 的 `.env` / GitHub Secrets / Environment。
- 测试合并后自动 promote 到共享 `test`；生产只能由平台部署流水线（受保护 Environment + 审批 + SHA 门禁）执行。

---

## 2. 三个环境

| 环境 | 用在哪 | 宿主端口 | state / warehouse |
|---|---|---|---|
| 本地 prod 栈 | 开发机查数、手工验证 | 8080 / 5432 / 9000 / 19120 | 各自的 PG / Nessie |
| 本地 test 栈 | 开发机跑 `STACK=test` | 8081 / 5433 / 9100 / 19121 | 与 prod 完全隔离 |
| **CI 临时栈** | GitHub Runner 上，PR 的 bot job | 同 test 栈 | **用完即弃**，不碰生产 |

隔离靠三样：端口错开、compose 项目名/命名卷不同、桶不同。少一样就会串台，而且不报错。

> 环境契约（每套环境的用途、写隔离、生命周期、可演进到 staging 的接口）见
> [`WORKFLOW.md`](WORKFLOW.md) 第 2 节。本文只讲这三套栈怎么跑。

---

## 3. 日常开发流程（PR）

```
改模型 / 契约 / 表结构
        │
        ├─ 本地自检（可选但强烈建议）
        │    make plan-dev / make plan / verify-quick
        │
        └─ git push → 在 data-model 开 PR
                 │
                 ├─ job: static（快，不连服务）
                 │    plan_guard --static → pytest → sqlmesh lint
                 │
                 └─ job: sqlmesh-bot（仅 PR）
                      起测试栈 → 建 Iceberg 表
                      → sqlmesh_cicd ... run-all
                        → PR 环境 plan + PR 注释 + prod plan 预览
                 │
              看结果 / 按需改 → merge
```

### 3.1 本地先自检

在 `data-platform/infra` 下执行（或 `make -C data-platform/infra <目标>`）：

| 命令 | 用途 |
|---|---|
| `make env-check` | 校验 `STACK`/`SQLMESH_ENV` 组合、地址与栈匹配、k8s 模式禁止 localhost |
| `make plan-dev` | 在 dev 环境试跑，视图落 `<schema>__dev`，不影响 prod |
| `make plan` | 出 prod 计划，不落库 |
| `make deploy DRY=1` | 只打印发布序列，不执行 |
| `make deploy` | 人工确认后执行 plan → schedule-off → transform → schedule-on → verify |
| `make verify-quick` | 日常回归（约十几项） |
| `make verify` | 全量回归（较慢，合并前可跑一次） |
| `python data-platform/verify/plan_guard.py --static` | 声明层一致性，**不用起栈** |

> `plan-dev` **不要**加 `--restate-model`：dev 和 prod 在同一栈里共享物理表，restate 会真的重写生产视图。
> Makefile 与 CI 都对这条做了检查，出现 `--restate-model` 会直接失败。

### 3.2 PR 上 CI 跑什么

**job `static`（每个 PR + push 到 main 都跑）**

1. `plan_guard.py --static`：校验声明层自洽——
   `external_models.yaml` ↔ `lakehouse/*_tables.py` 的列、source ↔ 契约 ↔ raw 表、模型文件 ↔ 模型名、SQL 引用的表能否解析；
2. `pytest data-model/tests`：契约的 1 正 N 反。

这一层不连任何服务，几十秒内出结果。**它红 = 改动本身不自洽**，先修它，不用看 bot。

> `sqlmesh lint` 已从 static 移到 bot job：它加载 `config.py` 时会实例化 spark gateway
> 并连 Iceberg REST，必须先有测试栈。

**job `sqlmesh-bot`（仅在 PR 上跑）**

1. checkout **PR 的 merge ref**（`refs/pull/<n>/merge`），保证 plan 的是"合并后"的样子；
2. 起测试栈（PG / MinIO / Nessie / Trino）并等就绪；
3. 建 Iceberg 表（`raw` / `bronze.doc_text` / `mig`）——外部表声明需要真实表存在；
4. 跑 `sqlmesh lint`（加载 spark gateway 并连 Iceberg REST，需要测试栈就绪）；
5. 跑官方 bot：

   ```bash
   sqlmesh_cicd -p transforms github --token "$GITHUB_TOKEN" run-all
   ```

bot 会：跑单元测试（当前 0 个，视为通过）、创建/更新 PR 环境、生成 plan 摘要并写到 PR 注释、
生成 prod plan 预览。**它不会部署、不会合并**（未配置自动部署）。

5. **Plan guard（Breaking 门）**：在同一临时栈里再跑一次只读的
   `sqlmesh plan prod --no-prompts --skip-backfill`，输出落文件，交给
   `plan_guard.py --plan`。默认阻断 `(Breaking)`；PR 加 `allow-breaking` label 才放行。

### 3.3 怎么读结果

- **PR 注释 / check run**：看 directly / indirectly modified、是否有 `Breaking`。
- **`No changes to plan`**：模型没变，或 fingerprint 与线上相同（SQLMesh 会规范化 SQL，纯注释/格式改动通常不产生计划；`cicd_bot` 这类非模型配置也不参与计算）。
- **`Breaking`**：CI 的 `plan_guard --plan` 默认**阻断**，PR check 会红。
  - 确认无误后给 PR 加 `allow-breaking` label，并在 PR 描述里写明原因；
  - 本地复现：`plan_guard.py --plan <plan输出>`（默认禁止 Breaking，加 `--allow-breaking` 放行）。
- **bot job 红**：workflow 最后一步会把容器日志打出来。先看 Trino 是否就绪、`pg-init` 是否成功、state 密码是否对。

### 3.4 合并

合并方式不限（本流程没有配 bot 自动合并）。**合并只代表代码进了 main，不代表数据已上线**——
上线动作在下一节。

---

## 4. 发布 / 上线流程

### 4.1 为什么合并后不自动部署

这是刻意的 desynchronized 模式：

- 运行时由部署机上的 `dagster-daemon` 负责，不是 CI；
- 生产写操作要和 daemon 的定时 tick 错开，否则会抢同一份 SQLMesh state；
- 生产凭据和网络在部署机上，不应下放到 CI。

官方 bot 支持"合并即部署"，但那要求 CI 能连生产栈并处理并发，
在系统还没正式上线的阶段不值得为它增加这个面。

### 4.2 上线步骤（在部署机上执行）

```bash
# 0) 先把两个仓更新到 main（模型在 data-model，基础设施在 data-platform）
git -C data-platform pull
git -C data-model pull

# 1) 校验当前栈/地址组合
make -C data-platform/infra env-check STACK=prod

# 2) 人工确认后执行完整发布序列（DRY=1 只打印，YES=1 跳过确认）
make -C data-platform/infra deploy STACK=prod
```

`deploy` 内部就是下面这条展开序列；单独敲仍然可用：

```bash
make -C data-platform/infra plan STACK=prod          # 只出计划
make -C data-platform/infra schedule-off             # 避开整点 tick
make -C data-platform/infra transform STACK=prod     # apply + restate
make -C data-platform/infra schedule-on              # 失败也会恢复（trap）
make -C data-platform/infra verify                   # 回归
```

注意两点：

- `transform` 内部是**两步**：先 `plan --auto-apply` 应用模型定义，再 `--restate-model` 重算 bronze。
  只跑 restate 不做模型 diff，会静默沿用旧 snapshot。
- 只改模型 SQL、不手工跑 transform 也可以：**下一次整点 tick 会加载新模型并触发重算**。
  手工 `transform` 是"不想等到下一个整点"的入口。

### 4.3 定时链路

daemon 每小时（`0 * * * *`，Asia/Shanghai）跑一次 `ingest_all`：

```
raw（接入）→ bronze → silver → parse → doc_chunk → 索引
```

- 失败重试 2 次，间隔 10s → 20s（指数）；
- 失败传感器写 `.dagster/alerts/failures.jsonl`，配了 webhook 就推送；
- 查看状态：`make daemon-status`、`make daemon-logs`；
- 改了 `orchestration/definitions.py` 之类的编排代码后：`make daemon-restart`（代码是挂载的，不用重建镜像）。

### 4.4 发版指针

「发布版本」和「实际在跑的数据」是两件事，用发布控制面对齐：

| 命令 | 作用 |
|---|---|
| `make checklist` | 上线清单，五项三态（ok / warn / blocked） |
| `make release` | 生成 manifest；六组件齐 + 评测证据 + 红线，任一不过就拒绝 |
| `make release-switch REL=rel_xxx BY=你的名字` | 切换/回滚到某一版 |
| `make release-current` | 看此刻认为在跑哪一版 |

> `checklist` 报 blocked 不一定是系统坏了。它的语义是「发布版本 == 实际在跑」，
> 数据前进了而指针没动，就会 drifted。上线前跑一次 `make release` 即可回到一致。

---

## 5. 回滚

回滚分三层，**不要混用**（契约见 [`WORKFLOW.md`](WORKFLOW.md) 第 5 节）：

| 层 | 对象 | 手段 |
|---|---|---|
| state | SQLMesh state（PG `state` schema） | 部署前 `pg_dump -n state`，失败恢复后重跑 plan 对齐（P3 实现） |
| 数据 ref | Nessie tag/branch | `make tag` / `make rollback`；默认**不 reset 分支**（raw mirror 也在写） |
| 服务发布 | release pointer / 索引批次 | `make svc-rollback` / `release-switch` |

### 5.1 state 回滚（SQLMesh）

- 发布前用 `pg_dump -n state` 快照（P3 的 Job 自动做）；失败时恢复 state，再重跑一次 plan 让视图/物理表对齐。
- state 与数据 ref 必须一起考虑：只恢复 state 而数据分支已被 reset，会出现“state 指向不存在的表”。
- 当前手工发布流程还没有自动化这一步，属于 P3 的交付项。

### 5.2 数据回滚（Nessie 引用）

回滚前先打 tag，这是硬规矩——指针一移，原位置只剩 hash，hash 不能当引用名读回来：

```bash
make tag NAME=release_2026_12_10          # 发布/高风险操作前
make refs                                 # 看所有 branch / tag
make rollback HASH=<commit hash> YES=1    # 分支级回退
```

- **回滚是分支级的**：该分支上所有表一起回到那一刻，不能只撤一张表。
- 只撤一批数据要写补偿批，不是 rollback。

### 5.3 发布版本回滚（服务发布）

```bash
make release-switch REL=<旧版本> BY=你的名字
```

### 5.4 索引批次回收

```bash
make recycle RECYCLE=plan      # 先看计划
make recycle RECYCLE=apply     # 真删
make refgc REFGC=plan          # 回收旧 tag
```

---

## 6. 凭据与权限

| 东西 | 放在哪 |
|---|---|
| 生产/测试栈的 PG、S3、SQLMesh state 密码 | `data-platform/infra/.env*`（不进版本库） |
| SQLMesh state 密码给 CI 的值 | workflow 的 `SQLMESH__...__PASSWORD`（当前是测试栈默认值） |
| bot 发注释/check 的 token | `secrets.GITHUB_TOKEN` |
| 跨仓 checkout data-platform | `secrets.DATA_PLATFORM_TOKEN`（私有仓必需；公开仓可省） |

原则：**data-model 不含任何运行时 secret**。CI 用的是临时测试栈，不接触生产 state 和 warehouse。

> **Fork PR 跑不通**：GitHub 对 fork 的 PR 给只读 token、隐藏 secrets，
> bot 既 checkout 不了私有 data-platform，也发不了注释。当前只支持同仓分支。

---

## 7. 已知限制 / 刻意不做的事

- 不在 CI 里自动部署到生产；
- 不在 CI 里自动合并 PR；
- 不在 CI 里跑 `ingest` / `seed`（PR 环境 plan 不需要数据）；
- 没有 SQLMesh 模型单测（`run-tests` 在 0 测试下视为通过）；
- bot 的自动 linter 关闭；显式 `sqlmesh lint` 放在 bot job（需要测试栈）；
- GitHub bot 不跑 SQLMesh audits（`skip_pr_backfill`）；audits 由 `make audit` / `make verify` 在部署机执行；
- CI 只跑测试栈，生产 plan 永远在部署机上人工出；
- Breaking 由 `plan_guard --plan` 阻断；`allow-breaking` label 是显式放行口；
- `sqlmesh-bot` 需要在分支保护里设为 required check，否则门不生效。

---

## 8. 排障

| 现象 | 先看 | 常见原因 |
|---|---|---|
| `static` 红 | `plan_guard` 输出 | 列名漂移 / 契约对不上 / 模型名与路径不符 / SQL 引用了不存在的表 |
| bot 红 | workflow 末尾的容器日志 | Trino 未就绪、`pg-init` 失败、state 密码错、外部表没建 |
| plan 显示 `No changes` 但你以为改了 | 改的是不是模型 | 只改注释/非模型配置不会产生计划 |
| PR 环境创建失败 | bot 注释里的异常 | 网关连不上 / `external_models.yaml` 里的表不存在 |
| 定时不跑 | `make daemon-status`、`make daemon-logs` | daemon 没起、`DAGSTER_HOME` 缺配置、schedule 被 `schedule-off` |
| `checklist` 报 blocked | `make release-current` | 发布指针落后于数据（drifted），发一次版即可 |
| 手工 transform 报 state 冲突 | 是否和 daemon 并发 | 先 `schedule-off`，跑完再 `schedule-on` |

---

## 9. 速查表

```bash
# ── 开发机 ──────────────────────────────────────────────
make -C data-platform/infra plan-dev        # dev 环境试跑
make -C data-platform/infra plan            # prod 计划（只读）
make -C data-platform/infra verify-quick    # 日常回归
python data-platform/verify/plan_guard.py --static   # 声明层一致性

# ── CI（自动，PR 上）────────────────────────────────────
# static:      plan_guard --static + pytest
# sqlmesh-bot: 起测试栈 + sqlmesh lint + sqlmesh_cicd run-all（PR 环境 plan + 注释）

# ── 部署机（发布）───────────────────────────────────────
git -C data-platform pull && git -C data-model pull
make -C data-platform/infra env-check STACK=prod
make -C data-platform/infra deploy STACK=prod    # = plan → schedule-off → transform → schedule-on → verify
make -C data-platform/infra checklist
make -C data-platform/infra release

# ── 回滚 ────────────────────────────────────────────────
make -C data-platform/infra tag NAME=<name>
make -C data-platform/infra rollback HASH=<hash> YES=1
make -C data-platform/infra release-switch REL=<rel> BY=<you>
```

---

## 附录：如果迁到 GitLab

官方 bot **不可用**，`cicd_bot` 配置也应从 `config.py` 删掉。能保留的是：

- `plan_guard.py --static`：不依赖任何平台，直接放进 CI job；
- 普通 `sqlmesh plan / test / lint`：作为 GitLab job 跑；
- `plan_guard.py --plan <plan输出>`：替代 bot 的"验证 plan"这一半。

失去的是：MR 注释、check run、PR 环境摘要、自动部署/合并。这些要么自己调 GitLab API，
要么接受"CI 只跑命令、结果看 job 日志"。
