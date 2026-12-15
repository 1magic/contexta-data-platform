# data-platform

平台运行时与治理：接入、解析提取、目录/建表、SQLMesh/Spark 运行时、Dagster 编排、服务层（PG `idx`/`ops`/`gov` + API）、验证与发布。

> ADR 0014 起：`data-model` 收缩为纯模型包，平台读取模型仓 `main`（部署钉 SHA）并生成运行时配置；流程见 `docs/adr/0014-model-platform-boundary.md` 与 `docs/plans/model-platform-boundary-migration.md`。

**工作区手册在 [`infra/README.md`](infra/README.md)** —— 它讲的是整个 Contexta 工作区
（两个仓怎么配合跑起来），不只是这个仓，所以放在 `infra/` 而不是这里。

**只想用起来：[`infra/USAGE.md`](infra/USAGE.md)** —— 入口、参数、预期输出、出错先看哪。
README 讲「为什么这样做」，USAGE 讲「怎么用」。

**CI/CD 流程：[`infra/CICD.md`](infra/CICD.md)** —— 改了模型后 CI 跑什么、怎么上线、怎么回滚。

> 没有自研前端：对外只有 JSON 接口，界面用现成的五个（Swagger / Dagster / Trino /
> MinIO Console / Nessie）。见 USAGE 第 0 节。

```bash
make -C infra help     # 可用命令
make -C infra verify   # 三项 DoD
```

> 这里的 Makefile 会引用 `../data-model`。那是**编排**不是依赖：两仓代码互不 import，
> 单独 checkout 本仓时，`up / migrate / probe / verify-pg` 全部正常。
