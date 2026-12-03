# data-platform

服务态的生产者：PG 全部表（`idx` / `ops` / `gov`）+ 对外 API。

**工作区手册在 [`infra/README.md`](infra/README.md)** —— 它讲的是整个 Contexta 工作区
（两个仓怎么配合跑起来），不只是这个仓，所以放在 `infra/` 而不是这里。

```bash
make -C infra help     # 可用命令
make -C infra verify   # 三项 DoD
```

> 这里的 Makefile 会引用 `../data-model`。那是**编排**不是依赖：两仓代码互不 import，
> 单独 checkout 本仓时，`up / migrate / probe / verify-pg` 全部正常。
