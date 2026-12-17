# 数据能力域验证脚本（ADR 0014）

按角色拆分后的归属：

| 脚本 | 归属 | 内容 |
| --- | --- | --- |
| `m1_raw_tables.py` | 平台 DoD | raw 表结构 / 写入 / Nessie 锚点 / 跨引擎 |
| `m2_ingest.py` | 平台 DoD | 门禁 / 幂等 / 锚点 / 提交式推进 / 失败可见 / 跨引擎 |
| `m6_multi_source.py` | 平台 DoD | 多源共存 / 水位隔离 / 缺省按源 / 跨源同内容不互吃 |
| `m7_record.py` | 平台 DoD | 加一张表的平台侧（契约 / raw / 门禁 / 幂等 / 旧表不动） |
| `m3_bronze.py` | 平台 fixture + 结构/去重 | 模型口径与唯一性在 `data-model/tests/model/bronze.py` |
| `m5_silver.py` | 平台 fixture + upsert/重建 | 模型口径与唯一性在 `data-model/tests/model/silver.py` |
| `m8_record_silver.py` | 平台 fixture + 生命周期/迟到/重开/跨租户 | 稳定视图 / 口径 / 唯一性在 `data-model/tests/model/record_current.py` |
| `m9_parse_chunk.py` | 平台解析 + 端到端新文档 | 切片口径 / 锚点回指 / chunk_id 稳定在 `data-model/tests/model/chunk.py` |
| （已迁出）`m10_evidence_anchor.py` | 模型 | 整份迁到 `data-model/tests/model/evidence_anchor.py` |

平台脚本负责造数 / 接入 / 解析 / 变异，模型断言脚本只读结果并用 SQLMesh CLI 做必要的 restate；
Makefile 的 `verify-bronze / verify-silver / verify-record-silver / verify-parse / verify-anchor`
会串行调用两边。

待后续（阶段 3，`ctx` fixture 接口就绪后）：
- `m8_record_silver.py` 的探针造数与生命周期断言、`m3_bronze.py` 的同内容去重
  也迁成模型测试（由 `ctx` 提供 fixture 注入，不再依赖平台模块 import）。
