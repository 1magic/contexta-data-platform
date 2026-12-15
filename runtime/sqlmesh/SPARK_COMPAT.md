# SQLMesh Spark/Iceberg 兼容补丁

## 修的是什么

SQLMesh 0.236.x 的 `SparkEngineAdapter._get_data_objects` 用 `SHOW TABLE EXTENDED`
查表；Iceberg v2 表上 Spark 拒绝这个 Hive 元数据命令，异常被 `except Exception: return []`
吞掉。上层 `replace_query` 因此认为表不存在，走 `CREATE TABLE IF NOT EXISTS ... AS SELECT`；
而 annotated 模型的目标表已经被 evaluator 建好，Spark 跳过整个 SELECT —— **plan 成功、0 行**。

补丁只覆盖 `_get_data_objects` 一个方法：

1. 优先 `spark.catalog.listTables(schema)`（能区分 view/table）；
2. 失败回退 `SHOW TABLES IN schema`（拿不到 view 类型，会告警）；
3. 都失败才回退原实现。

修好后 `table_exists=True`，`replace_query` 走 Spark 的 `INSERT OVERWRITE`。

## 入口

- CLI：`data-platform/runtime/sqlmesh/sqlmesh_patched.py`
- CI bot：`data-platform/runtime/sqlmesh/sqlmesh_cicd_patched.py`
- `data-platform/infra/Makefile` 的 `SQLMESH` 已指向平台 runtime 的 CLI 包装入口。
- 补丁本体：`data-platform/runtime/sqlmesh/sqlmesh_spark_compat.py`

不修改 `.venv`、不修改 SQLMesh 源码，只在运行时替换类方法。

## 自动失效（升级口子）

`apply()` 先做特征检测：读取当前 `SparkEngineAdapter._get_data_objects` 的源码，
只有仍然包含 `SHOW TABLE EXTENDED` + `except Exception` + `return []` 时才打补丁。
上游一旦改了这段实现，`apply()` 返回 `False` 并打印：

```
SQLMesh <version> no longer matches the 0.236 Spark/Iceberg bug; compat patch skipped
```

## 本地 P0 结果

环境：SQLMesh 0.236.4 · Spark 3.5.10 `local[*]` · Iceberg 1.7.1 · Nessie REST。

| 模型 | 未打补丁 | 打补丁 |
|---|---|---|
| `p0.full_target` | 0 行 / 0 snapshot / 0 file | 3 行 / 1 snapshot / 1 file |
| `p0.incr_target` | 0 行 / 0 snapshot / 0 file | 3 行 / 1 snapshot / 1 file |

注意：prod 环境下模型名是 **view**，物理表在 `sqlmesh__p0.p0__<model>__<hash>`；
P0 脚本断言的是物理表。k8s 列等集群可用后跑 `--master k8s`。

## 升级 SQLMesh 时的检查清单

1. 升级依赖，跑 P0 矩阵：
   - `FULL` / `INCREMENTAL_BY_UNIQUE_KEY` × `local[*]` / k8s；
   - 每个都断言 `COUNT(*)`、snapshot 数、file 数，不只看出码；
   - 覆盖 `plan dev`（view 创建）、apply/run、MERGE、audit。

本地矩阵入口：

```bash
cd data-model
../.venv/bin/python transforms/p0/run_p0.py --master local
```

它会先用未打补丁的 CLI 复现 `FULL` 0 行，再用补丁入口跑一次并断言两张表都是 3 行；
k8s 列等集群可用后跑 `--master k8s`。
2. 看日志：出现 "compat patch skipped" 且 P0 通过 → 上游已修。
3. 删除：
   - `sqlmesh_patched.py` / `sqlmesh_cicd_patched.py` 里的 `apply()` 调用；
   - 本文件与 `sqlmesh_spark_compat.py`；
   - Makefile / CI 里的包装入口改回原始 `sqlmesh` / `sqlmesh_cicd`。
4. 如果仍匹配 bug 特征 → 补丁继续生效，等下一次上游改动再评估。

## 注意

- `SHOW TABLES` 回退无法区分 view；如果 `listTables` 在你们的 catalog/namespace 上不可用，
  P0 矩阵必须额外覆盖 view，否则可能把 dev view 当 table。
- CI bot 如果内部用子进程调 `sqlmesh`，包装入口的补丁不会自动传到子进程；切到 Spark
  gateway 前要验证这一点，必要时用 `PYTHONPATH` + `sitecustomize` 或替换镜像内的 `sqlmesh` 可执行文件。
- 这是临时兼容层，不是长期 fork。上游修复后按上面的清单删除。
