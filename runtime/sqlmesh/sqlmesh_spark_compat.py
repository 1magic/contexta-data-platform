"""SQLMesh Spark/Iceberg 兼容补丁（临时，带自动失效口子）。

## 修的 bug

SQLMesh 0.236.x 的 `SparkEngineAdapter._get_data_objects` 用
`SHOW TABLE EXTENDED ...` 查表；Iceberg v2 表上 Spark 拒绝这个 Hive 元数据命令，
异常被 `except Exception: return []` 吞掉。上层 `replace_query` 于是认为表不存在，
走 `CREATE TABLE IF NOT EXISTS ... AS SELECT`；而 annotated 模型的目标表已经被
evaluator 建好，Spark 跳过整个 SELECT —— plan 成功、0 行。

## 补丁做什么

只覆盖 `SparkEngineAdapter._get_data_objects` 一个方法：

1. 优先用 `spark.catalog.listTables(schema)`，它能返回 `tableType`，view/table 可区分；
2. `listTables` 失败时回退 `SHOW TABLES IN schema`（这条会丢 view 类型，日志会告警）；
3. 都失败才回退原实现。

修好后 `table_exists=True`，`replace_query` 会走 Spark 的 `INSERT OVERWRITE`，
而不是 `CREATE TABLE IF NOT EXISTS`。

## 给升级留的口子

`apply()` 会先做特征检测：读取当前 `SparkEngineAdapter._get_data_objects` 的源码，
只有仍然包含 `SHOW TABLE EXTENDED` + `except Exception` + `return []` 这三个特征时才打补丁。
上游一旦改了这段实现，`apply()` 直接返回 `False` 并跳过，不会覆盖新代码。

升级 SQLMesh 的流程：
1. 升级后跑 P0 矩阵（FULL / INCREMENTAL_BY_UNIQUE_KEY × local[*] / k8s，断言行数）；
2. 如果日志出现 "compat patch skipped" 且 P0 通过，删掉 wrapper 里的 `apply()` 调用和本文件；
3. 如果仍然匹配 bug 特征，补丁继续生效，等下一次上游改动再评估。

不修改 `.venv`，不修改 SQLMesh 源码；只做运行时方法替换。
"""

from __future__ import annotations

import inspect
import logging
import typing as t

from sqlmesh.core.dialect import to_schema
from sqlmesh.core.engine_adapter.shared import DataObject, DataObjectType
from sqlmesh.core.engine_adapter.spark import SparkEngineAdapter

logger = logging.getLogger(__name__)

# 0.236.x 的已知 bug 特征。上游改了这些字符串，apply() 会自动不生效。
_BUG_MARKERS = ("SHOW TABLE EXTENDED", "except Exception", "return []")

_ORIGINAL: t.Optional[t.Callable[..., t.List[DataObject]]] = None
_APPLIED = False


def _patched_get_data_objects(
    self: SparkEngineAdapter,
    schema_name: t.Any,
    object_names: t.Optional[t.Set[str]] = None,
) -> t.List[DataObject]:
    if object_names is not None and not object_names:
        return []
    names = set(object_names) if object_names is not None else None
    schema_sql = to_schema(schema_name).sql(dialect=self.dialect)
    catalog = self.get_current_catalog()

    try:
        tables = self.spark.catalog.listTables(schema_sql)
    except Exception as exc:  # noqa: BLE001 - 回退链要覆盖不同 Spark 版本的异常
        logger.warning(
            "spark.catalog.listTables(%r) failed: %s; falling back to SHOW TABLES",
            schema_sql,
            exc,
        )
        tables = None

    if tables is not None:
        objects: t.List[DataObject] = []
        for table in tables:
            if getattr(table, "isTemporary", False):
                continue
            name = getattr(table, "name", None)
            if not name or (names is not None and name not in names):
                continue
            table_type = str(getattr(table, "tableType", "") or "").upper()
            objects.append(
                DataObject(
                    catalog=catalog,
                    schema=getattr(table, "database", None) or schema_sql,
                    name=name,
                    type=(
                        DataObjectType.VIEW
                        if "VIEW" in table_type
                        else DataObjectType.TABLE
                    ),
                )
            )
        return objects

    # listTables 不可用时的回退：能拿到表名，但拿不到 view 类型。
    try:
        rows = self.fetch_pyspark_df(f"SHOW TABLES IN {schema_sql}").collect()
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "SHOW TABLES IN %r failed: %s; using original adapter",
            schema_sql,
            exc,
        )
        if _ORIGINAL is None:
            return []
        return _ORIGINAL(self, schema_name, object_names)

    logger.warning(
        "SHOW TABLES fallback for %r cannot distinguish views; "
        "views will be reported as tables",
        schema_sql,
    )
    objects = []
    for row in rows:
        row_dict = row.asDict() if not isinstance(row, dict) else row
        if row_dict.get("isTemporary"):
            continue
        name = row_dict.get("tableName")
        if not name or (names is not None and name not in names):
            continue
        objects.append(
            DataObject(
                catalog=catalog,
                schema=(
                    row_dict.get("namespace")
                    or row_dict.get("database")
                    or schema_sql
                ),
                name=name,
                type=DataObjectType.TABLE,
            )
        )
    return objects


def _looks_like_known_bug() -> bool:
    try:
        source = inspect.getsource(SparkEngineAdapter._get_data_objects)
    except (OSError, TypeError):
        return False
    return all(marker in source for marker in _BUG_MARKERS)


def apply() -> bool:
    """打补丁；上游已改则返回 False。重复调用安全。"""
    global _ORIGINAL, _APPLIED
    if _APPLIED:
        return True

    import sqlmesh

    if not _looks_like_known_bug():
        logger.info(
            "SQLMesh %s no longer matches the 0.236 Spark/Iceberg bug; "
            "compat patch skipped",
            sqlmesh.__version__,
        )
        return False

    _ORIGINAL = SparkEngineAdapter._get_data_objects
    SparkEngineAdapter._get_data_objects = _patched_get_data_objects  # type: ignore[method-assign]
    _APPLIED = True
    logger.warning(
        "Applied SQLMesh Spark/Iceberg compat patch for %s "
        "(remove when _get_data_objects no longer uses SHOW TABLE EXTENDED)",
        sqlmesh.__version__,
    )
    return True


def revert() -> None:
    """撤销补丁（测试用；生产不需要）。"""
    global _APPLIED
    if _APPLIED and _ORIGINAL is not None:
        SparkEngineAdapter._get_data_objects = _ORIGINAL  # type: ignore[method-assign]
        _APPLIED = False
