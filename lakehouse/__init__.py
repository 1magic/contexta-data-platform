"""lakehouse：raw 结构的定义与写入入口。

这个包只做三件事：连 catalog、定义 raw 表、把 Arrow 表追加进 Iceberg。
它**不做**校验（校验在契约和门禁阶段）、不做转换（转换是 SQLMesh 的事）。
"""

__all__ = ["catalog", "raw_tables"]
