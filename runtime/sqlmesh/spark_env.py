"""生成 SQLMesh 配置所需的 Spark 常量（ADR 0014）。

这些值与 Spark 作业侧共享同一套 jar 缓存约定；平台生成的临时工程 config.py
会把这些常量内联进去，避免依赖模型仓的 `mig.spark`。
"""

from __future__ import annotations

import os
from pathlib import Path

SPARK_CACHE = Path(os.environ.get("CONTEXTA_SPARK_CACHE", Path.home() / ".cache" / "contexta-spark"))
ICEBERG_VERSION = "1.7.1"
SPARK_SCALA = "3.5_2.12"

DEFAULT_JARS = ",".join(
    str(SPARK_CACHE / "jars" / f)
    for f in (
        f"iceberg-spark-runtime-{SPARK_SCALA}-{ICEBERG_VERSION}.jar",
        f"iceberg-aws-bundle-{ICEBERG_VERSION}.jar",
    )
)

ADD_OPENS = " ".join(
    f"--add-opens=java.base/{m}=ALL-UNNAMED"
    for m in (
        "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net",
        "java.nio", "java.util", "java.util.concurrent", "java.util.concurrent.atomic",
        "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar",
    )
)


def spark_env_source() -> str:
    return f"ADD_OPENS = {ADD_OPENS!r}\nDEFAULT_JARS = {DEFAULT_JARS!r}"
