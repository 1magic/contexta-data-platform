"""Spark 会话工厂：**作业侧唯一的一份**。

和 `data-platform/verify/probe_spark.py` 的关系（两个刻意不共享代码的东西）：
  探针  —— 验「这个环境能不能跑 Spark」，五段分开报错，自带默认值、不读项目配置。
  这个  —— 「给我一个连得上 Iceberg 的 session」，作业用。
共享会让它们互相拖死：探针必须能在 data-model 装坏的情况下独立跑，
作业也必须能在没人跑过探针的情况下正常工作。两边各三十行，重复得起。

为什么不读 SQLMesh 的 `SparkConnectionConfig`：
  Spark 不走 SQLMesh 网关（决策与根因见 data-platform/infra/ROADMAP.md §5.3），
  没有「网关配置」可读。这里自己拼 SparkConf 是 C 方案的直接后果，不是绕路。

配置来源全部是环境变量 + 默认值，默认值是**宿主机视角**。容器里由 compose 覆盖成
host.docker.internal / minio 那一套（和 Trino、解析作业同一套地址约定）。
"""

from __future__ import annotations

import os
from pathlib import Path

# jar 缓存目录：宿主机 ~/.cache/contexta-spark/jars，容器里只读挂到 /spark-cache/jars。
# 两边共用宿主机这一份文件（compose 挂载），所以版本只有一个真相。
SPARK_CACHE = Path(os.environ.get("CONTEXTA_SPARK_CACHE", Path.home() / ".cache" / "contexta-spark"))

ICEBERG_VERSION = "1.7.1"
# 咬死的组合：iceberg-spark-runtime 的 3.5_2.12 对应 Spark 3.5 + Scala 2.12，
# 与 requirements-dev.txt 里的 pyspark 3.5.x 是一对。单独升一个 = NoSuchMethodError。
SPARK_SCALA = "3.5_2.12"

DEFAULT_JARS = ",".join(
    str(SPARK_CACHE / "jars" / f)
    for f in (
        f"iceberg-spark-runtime-{SPARK_SCALA}-{ICEBERG_VERSION}.jar",
        f"iceberg-aws-bundle-{ICEBERG_VERSION}.jar",
    )
)

# Java 17 的模块封装要求这些 --add-opens；少一条的症状是 IllegalAccessError，
# 报错里全是 Spark 内部类名，看不出是 JDK 版本问题。
ADD_OPENS = " ".join(
    f"--add-opens=java.base/{m}=ALL-UNNAMED"
    for m in (
        "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net",
        "java.nio", "java.util", "java.util.concurrent", "java.util.concurrent.atomic",
        "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar",
    )
)


def build_conf(catalog: str = "iceberg") -> dict[str, str]:
    """作业用的 SparkConf。键名必须与 Spark / Iceberg 官方一致，否则不报错、只是不生效。"""
    mode = os.environ.get("CONTEXTA_SPARK_SUBMIT_MODE", "local").strip().lower()
    conf = {
        "spark.jars": os.environ.get("CONTEXTA_SPARK_JARS", DEFAULT_JARS),
        "spark.driver.memory": os.environ.get("CONTEXTA_SPARK_DRIVER_MEMORY", "2g"),
        "spark.sql.shuffle.partitions": os.environ.get("CONTEXTA_SPARK_SHUFFLE_PARTITIONS", "4"),
        "spark.driver.extraJavaOptions": ADD_OPENS,
        "spark.executor.extraJavaOptions": ADD_OPENS,
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"spark.sql.catalog.{catalog}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{catalog}.type": "rest",
        f"spark.sql.catalog.{catalog}.uri": os.environ.get(
            "CONTEXTA_CATALOG_URI", "http://localhost:19120/iceberg/"
        ),
        f"spark.sql.catalog.{catalog}.warehouse": "warehouse",
        f"spark.sql.catalog.{catalog}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"spark.sql.catalog.{catalog}.s3.endpoint": os.environ.get(
            "S3_ENDPOINT", "http://localhost:9000"
        ),
        f"spark.sql.catalog.{catalog}.s3.path-style-access": "true",
        f"spark.sql.catalog.{catalog}.s3.access-key-id": os.environ.get("S3_ACCESS_KEY", "minioadmin"),
        f"spark.sql.catalog.{catalog}.s3.secret-access-key": os.environ.get(
            "S3_SECRET_KEY", "minioadmin"
        ),
        f"spark.sql.catalog.{catalog}.s3.region": "us-east-1",
        "spark.sql.defaultCatalog": catalog,
        # mig 层的表和 raw 一样按天分区。Spark 对**分区表**的 INSERT OVERWRITE 默认是
        # 静态覆盖（要求写出 PARTITION 子句），设成 dynamic 才是「覆盖查询命中的那些分区」。
        # 少这一行，作业会在 INSERT 那一步报 "Dynamic partition strict mode requires…"。
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        # 我们一张 spark_catalog 的表都不建，但 Spark 起会话时仍按默认值在**当前目录**
        # 建 spark-warehouse/。容器里当前目录是只读挂载 → 直接失败，所以钉到 /tmp。
        "spark.sql.warehouse.dir": "/tmp/spark-warehouse",
    }
    if mode == "local":
        # 本地自己起 JVM。
        conf["spark.master"] = os.environ.get("CONTEXTA_SPARK_MASTER", "local[2]")
    else:
        # k8s 的 master 由 spark-submit 设；executor pod 要连回 driver，
        # 所以 driver 监听所有网卡（driver.host 由 mig/submit.py 传）。
        conf["spark.driver.bindAddress"] = "0.0.0.0"
    return conf


def session(app_name: str = "contexta-mig", catalog: str = "iceberg"):
    """建（或复用）一个带 Iceberg catalog 的 SparkSession。"""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    for key, value in build_conf(catalog).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
