"""P0 spike 项目配置：原生 SQLMesh Spark Gateway + 本地 DuckDB state。

这个项目只服务 P0 矩阵，不参与主项目 plan：
  · 一个 FULL 模型（annotated，命中 0 行 bug 的路径）
  · 一个 INCREMENTAL_BY_UNIQUE_KEY 模型（走 MERGE 路径）
  · 源表 p0.source 由 run_p0.py 用 PyIceberg 创建

spark.master 默认 local[*]；设 CONTEXTA_P0_SPARK_MASTER=k8s://... 可切 k8s，
k8s 模式需要 CONTEXTA_SPARK_IMAGE。
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

P0_DIR = Path(__file__).resolve().parent
RUNTIME_SQLMESH = P0_DIR.parent
if str(RUNTIME_SQLMESH) not in sys.path:
    sys.path.insert(0, str(RUNTIME_SQLMESH))

from spark_env import ADD_OPENS, DEFAULT_JARS  # noqa: E402
from sqlmesh.core.config import Config, GatewayConfig, ModelDefaultsConfig  # noqa: E402
from sqlmesh.core.config.connection import (  # noqa: E402
    DuckDBConnectionConfig,
    SparkConnectionConfig,
)

_MASTER = os.environ.get("CONTEXTA_P0_SPARK_MASTER", "local[*]")

_CONF = {
    "spark.master": _MASTER,
    "spark.jars": os.environ.get("CONTEXTA_SPARK_JARS", DEFAULT_JARS),
    "spark.driver.memory": os.environ.get("CONTEXTA_SPARK_DRIVER_MEMORY", "2g"),
    "spark.driver.extraJavaOptions": ADD_OPENS,
    "spark.executor.extraJavaOptions": ADD_OPENS,
    "spark.sql.codegen.wholeStage": "false",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.iceberg": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.iceberg.type": "rest",
    "spark.sql.catalog.iceberg.uri": os.environ.get(
        "CONTEXTA_CATALOG_URI", "http://localhost:19120/iceberg/"
    ),
    "spark.sql.catalog.iceberg.warehouse": "warehouse",
    "spark.sql.catalog.iceberg.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.iceberg.s3.endpoint": os.environ.get(
        "S3_ENDPOINT", "http://localhost:9000"
    ),
    "spark.sql.catalog.iceberg.s3.path-style-access": "true",
    "spark.sql.catalog.iceberg.s3.access-key-id": os.environ.get(
        "S3_ACCESS_KEY", "minioadmin"
    ),
    "spark.sql.catalog.iceberg.s3.secret-access-key": os.environ.get(
        "S3_SECRET_KEY", "minioadmin"
    ),
    "spark.sql.catalog.iceberg.s3.region": os.environ.get("S3_REGION", "us-east-1"),
    "spark.sql.defaultCatalog": "iceberg",
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.sql.warehouse.dir": "/tmp/spark-warehouse",
    "spark.sql.shuffle.partitions": os.environ.get(
        "CONTEXTA_SPARK_SHUFFLE_PARTITIONS", "4"
    ),
}

if _MASTER.startswith("k8s://"):
    _image = os.environ.get("CONTEXTA_SPARK_IMAGE", "").strip()
    if not _image:
        raise RuntimeError("k8s 模式必须设 CONTEXTA_SPARK_IMAGE（executor 镜像）")
    _sa = os.environ.get("CONTEXTA_SPARK_SERVICE_ACCOUNT", "contexta-spark")
    _CONF.update(
        {
            "spark.kubernetes.container.image": _image,
            "spark.kubernetes.namespace": os.environ.get(
                "CONTEXTA_SPARK_NAMESPACE", "default"
            ),
            "spark.kubernetes.authenticate.driver.serviceAccountName": _sa,
            "spark.kubernetes.authenticate.executor.serviceAccountName": _sa,
            "spark.kubernetes.container.image.pullPolicy": os.environ.get(
                "CONTEXTA_SPARK_IMAGE_PULL_POLICY", "IfNotPresent"
            ),
            "spark.kubernetes.executor.podNamePrefix": "contexta-p0",
            "spark.dynamicAllocation.enabled": "true",
            "spark.dynamicAllocation.shuffleTracking.enabled": "true",
            "spark.dynamicAllocation.minExecutors": os.environ.get(
                "CONTEXTA_SPARK_DYNAMIC_MIN", "0"
            ),
            "spark.dynamicAllocation.maxExecutors": os.environ.get(
                "CONTEXTA_SPARK_DYNAMIC_MAX", "8"
            ),
            "spark.dynamicAllocation.initialExecutors": os.environ.get(
                "CONTEXTA_SPARK_DYNAMIC_INITIAL", "1"
            ),
            "spark.driver.bindAddress": "0.0.0.0",
        }
    )
    _host = os.environ.get("CONTEXTA_SPARK_DRIVER_HOST", "").strip()
    if _host:
        _CONF["spark.driver.host"] = _host

config = Config(
    gateways={
        "spark": GatewayConfig(
            # 不传 catalog=：SQLMesh 0.236 会发 `USE CATALOG iceberg`，Spark 3.5 不认；
            # 由 spark.sql.defaultCatalog 决定默认 catalog 即可。
            connection=SparkConnectionConfig(config=_CONF),
            state_connection=DuckDBConnectionConfig(
                database=str(P0_DIR / "p0_state.duckdb")
            ),
            state_schema="state",
        )
    },
    default_gateway="spark",
    model_defaults=ModelDefaultsConfig(dialect="spark", start="2026-01-01"),
)
