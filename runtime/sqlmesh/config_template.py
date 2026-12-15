"""平台生成的 SQLMesh 项目配置模板（ADR 0014）。

`ctx model plan/compose` 会把它放进临时工程并替换 __SPARK_ENV__ 常量块。

Trino 主网关 + SQLMesh 原生 Spark gateway（flex 先用）。

用 Python 配置而不是 YAML，因为 Spark gateway 的 `spark.jars` 需要从
环境变量/缓存路径计算；YAML 无法展开 env，也不方便同时维护 trino / spark 两套连接。

`default_gateway`/`model_defaults` 仍是 trino；flex 模型在 MODEL 里显式写
`gateway spark` / `dialect spark`，其余模型不带 gateway 就走 trino。
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

TRANSFORMS = Path(__file__).resolve().parent
DATA_MODEL = TRANSFORMS.parent
if str(DATA_MODEL) not in sys.path:
    sys.path.insert(0, str(DATA_MODEL))

# __SPARK_ENV_BEGIN__
ADD_OPENS = ""
DEFAULT_JARS = ""
# __SPARK_ENV_END__
from sqlmesh.core import constants as c  # noqa: E402
from sqlmesh.core.config import Config, GatewayConfig, ModelDefaultsConfig  # noqa: E402
from sqlmesh.core.config.connection import (  # noqa: E402
    PostgresConnectionConfig,
    SparkConnectionConfig,
    TrinoConnectionConfig,
)
from sqlmesh.integrations.github.cicd.config import GithubCICDBotConfig  # noqa: E402

_STATE = PostgresConnectionConfig(
    host=os.environ.get("PG_HOST", "localhost"),
    port=int(os.environ.get("PG_PORT", "5432")),
    user=os.environ.get("SQLMESH_DB_USER", "contexta_sqlmesh"),
    password=os.environ.get("SQLMESH_DB_PASSWORD", "contexta_sqlmesh_dev"),
    database=os.environ.get("SQLMESH_DB_DATABASE", "sqlmesh"),
)

_TRINO = TrinoConnectionConfig(
    host=os.environ.get("TRINO_HOST", "localhost"),
    port=int(os.environ.get("TRINO_PORT", "8080")),
    user="contexta",
    catalog="iceberg",
    http_scheme="http",
)

_MASTER = os.environ.get("CONTEXTA_SPARK_MASTER", "local[*]")

# Spark 默认的 Hive 元数据库用内嵌 Derby，位置相对于**进程 cwd**。容器里 cwd 是
# data-model/sqlmesh（只读 mount），Derby 建不了 metastore_db，Spark 会话会挂起并
# 在日志里刷 "read-only user or a user in a read-only database"。我们实际用的是
# Iceberg REST catalog，Derby 只是个空壳 —— 把它的 home 指到可写目录即可。
_DERBY_HOME = Path(os.environ.get("CONTEXTA_DERBY_HOME", "/tmp/contexta-derby"))
_DERBY_HOME.mkdir(parents=True, exist_ok=True)
_JAVA_OPTS = f"{ADD_OPENS} -Dderby.system.home={_DERBY_HOME}"

_SPARK_CONF = {
    "spark.master": _MASTER,
    "spark.jars": os.environ.get("CONTEXTA_SPARK_JARS", DEFAULT_JARS),
    "spark.driver.memory": os.environ.get("CONTEXTA_SPARK_DRIVER_MEMORY", "2g"),
    "spark.driver.extraJavaOptions": _JAVA_OPTS,
    "spark.executor.extraJavaOptions": _JAVA_OPTS,
    # Spark 3.5 的 whole-stage codegen 在 GROUP BY 生成类加载阶段会 SIGSEGV
    # （SymbolTable::do_lookup）；Spark gateway 下必须关掉。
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
    # 不传 catalog=：SQLMesh 0.236 会发 USE CATALOG，Spark 3.5 不认。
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
    _SPARK_CONF.update(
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
            "spark.kubernetes.executor.podNamePrefix": "contexta-mig-flex",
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
        _SPARK_CONF["spark.driver.host"] = _host

config = Config(
    gateways={
        "trino": GatewayConfig(
            connection=_TRINO,
            state_connection=_STATE,
            state_schema="state",
        ),
        "spark": GatewayConfig(
            connection=SparkConnectionConfig(config=_SPARK_CONF),
            state_connection=_STATE,
            state_schema="state",
        ),
    },
    default_gateway="trino",
    gateway_managed_virtual_layer=False,
    model_defaults=ModelDefaultsConfig(
        gateway="trino", dialect="trino", start="2026-11-01"
    ),
    cicd_bot=GithubCICDBotConfig(skip_pr_backfill=True),
    ignore_patterns=[*c.IGNORE_PATTERNS, "p0/**", "p0"],
)
