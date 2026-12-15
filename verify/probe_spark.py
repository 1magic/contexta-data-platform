"""Spark 运行时探针：**这台机器 / 这个容器到底能不能跑 Spark 连 Iceberg**，分五段回答。

为什么需要它：Spark 计算走独立作业（Dagster asset），不经过 SQLMesh 网关 —— 见
data-platform/infra/ROADMAP.md §5.3。但「能起 Spark」和「能读写 Iceberg」是两件事，
而下面几件互相独立的事任何一件坏了，表现都长得很像（作业在某一步红），修法却完全不同：

  ① 缺 java / 缺 pyspark      —— 镜像问题，改 Dockerfile
  ② jar 路径不存在            —— 挂载问题，改 compose 的 /spark-cache
  ③ catalog 连不上            —— 地址问题（容器里 localhost 是容器自己）
  ④ 表读不回来                —— 凭据 / endpoint 问题（Nessie 会下发 s3.endpoint，
                                 客户端覆盖不掉，宿主机得靠 hosts 文件骗过去）
  ⑤ 写不进去                  —— 写比读多两步：PUT 数据文件 + 向 Nessie commit。
                                 读全绿、写失败完全可能，而「能不能跑作业」这条判据落在写上

所以这个脚本**按这个顺序**逐段验，每段单独报，不是到第一处就抛异常。

配置**不读 SQLMesh 的 config.yaml**（Spark 已经不在网关里了），而是自带默认值 + 参数覆盖。
默认值是宿主机视角；容器里由 Makefile 的 verify-spark 目标传入另一套地址。
刻意保留这一点：探针验的是「这个环境」，不是「某个配置文件写得对不对」。

第 5 段会建 `tmp.spark_probe` 再删掉（无论成败），不在生产 schema 上留东西。
不想让它写（比如只读巡检）就加 `--no-write`。

退出码（给 make 用，别改成统一 0）：
  0  全过
  3  缺 java 或 pyspark —— 换镜像 / 装依赖，不是配置问题
  4  jar 文件不在 —— 宿主机跑 `make spark-setup`
  5  SparkSession 起不来 —— 看 stderr 里 JVM 的原始报错
  6  catalog 连不上 —— 多半是 uri / Nessie 没起
  7  表读不回来（catalog 通了、S3 不通）—— 凭据或 endpoint
  8  写不进去（读通了但 commit 失败）—— 写权限 / 元数据锁

用法：
  python data-platform/verify/probe_spark.py                      # 宿主机（默认地址）
  python data-platform/verify/probe_spark.py --no-write           # 只读巡检
  python data-platform/verify/probe_spark.py --table bronze.doc_asset
  docker compose exec dagster-daemon python /ctx/data-platform/verify/probe_spark.py \
      --jars /spark-cache/jars/... --nessie http://host.docker.internal:19120/iceberg/ \
      --s3 http://minio:9000                                      # 容器（由 make verify-spark 生成）
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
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

# Java 17 的模块封装要求这些 --add-opens，少一条的症状是 IllegalAccessError（报错里带 Spark 内部类名）。
ADD_OPENS = " ".join(
    f"--add-opens=java.base/{m}=ALL-UNNAMED"
    for m in (
        "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net",
        "java.nio", "java.util", "java.util.concurrent", "java.util.concurrent.atomic",
        "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar",
    )
)

OK = "  OK   "
BAD = "  FAIL "


def _fail(code: int, msg: str) -> int:
    print(f"{BAD}{msg}")
    return code


def build_conf(args: argparse.Namespace) -> dict[str, str]:
    """构造 SparkConf。键名必须与 Spark / Iceberg 官方一致，否则 Spark 不报错、只是不生效。"""
    return {
        "spark.master": "local[2]",
        "spark.jars": args.jars,
        "spark.driver.memory": "2g",
        "spark.sql.shuffle.partitions": "2",
        "spark.driver.extraJavaOptions": ADD_OPENS,
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.iceberg": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.iceberg.type": "rest",
        "spark.sql.catalog.iceberg.uri": args.nessie,
        "spark.sql.catalog.iceberg.warehouse": "warehouse",
        "spark.sql.catalog.iceberg.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.iceberg.s3.endpoint": args.s3,
        "spark.sql.catalog.iceberg.s3.path-style-access": "true",
        "spark.sql.catalog.iceberg.s3.access-key-id": args.s3_access_key,
        "spark.sql.catalog.iceberg.s3.secret-access-key": args.s3_secret_key,
        "spark.sql.catalog.iceberg.s3.region": "us-east-1",
        "spark.sql.defaultCatalog": "iceberg",
        # 我们一张 spark_catalog 的表都不建（全在 iceberg catalog），但 Spark 起会话时
        # 仍按默认值在**当前目录**建 spark-warehouse/。宿主机上那会往仓根扔目录，
        # 容器里当前目录是只读挂载、直接失败 —— 所以两边都钉到 /tmp。
        "spark.sql.warehouse.dir": "/tmp/spark-warehouse",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Spark 运行时五段探针")
    parser.add_argument("--jars", default=DEFAULT_JARS, help="逗号分隔的 jar 路径")
    parser.add_argument("--nessie", default="http://localhost:19120/iceberg/", help="Iceberg REST uri")
    parser.add_argument("--s3", default="http://localhost:9000", help="S3 endpoint")
    parser.add_argument("--s3-access-key", default=os.environ.get("CONTEXTA_S3_KEY", "minioadmin"))
    parser.add_argument("--s3-secret-key", default=os.environ.get("CONTEXTA_S3_SECRET", "minioadmin"))
    parser.add_argument("--table", default=None, help="要读的表，默认自动挑一个")
    parser.add_argument("--catalog", default="iceberg", help="Iceberg catalog 名")
    parser.add_argument("--no-write", action="store_true", help="跳过第 5 段（建/删 scratch 表）")
    args = parser.parse_args()

    print(f"cwd={os.getcwd()}")
    print(f"nessie={args.nessie}  s3={args.s3}")

    print()
    print("[1/5] 运行栈：java / pyspark")
    java = shutil.which("java")
    if not java:
        return _fail(3, "没有 java（pyspark 的 wheel 只带 jar，不带 JVM）")
    print(f"{OK}java      {java}")

    try:
        import pyspark

        print(f"{OK}pyspark   {pyspark.__version__}  ({pyspark.__file__.rsplit('/', 1)[0]})")
    except Exception as e:  # noqa: BLE001 - 这里就是要什么都接住并报清楚
        return _fail(3, f"import pyspark 失败：{e}")

    print()
    print("[2/5] jar：spark.jars 里的每个文件都得在")
    jars = [p.strip() for p in args.jars.split(",") if p.strip()]
    if not jars:
        return _fail(4, "没有指定 spark.jars —— Iceberg 的 catalog / 扩展都不会被加载")
    missing = [p for p in jars if not Path(p).is_file()]
    for p in jars:
        print(f"{(OK if Path(p).is_file() else BAD)}{p}")
    if missing:
        return _fail(4, f"缺 {len(missing)} 个 jar（宿主机跑 make spark-setup；容器看 /spark-cache 挂载）")

    print()
    print("[3/5] catalog：起 SparkSession 并列表")
    from pyspark.conf import SparkConf
    from pyspark.sql import SparkSession

    spark_conf = SparkConf()
    for k, v in build_conf(args).items():
        spark_conf.set(k, str(v))

    try:
        spark = SparkSession.builder.config(conf=spark_conf).getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
    except Exception as e:  # noqa: BLE001
        return _fail(5, f"SparkSession 起不来：{type(e).__name__}: {e}")

    try:
        namespaces = [r[0] for r in spark.sql(f"SHOW NAMESPACES IN {args.catalog}").collect()]
        print(f"{OK}catalog   {args.catalog} → {namespaces}")
    except Exception as e:  # noqa: BLE001
        return _fail(6, f"连不上 catalog：{type(e).__name__}: {str(e)[:400]}")

    print()
    print("[4/5] 数据：真读一张表（这才走到 S3）")
    target = args.table
    if not target:
        for ns in namespaces:
            rows = spark.sql(f"SHOW TABLES IN {args.catalog}.{ns}").collect()
            if rows:
                target = f"{ns}.{rows[0][1]}"
                break
    if not target:
        print(f"{OK}catalog 是空的 —— 没有表可读，第 4 段跳过（不算失败：通路已通）")
    else:
        try:
            n = spark.sql(f"SELECT COUNT(*) AS n FROM {args.catalog}.{target}").collect()[0][0]
            print(f"{OK}{args.catalog}.{target} → {n} 行")
        except Exception as e:  # noqa: BLE001
            return _fail(7, f"表读不回来（catalog 通了但 S3 没通）：{type(e).__name__}: {str(e)[:400]}")

    # ── 5. 写：读通了不等于写得进去 ────────────────────────────────────────
    # 读走的是 GET + metadata.json，写还要 PUT 数据文件 + 向 Nessie 提交 snapshot。
    # 这两条路径的报错完全不一样（读是 403/UnknownHost，写更像 commit/OVERWRITE 冲突），
    # 而「能跑 Spark 作业」这个判据最后落在写上 —— 只验读会给出虚假的安全感。
    # 写的是 scratch 表 tmp.spark_probe，无论成败都在 finally 里删掉。
    if args.no_write:
        print()
        print("[5/5] 写：跳过（--no-write）")
        spark.stop()
    else:
        print()
        print("[5/5] 写：建 scratch 表 + 提交 snapshot + 删掉")
        scratch = f"{args.catalog}.tmp.spark_probe"
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS tmp")
            spark.sql(f"DROP TABLE IF EXISTS {scratch}")
            spark.sql(f"CREATE TABLE {scratch} (id BIGINT, note STRING) USING iceberg")
            spark.sql(f"INSERT INTO {scratch} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            got = [r[0] for r in spark.sql(f"SELECT id FROM {scratch} ORDER BY id").collect()]
            if got != [1, 2, 3]:
                return _fail(8, f"写进去读回来对不上：{got}")
            print(f"{OK}{scratch} → 3 行（snapshot 已提交）")
        except Exception as e:  # noqa: BLE001
            return _fail(8, f"写不进去（S3 写或 commit 失败）：{type(e).__name__}: {str(e)[:400]}")
        finally:
            try:
                spark.sql(f"DROP TABLE IF EXISTS {scratch}")
                print(f"{OK}{scratch} 已删除")
            except Exception as e:  # noqa: BLE001
                print(f"{BAD}scratch 表没删掉，手动处理：DROP TABLE {scratch}（{e}）")
            spark.stop()

    print()
    print("全过：这个环境能跑 Spark 作业连 Iceberg（读 + 写都验过）。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
