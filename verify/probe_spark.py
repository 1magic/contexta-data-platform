"""Spark 网关探针：**这个环境到底能不能跑 Spark 模型**，分五段回答。

为什么需要它：SQLMesh 的 Spark 网关是「起一个本地 py4j gateway 进程当执行器」——
那个进程是个真 JVM，它对 Python 侧一无所知。于是下面几件互相独立的事任何一件坏了，
表现都长得差不多（plan 在某个模型上红），但修法完全不同：

  ① 缺 java / 缺 pyspark      —— 镜像问题，改 Dockerfile
  ② jar 路径不存在            —— 挂载问题，改 compose 的 /spark-cache
  ③ catalog 连不上            —— 地址问题，改 uri（容器里 localhost 是容器自己）
  ④ 表读不回来                —— 凭据 / endpoint 问题（Nessie 会下发 s3.endpoint，
                                 客户端覆盖不掉，宿主机得靠 hosts 文件骗过去）
  ⑤ 写不进去                  —— 写路径比读多两步：PUT 数据文件 + 向 Nessie commit。
                                 读全绿、写失败是可能的，而「能跑模型」这条判据落在写上

所以这个脚本**按这个顺序**逐段验，每段单独报，不是到第一处就抛异常。
判断「配好了没有」不能靠「model 跑完了」—— plan 失败时你分不清是 ① 还是 ④。

配置从 data-model/transforms/config.yaml 读，**并且走 SQLMesh 自己的环境变量合并**
（SQLMESH__GATEWAYS__SPARK__… 会生效）。这一点是刻意的：探针要验的是 SQLMesh 实际
会用的那份配置，不是探针自己拼的一份 —— 自己拼的那份永远是对的，也就永远验不出问题。

第 5 段会建 `tmp.spark_probe` 再删掉（无论成败），不在生产 schema 上留东西。
不想让它写（比如只读巡检）就加 `--no-write`。

退出码（给 make 用，别改成统一 0）：
  0  全过
  3  缺 java 或 pyspark —— 换镜像 / 装依赖，不是配置问题
  4  jar 文件不在 —— 宿主机跑 `make spark-setup`
  5  SparkSession 起不来 —— 看 stderr 里 JVM 的原始报错
  6  catalog 连不上 —— 多半是 uri / Nessie 没起
  7  表读不回来（catalog 通了、S3 不通）—— 凭据或 endpoint
  8  config.yaml 里没有 spark 网关
  9  写不进去（读通了但 commit 失败）—— 写权限 / 元数据锁

用法：
  python data-platform/verify/probe_spark.py                    # 宿主机（读 yaml 里的路径）
  docker compose exec dagster-daemon python /ctx/data-platform/verify/probe_spark.py
                                                                # 容器（compose 的 env 覆盖生效）
  python data-platform/verify/probe_spark.py --table bronze.doc_asset
  python data-platform/verify/probe_spark.py --no-write          # 只读巡检
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TRANSFORMS = ROOT / "data-model" / "transforms"

GATEWAY = "spark"

OK = "  OK   "
BAD = "  FAIL "


def _fail(code: int, msg: str) -> int:
    print(f"{BAD}{msg}")
    return code


def main() -> int:
    parser = argparse.ArgumentParser(description="Spark 网关四段探针")
    parser.add_argument("--gateway", default=GATEWAY, help="网关名（config.yaml 里的键）")
    parser.add_argument("--table", default=None, help="要读的表，默认自动挑一个")
    parser.add_argument("--catalog", default="iceberg", help="Iceberg catalog 名")
    parser.add_argument("--no-write", action="store_true", help="跳过第 5 段（建/删 scratch 表）")
    args = parser.parse_args()

    print(f"探针目标：{TRANSFORMS}  网关={args.gateway}")
    print(f"cwd={os.getcwd()}")

    # ── 0. 读配置（走 SQLMesh 的加载器，环境变量合并才会生效）──────────────
    from sqlmesh.core.config import Config, load_config_from_paths

    cfg = load_config_from_paths(Config, project_paths=[TRANSFORMS / "config.yaml"])
    if args.gateway not in cfg.gateways:
        return _fail(8, f"config.yaml 里没有 '{args.gateway}' 网关（有：{sorted(cfg.gateways)}）")
    gateway = cfg.gateways[args.gateway]
    conf = dict(getattr(gateway.connection, "config", {}) or {})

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
    jars = [p.strip() for p in str(conf.get("spark.jars", "")).split(",") if p.strip()]
    if not jars:
        return _fail(4, "配置里没写 spark.jars —— Iceberg 的 catalog / 扩展都不会被加载")
    missing = [p for p in jars if not Path(p).is_file()]
    for p in jars:
        print(f"{(OK if Path(p).is_file() else BAD)}{p}")
    if missing:
        return _fail(4, f"缺 {len(missing)} 个 jar（宿主机跑 make spark-jars；容器看 /spark-cache 挂载）")

    print()
    print("[3/5] catalog：起 SparkSession 并列表")
    # 镜像 SQLMesh 的做法（connection.py 的 _static_connection_kwargs）：
    # SparkConf 逐项 set，再交给 builder —— 不自己发明参数名，否则验的不是它实际用的那份。
    from pyspark.conf import SparkConf
    from pyspark.sql import SparkSession

    spark_conf = SparkConf()
    for k, v in conf.items():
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
    # 而「容器里能跑模型」这个判据最后落在写上 —— 只验读会给出虚假的安全感。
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
                return _fail(9, f"写进去读回来对不上：{got}")
            print(f"{OK}{scratch} → 3 行（snapshot 已提交）")
        except Exception as e:  # noqa: BLE001
            return _fail(9, f"写不进去（S3 写或 commit 失败）：{type(e).__name__}: {str(e)[:400]}")
        finally:
            try:
                spark.sql(f"DROP TABLE IF EXISTS {scratch}")
                print(f"{OK}{scratch} 已删除")
            except Exception as e:  # noqa: BLE001
                print(f"{BAD}scratch 表没删掉，手动处理：DROP TABLE {scratch}（{e}）")
            spark.stop()

    print()
    print("全过：这个环境能跑 Spark 模型（读 + 写都验过）。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
