"""Spark 作业提交层：local（默认）或 k8s。

作业本身只关心「有一个 SparkSession、SQL、写表」：
  · local：`python -m mig.<job>` 起本地 JVM，和现在完全一样；
  · k8s：`spark-submit --master k8s://... --deploy-mode client`，
    executor 由 k8s 按 dynamicAllocation 弹性伸缩。

为什么 k8s 先做 client 模式：
  · driver 在调用方（Dagster 容器 / 本机），`--json-out` 仍写本地，
    Dagster asset 读文件的逻辑不用改；
  · executor 是 k8s pod，0..N 弹性，shuffle tracking 不需要 external shuffle service；
  · 代价是 driver 不独立成 pod。要 driver 隔离，下一步用 cluster 模式/Spark Operator，
    并把结果写 S3（本地 `--json-out` 在那种模式下读不到）。

环境变量（除 IMAGE 外全部可选）：
  CONTEXTA_SPARK_SUBMIT_MODE       local | k8s（默认 local）
  CONTEXTA_SPARK_IMAGE             executor 镜像（k8s 必填）
  CONTEXTA_SPARK_K8S_MASTER        默认 k8s://https://kubernetes.default.svc
  CONTEXTA_SPARK_NAMESPACE         默认 default
  CONTEXTA_SPARK_SERVICE_ACCOUNT   默认 contexta-spark
  CONTEXTA_SPARK_IMAGE_PULL_POLICY 默认 IfNotPresent
  CONTEXTA_SPARK_DRIVER_MEMORY     默认 2g
  CONTEXTA_SPARK_DRIVER_HOST       默认自动探测（pod IP）
  CONTEXTA_SPARK_DYNAMIC_ENABLED   默认 true
  CONTEXTA_SPARK_DYNAMIC_MIN/MAX/INITIAL 默认 0/8/1
  CONTEXTA_SPARK_EXECUTOR_INSTANCES 动态分配关闭时的固定副本数，默认 2
  CONTEXTA_SPARK_EXECUTOR_CORES/MEMORY/MEMORY_OVERHEAD 默认 1/2g/512m
"""

from __future__ import annotations

import argparse
import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path
from typing import Sequence

from runtime.spark.session import ADD_OPENS

DEFAULT_K8S_MASTER = "k8s://https://kubernetes.default.svc"


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} 必须是整数，收到 {raw!r}") from exc


def _spark_submit() -> str:
    """优先用当前解释器里的 pyspark，别去 PATH 捞另一个版本。"""
    import pyspark

    candidate = Path(pyspark.__file__).resolve().parent / "bin" / "spark-submit"
    if candidate.exists():
        return str(candidate)
    found = shutil.which("spark-submit")
    if found:
        return found
    raise RuntimeError("找不到 spark-submit：当前环境没有可用的 pyspark")


def _driver_host() -> str | None:
    """client 模式下 executor 要能连回 driver。显式配置优先，否则用 pod IP。"""
    explicit = os.environ.get("CONTEXTA_SPARK_DRIVER_HOST", "").strip()
    if explicit:
        return explicit
    try:
        host = socket.gethostbyname(socket.gethostname())
    except OSError:
        return None
    if host.startswith("127.") or host == "0.0.0.0":
        return None
    return host


def build_command(
    module: str,
    args: Sequence[str],
    *,
    repo_root: Path,
    app_name: str | None = None,
) -> tuple[list[str], dict[str, str]]:
    """返回 (命令, 环境变量)。两条路径都只做「怎么提交」，不碰作业逻辑。

    module 是模型仓里的作业模块（如 spark.clean_doc_asset）；session / 表 ensure /
    参数解析由平台 `runtime.spark.job_runner` 注入并执行。
    """
    platform = Path(__file__).resolve().parents[2]
    mode = os.environ.get("CONTEXTA_SPARK_SUBMIT_MODE", "local").strip().lower()
    env = os.environ.copy()
    env["CONTEXTA_SPARK_SUBMIT_MODE"] = mode
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(platform), str(repo_root), env.get("PYTHONPATH")) if part
    )
    runner_args = ["--repo", str(repo_root), "--job", module, *args]

    if mode == "local":
        return [sys.executable, "-m", "runtime.spark.job_runner", *runner_args], env
    if mode != "k8s":
        raise ValueError(
            f"CONTEXTA_SPARK_SUBMIT_MODE 只支持 local|k8s，收到 {mode!r}"
        )

    image = os.environ.get("CONTEXTA_SPARK_IMAGE", "").strip()
    if not image:
        raise RuntimeError(
            "k8s 模式必须设 CONTEXTA_SPARK_IMAGE（executor 镜像，见 infra/SPARK_K8S.md）"
        )
    job_file = platform / "runtime" / "spark" / "job_runner.py"
    if not job_file.exists():
        raise FileNotFoundError(f"作业运行器不存在：{job_file}")

    name = app_name or "contexta-" + module.replace(".", "-")
    master = os.environ.get("CONTEXTA_SPARK_K8S_MASTER", DEFAULT_K8S_MASTER)
    namespace = os.environ.get("CONTEXTA_SPARK_NAMESPACE", "default")
    service_account = os.environ.get("CONTEXTA_SPARK_SERVICE_ACCOUNT", "contexta-spark")
    pull_policy = os.environ.get("CONTEXTA_SPARK_IMAGE_PULL_POLICY", "IfNotPresent")
    driver_memory = os.environ.get("CONTEXTA_SPARK_DRIVER_MEMORY", "2g")
    dynamic = (
        os.environ.get("CONTEXTA_SPARK_DYNAMIC_ENABLED", "true").strip().lower()
        != "false"
    )

    conf = [
        f"spark.kubernetes.container.image={image}",
        f"spark.kubernetes.container.image.pullPolicy={pull_policy}",
        f"spark.kubernetes.namespace={namespace}",
        f"spark.kubernetes.authenticate.driver.serviceAccountName={service_account}",
        f"spark.kubernetes.authenticate.executor.serviceAccountName={service_account}",
        "spark.kubernetes.submission.waitAppCompletion=true",
        f"spark.kubernetes.executor.podNamePrefix={name}",
        f"spark.driver.memory={driver_memory}",
        f"spark.driver.extraJavaOptions={ADD_OPENS}",
        f"spark.executor.extraJavaOptions={ADD_OPENS}",
        "spark.driver.bindAddress=0.0.0.0",
    ]
    if dynamic:
        conf.extend(
            [
                "spark.dynamicAllocation.enabled=true",
                "spark.dynamicAllocation.shuffleTracking.enabled=true",
                f"spark.dynamicAllocation.minExecutors={_env_int('CONTEXTA_SPARK_DYNAMIC_MIN', 0)}",
                f"spark.dynamicAllocation.maxExecutors={_env_int('CONTEXTA_SPARK_DYNAMIC_MAX', 8)}",
                f"spark.dynamicAllocation.initialExecutors={_env_int('CONTEXTA_SPARK_DYNAMIC_INITIAL', 1)}",
            ]
        )
    else:
        conf.append(
            f"spark.executor.instances={_env_int('CONTEXTA_SPARK_EXECUTOR_INSTANCES', 2)}"
        )
    conf.extend(
        [
            f"spark.executor.cores={_env_int('CONTEXTA_SPARK_EXECUTOR_CORES', 1)}",
            f"spark.executor.memory={os.environ.get('CONTEXTA_SPARK_EXECUTOR_MEMORY', '2g')}",
            f"spark.executor.memoryOverhead={os.environ.get('CONTEXTA_SPARK_EXECUTOR_MEMORY_OVERHEAD', '512m')}",
        ]
    )
    driver_host = _driver_host()
    if driver_host:
        conf.append(f"spark.driver.host={driver_host}")

    cmd = [_spark_submit(), "--master", master, "--deploy-mode", "client", "--name", name]
    for item in conf:
        cmd.extend(["--conf", item])
    cmd.extend([str(job_file), *runner_args])
    return cmd, env


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="提交一个 mig Spark 作业（local / k8s client）"
    )
    ap.add_argument("module", help="例如 spark.clean_doc_asset")
    ap.add_argument(
        "args", nargs=argparse.REMAINDER, help="原样传给作业的参数，例如 --json-out /tmp/x.json"
    )
    ns = ap.parse_args(argv)
    repo_root = Path(os.environ.get("CONTEXTA_MODEL_REPO", Path(__file__).resolve().parents[3] / "data-model"))
    cmd, env = build_command(ns.module, ns.args, repo_root=repo_root)
    print("提交：" + " ".join(cmd), flush=True)
    return subprocess.call(cmd, cwd=str(repo_root), env=env)


if __name__ == "__main__":
    sys.exit(main())
