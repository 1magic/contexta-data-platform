from pathlib import Path
import sys

from runtime.spark import submit

PLATFORM = Path(__file__).resolve().parents[1]
REPO = Path("/tmp/model-repo")
RUNNER = PLATFORM / "runtime" / "spark" / "job_runner.py"
JOB = "spark.clean_doc_asset"
ARGS = ["--json-out", "/tmp/x.json"]
RUNNER_ARGS = ["--repo", str(REPO), "--job", JOB, *ARGS]


def test_local_command(monkeypatch):
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "local")
    cmd, env = submit.build_command(JOB, ARGS, repo_root=REPO)
    assert cmd[:3] == [sys.executable, "-m", "runtime.spark.job_runner"]
    assert cmd[3:] == RUNNER_ARGS
    assert env["CONTEXTA_SPARK_SUBMIT_MODE"] == "local"
    assert str(REPO) in env["PYTHONPATH"]
    assert str(PLATFORM) in env["PYTHONPATH"]


def test_k8s_command(monkeypatch):
    monkeypatch.setattr(submit, "_spark_submit", lambda: "spark-submit")
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "k8s")
    monkeypatch.setenv("CONTEXTA_SPARK_IMAGE", "registry.local/contexta/spark:3.5.10")
    monkeypatch.setenv(
        "CONTEXTA_SPARK_K8S_MASTER", "k8s://https://kubernetes.default.svc"
    )
    monkeypatch.setenv("CONTEXTA_SPARK_NAMESPACE", "contexta")
    monkeypatch.setenv("CONTEXTA_SPARK_SERVICE_ACCOUNT", "contexta-spark")
    monkeypatch.setenv("CONTEXTA_SPARK_DRIVER_HOST", "10.0.0.10")
    monkeypatch.setenv("CONTEXTA_SPARK_DYNAMIC_MAX", "4")

    cmd, env = submit.build_command(JOB, ARGS, repo_root=REPO)
    joined = " ".join(cmd)
    assert cmd[0] == "spark-submit"
    assert "--master" in cmd and "k8s://https://kubernetes.default.svc" in cmd
    assert "--deploy-mode" in cmd and "client" in cmd
    assert "spark.kubernetes.container.image=registry.local/contexta/spark:3.5.10" in joined
    assert "spark.kubernetes.namespace=contexta" in joined
    assert "spark.kubernetes.authenticate.executor.serviceAccountName=contexta-spark" in joined
    assert "spark.dynamicAllocation.enabled=true" in joined
    assert "spark.dynamicAllocation.shuffleTracking.enabled=true" in joined
    assert "spark.dynamicAllocation.maxExecutors=4" in joined
    assert "spark.driver.host=10.0.0.10" in joined
    assert cmd[-(len(RUNNER_ARGS) + 1):] == [str(RUNNER), *RUNNER_ARGS]
    assert "S3_SECRET_KEY" not in joined
    assert env["CONTEXTA_SPARK_SUBMIT_MODE"] == "k8s"


def test_k8s_requires_image(monkeypatch):
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "k8s")
    monkeypatch.delenv("CONTEXTA_SPARK_IMAGE", raising=False)
    try:
        submit.build_command(JOB, [], repo_root=REPO)
    except RuntimeError as exc:
        assert "CONTEXTA_SPARK_IMAGE" in str(exc)
    else:
        raise AssertionError("k8s 模式缺镜像应该直接报错")


def test_unknown_mode(monkeypatch):
    monkeypatch.setenv("CONTEXTA_SPARK_SUBMIT_MODE", "yarn")
    try:
        submit.build_command(JOB, [], repo_root=REPO)
    except ValueError as exc:
        assert "local|k8s" in str(exc)
    else:
        raise AssertionError("未知模式应该被拒绝")
