"""把模型包合成为可运行的 SQLMesh 工程（ADR 0014）。

输入：模型仓的 `sqlmesh/`（models/audits/macros/seeds/tests）+ `manifest.yaml`。
平台注入：`config.py`（运行时配置）、`external_models.yaml`（从 catalog 生成）。
模型仓里的 config.py / external_models.yaml / patched 入口 / p0 一律不复制。
"""

from __future__ import annotations

import atexit
import shutil
import tempfile
from pathlib import Path

import yaml

from runtime.sqlmesh.external_models import render_external_models_yaml
from runtime.sqlmesh.spark_env import spark_env_source

EXCLUDE_DIRS = {
    "p0", "logs", "metastore_db", ".cache", ".state", "__pycache__",
}
EXCLUDE_FILES = {
    "config.py", "config.yaml", "external_models.yaml",
    "sqlmesh_patched.py", "sqlmesh_cicd_patched.py", "sqlmesh_spark_compat.py",
    "SPARK_COMPAT.md",
}
_SPARK_ENV_BLOCK = (
    "# __SPARK_ENV_BEGIN__\n"
    'ADD_OPENS = ""\n'
    'DEFAULT_JARS = ""\n'
    "# __SPARK_ENV_END__"
)


def _ignore(_dir: str, names: list[str]) -> set[str]:
    ignored = set()
    for name in names:
        if name in EXCLUDE_DIRS or name in EXCLUDE_FILES or name.endswith(".log"):
            ignored.add(name)
    return ignored


def _render_config_py() -> str:
    template = Path(__file__).with_name("config_template.py").read_text(encoding="utf-8")
    if _SPARK_ENV_BLOCK not in template:
        raise RuntimeError("config_template.py 缺少 __SPARK_ENV__ 标记块")
    return template.replace(_SPARK_ENV_BLOCK, spark_env_source(), 1)


def load_manifest(repo: Path) -> dict:
    path = repo / "manifest.yaml"
    if not path.exists():
        raise FileNotFoundError(f"找不到模型包契约：{path}")
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"manifest.yaml 不是对象：{path}")
    return data


def compose_project(repo: Path, out: Path) -> Path:
    repo = Path(repo).resolve()
    out = Path(out).resolve()
    manifest = load_manifest(repo)
    src = repo / "sqlmesh"
    if not src.is_dir():
        raise FileNotFoundError(f"找不到模型仓 sqlmesh 目录：{src}")
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    shutil.copytree(src, out, dirs_exist_ok=True, ignore=_ignore)
    (out / "config.py").write_text(_render_config_py(), encoding="utf-8")
    inputs = manifest.get("inputs") or []
    (out / "external_models.yaml").write_text(
        render_external_models_yaml(list(inputs)), encoding="utf-8"
    )
    return out


def ensure_project(repo: Path | None = None) -> Path:
    """合成一个一次性运行时工程并返回路径（进程退出时清理）。

    给 verify 脚本 / Dagster asset 这类「同一进程里马上要跑 SQLMesh」的调用方用；
    想保留到磁盘请用 `ctx model compose --out`。
    """
    if repo is None:
        repo = Path(__file__).resolve().parents[3] / "data-model"
    out = Path(tempfile.mkdtemp(prefix="contexta-sqlmesh-"))
    atexit.register(shutil.rmtree, out, ignore_errors=True)
    return compose_project(Path(repo), out)
