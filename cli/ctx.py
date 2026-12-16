"""Contexta 平台 CLI（ADR 0014 阶段 3 第一版）。

目前提供：
  ctx model check   --repo PATH [--strict-layout]
  ctx model compose --repo PATH --out DIR
  ctx model plan    --repo PATH [--env prod|dev] [--apply] [--restate-model M ...] [--out DIR]

不依赖模型仓内部模块；模型仓也不 import 平台内部代码。
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import jsonschema
import yaml

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from cli import profile as profiles  # noqa: E402
from serve import logging_json, tracing  # noqa: E402
from runtime.sqlmesh.compose import compose_project, ensure_project, load_manifest  # noqa: E402

MANIFEST_SCHEMA = PLATFORM / "catalog" / "model-manifest.schema.json"
SQLMESH_WRAPPER = PLATFORM / "runtime" / "sqlmesh" / "sqlmesh_patched.py"

FORBIDDEN_TOP_LEVEL = {".env", ".env.test", ".env.example", ".env.test.example", "mig"}
FORBIDDEN_SQLMESH = {
    "config.py", "config.yaml", "external_models.yaml",
    "sqlmesh_patched.py", "sqlmesh_cicd_patched.py", "sqlmesh_spark_compat.py",
    "SPARK_COMPAT.md", "p0",
}


def _default_repo() -> Path:
    env = os.environ.get("CONTEXTA_MODEL_REPO")
    if env:
        return Path(env).resolve()
    cwd = Path.cwd()
    if (cwd / "manifest.yaml").exists():
        return cwd.resolve()
    return (CTX / "data-model").resolve()


def _model_name_from_path(rel: Path) -> str:
    return ".".join(rel.with_suffix("").parts)


def _model_declared_name(sql_text: str) -> str | None:
    block = re.search(r"MODEL\s*\((.*?)\)\s*;", sql_text, re.S)
    if not block:
        return None
    m = re.search(r"(?m)^\s*name\s+([A-Za-z_][\w.]*)\s*,", block.group(1))
    return m.group(1) if m else None


def _layout_warnings(repo: Path) -> list[str]:
    warnings: list[str] = []
    for name in sorted(FORBIDDEN_TOP_LEVEL):
        if (repo / name).exists():
            warnings.append(f"顶层仍有过渡期文件/目录：{name}")
    sqlmesh = repo / "sqlmesh"
    for name in sorted(FORBIDDEN_SQLMESH):
        if (sqlmesh / name).exists():
            warnings.append(f"sqlmesh/ 仍有运行时文件/目录：{name}")
    return warnings


def model_check(repo: Path, allow_transitional: bool = False) -> int:
    print(f"[ctx model check] repo = {repo}")
    errors: list[str] = []
    try:
        manifest = load_manifest(repo)
    except Exception as exc:  # noqa: BLE001
        print(f"  ✗ 读取 manifest 失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 4
    try:
        schema = json.loads(MANIFEST_SCHEMA.read_text(encoding="utf-8"))
        jsonschema.Draft202012Validator(schema).validate(manifest)
    except Exception as exc:  # noqa: BLE001
        print(f"  ✗ manifest 不符合 MPC v1：{exc}", file=sys.stderr)
        return 4

    outputs = {o["name"]: o for o in manifest.get("outputs", [])}
    for name, out in outputs.items():
        schema_path = repo / out["schema"]
        if not schema_path.exists():
            errors.append(f"输出 {name} 的 schema 文件不存在：{out['schema']}")
            continue
        try:
            spec = yaml.safe_load(schema_path.read_text(encoding="utf-8")) or {}
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{out['schema']}: YAML 解析失败：{exc}")
            continue
        if spec.get("name") != name:
            errors.append(f"{out['schema']}: name={spec.get('name')!r} 与 manifest 输出 {name!r} 不一致")
        cols = spec.get("columns")
        if not isinstance(cols, list) or not cols:
            errors.append(f"{out['schema']}: columns 为空或格式不对")

    declared_models: set[str] = set()
    for m in manifest.get("models", []):
        rel = Path(m["path"])
        path = repo / rel
        if not path.exists():
            errors.append(f"模型文件不存在：{m['path']}")
            continue
        text = path.read_text(encoding="utf-8")
        declared = _model_declared_name(text)
        if not declared:
            errors.append(f"{m['path']}: 没有可解析的 MODEL name")
            continue
        if not rel.as_posix().startswith("sqlmesh/models/"):
            errors.append(f"{m['path']}: 模型应位于 sqlmesh/models/ 下")
        expected = _model_name_from_path(rel.relative_to("sqlmesh/models"))
        if declared != expected:
            errors.append(f"{m['path']}: MODEL name={declared} 与路径推导 {expected} 不一致")
        declared_models.add(declared)

    missing_outputs = sorted(declared_models - set(outputs))
    if missing_outputs:
        errors.append(f"以下模型没有对应 outputs 声明：{missing_outputs}")
    extra_outputs = sorted(set(outputs) - declared_models)
    if extra_outputs:
        errors.append(f"以下 outputs 没有对应模型：{extra_outputs}")

    for t in manifest.get("tests", []):
        if not (repo / t["path"]).exists():
            errors.append(f"测试文件不存在：{t['path']}")
    for j in manifest.get("spark_jobs", []):
        if not (repo / j["path"]).exists():
            errors.append(f"spark_job 文件不存在：{j['path']}")

    warnings = _layout_warnings(repo)
    if warnings:
        if allow_transitional:
            print("  ! 过渡期残留（允许通过）：")
            for w in warnings:
                print(f"    - {w}")
        else:
            errors.extend(f"布局不允许：{w}" for w in warnings)

    if errors:
        print(f"  ✗ 发现 {len(errors)} 个问题：", file=sys.stderr)
        for e in errors:
            print(f"    - {e}", file=sys.stderr)
        return 4
    print(
        f"  ✓ manifest / {len(declared_models)} 模型 / {len(outputs)} 输出 / "
        f"{len(manifest.get('tests', []))} 测试 通过"
    )
    return 0


def model_compose(repo: Path, out: Path) -> int:
    try:
        composed = compose_project(repo, out)
    except Exception as exc:  # noqa: BLE001
        print(f"  ✗ 合成失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 4
    print(f"已合成 SQLMesh 工程：{composed}")
    for name in ("config.py", "external_models.yaml"):
        size = (composed / name).stat().st_size
        print(f"  {name} ({size} bytes)")
    return 0


def model_plan(args: argparse.Namespace) -> int:
    repo = Path(args.repo).resolve()
    tmp: Path | None = None
    if args.out:
        project = Path(args.out).resolve()
    else:
        tmp = Path(tempfile.mkdtemp(prefix="contexta-sqlmesh-"))
        project = tmp
    try:
        try:
            compose_project(repo, project)
        except Exception as exc:  # noqa: BLE001
            print(f"  ✗ 合成工程失败：{type(exc).__name__}: {exc}", file=sys.stderr)
            return 4
        cmd = [sys.executable, str(SQLMESH_WRAPPER), "plan", args.env, "--no-prompts"]
        if args.apply:
            cmd.append("--auto-apply")
        for model in args.restate_model or []:
            cmd += ["--restate-model", model]
        if args.skip_backfill:
            cmd.append("--skip-backfill")
        print(f"[ctx model plan] env={args.env} apply={args.apply} project={project}")
        proc = subprocess.run(cmd, cwd=str(project))
        return proc.returncode
    finally:
        if tmp is not None and not args.keep:
            shutil.rmtree(tmp, ignore_errors=True)


def model_test(repo: Path, only: list[str] | None = None) -> int:
    repo = repo.resolve()
    tests_dir = repo / "tests" / "model"
    if not tests_dir.is_dir():
        print(f"  ✗ 找不到模型测试目录：{tests_dir}", file=sys.stderr)
        return 4
    scripts = sorted(p for p in tests_dir.glob("*.py") if not p.name.startswith("_"))
    if only:
        wanted = set(only)
        scripts = [p for p in scripts if p.stem in wanted or p.name in wanted]
    if not scripts:
        print("  ✗ 没有匹配的模型测试脚本", file=sys.stderr)
        return 4
    project = ensure_project(repo)
    env = os.environ.copy()
    env["CONTEXTA_SQLMESH_PROJECT"] = str(project)
    failed: list[str] = []
    for script in scripts:
        print(f"── {script.name}")
        proc = subprocess.run([sys.executable, str(script)], cwd=str(repo), env=env)
        if proc.returncode != 0:
            failed.append(f"{script.name}({proc.returncode})")
    if failed:
        print(f"模型测试失败：{', '.join(failed)}", file=sys.stderr)
        return 4
    print(f"模型测试全部通过（{len(scripts)} 个脚本）")
    return 0


_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1", "host.docker.internal"}


def _is_shared_lakehouse() -> bool:
    flag = os.environ.get("CONTEXTA_SHARED_LAKEHOUSE")
    if flag is not None and flag.strip() != "":
        return flag.strip().lower() in {"1", "true", "yes", "on"}
    uri = os.environ.get("CONTEXTA_CATALOG_URI", "")
    host = urlparse(uri).hostname
    if not host:
        return False
    return host not in _LOCAL_HOSTS


def _dev_write_guard(action: str) -> int:
    if not _is_shared_lakehouse():
        return 0
    print(
        f"[ctx dev {action}] 拒绝写入：当前连接的是共享湖仓"
        "（CONTEXTA_SHARED_LAKEHOUSE=1 或非本地 CONTEXTA_CATALOG_URI）。",
        file=sys.stderr,
    )
    print(
        "  ADR 0014 D7：共享测试湖仓 raw/bronze 对开发者只读；"
        "本地 ingest/parse 只能写本地栈 / 沙箱。",
        file=sys.stderr,
    )
    print(
        "  请切换到本地栈 profile（CONTEXTA_CATALOG_URI 指向 localhost），"
        "共享 raw 的测试数据由平台 CI 统一灌入。",
        file=sys.stderr,
    )
    return 5


def dev_ingest(args: argparse.Namespace) -> int:
    refused = _dev_write_guard("ingest")
    if refused:
        return refused
    cmd = [sys.executable, "-m", "ingest.run", "--source", args.source]
    if args.batch:
        cmd += ["--batch-id", args.batch]
    if args.full:
        cmd.append("--ignore-cursor")
    print(f"[ctx dev ingest] {' '.join(cmd)}（cwd={PLATFORM}）")
    return subprocess.call(cmd, cwd=str(PLATFORM))


def dev_parse(args: argparse.Namespace) -> int:
    refused = _dev_write_guard("parse")
    if refused:
        return refused
    cmd = [sys.executable, "-m", "parse.run"]
    print(f"[ctx dev parse] {' '.join(cmd)}（cwd={PLATFORM}）")
    return subprocess.call(cmd, cwd=str(PLATFORM))


def _state_dir() -> Path:
    env = os.environ.get("CONTEXTA_STATE_DIR")
    if env:
        return Path(env)
    if (PLATFORM / "infra").is_dir():
        return PLATFORM / ".dagster"
    return Path.home() / ".local" / "state" / "contexta"


def _deployments_file() -> Path:
    default = _state_dir() / "deployments.jsonl"
    path = Path(os.environ.get("CONTEXTA_DEPLOY_LOG", default))
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def _pg_connect():
    import psycopg

    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta"),
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
        autocommit=True,
    )


def _jsonl_records() -> list[dict]:
    path = _deployments_file()
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


def _deployment_records() -> list[dict]:
    try:
        with _pg_connect() as conn:
            rows = conn.execute(
                "SELECT deployment_id, environment, model_sha, status FROM "
                "ops.model_deployment ORDER BY created_at"
            ).fetchall()
        return [
            {
                "deployment_id": r[0],
                "environment": r[1],
                "model_sha": r[2],
                "status": r[3],
            }
            for r in rows
        ]
    except Exception:  # noqa: BLE001 —— 账本不可用时退回本地 JSONL
        return _jsonl_records()


def _git_value(repo: Path, *args: str) -> str | None:
    proc = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


@contextmanager
def _deploy_lock():
    lock_dir = _state_dir()
    lock_dir.mkdir(parents=True, exist_ok=True)
    lock_path = lock_dir / "deploy.lock"
    timeout = float(os.environ.get("CONTEXTA_DEPLOY_LOCK_TIMEOUT", "120"))
    deadline = time.monotonic() + timeout
    fh = lock_path.open("a+", encoding="utf-8")
    try:
        while True:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    fh.seek(0)
                    holder = fh.read().strip()
                    raise TimeoutError(f"等待部署锁超时（{timeout}s）；持有者：{holder or '未知'}")
                time.sleep(1)
        fh.seek(0)
        fh.truncate()
        fh.write(json.dumps({
            "pid": os.getpid(),
            "started_at": datetime.now(timezone.utc).isoformat(),
            "env": os.environ.get("CONTEXTA_DEPLOY_ENV", "?"),
        }))
        fh.flush()
        yield
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()


def _record_deployment(record: dict) -> str:
    record.setdefault("deployment_id", "dep_" + uuid.uuid4().hex[:16])
    try:
        with _pg_connect() as conn:
            conn.execute(
                """INSERT INTO ops.model_deployment (
                       deployment_id, environment, model_repo, model_ref, model_sha,
                       manifest_schema_version, runtime_image_digest, plan_digest,
                       plan_only, status, exit_code, operator, approved, override_reason
                   ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (
                    record["deployment_id"],
                    record["environment"],
                    record.get("repo", ""),
                    record.get("model_ref", ""),
                    record["model_sha"],
                    record.get("manifest_schema_version") or 1,
                    record.get("runtime_image_digest", "local"),
                    record.get("plan_digest", ""),
                    bool(record.get("plan_only", False)),
                    record.get("status", "failed"),
                    int(record.get("exit_code", 1)),
                    record.get("operator", "unknown"),
                    bool(record.get("approved", False)),
                    record.get("override_reason") or None,
                ),
            )
        return "pg"
    except Exception as exc:  # noqa: BLE001
        print(
            f"  ! 部署账本写 PG 失败（{type(exc).__name__}: {exc}），回退 JSONL：{_deployments_file()}",
            file=sys.stderr,
        )
        path = _deployments_file()
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        return "jsonl"


def deploy(args: argparse.Namespace) -> int:
    repo = args.repo.resolve()
    env_name = args.environment
    ref = args.model_ref or "main"
    sha = _git_value(repo, "rev-parse", f"{ref}^{{commit}}")
    if not sha:
        print(f"  ✗ 无法解析模型仓引用：{ref}", file=sys.stderr)
        return 4
    manifest = load_manifest(repo)
    operator = os.environ.get("CONTEXTA_DEPLOY_OPERATOR") or _git_value(repo, "config", "user.name") or "unknown"
    approved = bool(args.approved) or os.environ.get("CONTEXTA_DEPLOY_APPROVED") == "1"

    if env_name == "prod":
        if not approved:
            print("  ✗ 生产部署需要审批：传 --approved 或设置 CONTEXTA_DEPLOY_APPROVED=1", file=sys.stderr)
            return 4
        has_test = any(
            r.get("environment") == "test" and r.get("model_sha") == sha and r.get("status") == "ok"
            for r in _deployment_records()
        )
        if not has_test and not args.override_reason:
            print(f"  ✗ SHA {sha[:12]} 没有成功的 test 记录；紧急发布请传 --override-reason", file=sys.stderr)
            return 4
    elif env_name != "test":
        print(f"  ✗ 未知部署环境：{env_name}（只支持 test / prod）", file=sys.stderr)
        return 4

    os.environ["CONTEXTA_DEPLOY_ENV"] = env_name
    tracing.setup()
    trace_id = uuid.uuid4().hex[:16]
    logging_json.log_event(
        "deploy.started",
        service="contexta-cli",
        component="deploy",
        env=env_name,
        model_ref=ref,
        model_sha=sha,
        approved=approved,
        override=bool(args.override_reason),
        trace_id=trace_id,
    )
    project = None
    record: dict = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "environment": env_name,
        "repo": repo.name,
        "model_ref": ref,
        "model_sha": sha,
        "manifest_schema_version": manifest.get("schema_version"),
        "runtime_image_digest": os.environ.get("CONTEXTA_RUNTIME_IMAGE_DIGEST", "local"),
        "operator": operator,
        "approved": approved,
        "override_reason": args.override_reason,
    }
    try:
        with _deploy_lock():
            tmp = Path(tempfile.mkdtemp(prefix="contexta-deploy-"))
            project = tmp
            compose_project(repo, project)
            cmd = [
                sys.executable,
                str(SQLMESH_WRAPPER),
                "plan",
                env_name,
                "--no-prompts",
            ]
            if not args.plan_only:
                cmd.append("--auto-apply")
            if env_name != "prod":
                # 首次创建 test 环境时项目文件与 prod 一致（没有 diff），SQLMesh 会拒绝；
                # --include-unmodified 让环境能从 prod 基线建出来。
                cmd.append("--include-unmodified")
            for model in args.restate_model or []:
                cmd += ["--restate-model", model]
            print(f"[ctx deploy {env_name}] sha={sha[:12]} project={project}")
            with tracing.span("deploy.plan", **{
                tracing.TRACE_ID_ATTR: trace_id,
                "deploy.env": env_name,
                "model.sha": sha,
                "model.ref": ref,
                "deploy.plan_only": bool(args.plan_only),
            }):
                proc = subprocess.run(cmd, cwd=str(project), capture_output=True, text=True)
            output = (proc.stdout or "") + (proc.stderr or "")
            print(output[-4000:])
            record["plan_digest"] = hashlib.sha256(output.encode("utf-8")).hexdigest()
            record["plan_only"] = bool(args.plan_only)
            record["status"] = "ok" if proc.returncode == 0 else "failed"
            record["exit_code"] = proc.returncode
            ledger = _record_deployment(record)
            logging_json.log_event(
                "deploy.completed" if proc.returncode == 0 else "deploy.failed",
                service="contexta-cli",
                component="deploy",
                env=env_name,
                model_ref=ref,
                model_sha=sha,
                exit_code=proc.returncode,
                deployment_id=record["deployment_id"],
                ledger=ledger,
                plan_digest=record["plan_digest"][:16],
                trace_id=trace_id,
            )
            if proc.returncode != 0:
                print(f"  ✗ 部署失败（退出码 {proc.returncode}）", file=sys.stderr)
            elif ledger == "pg":
                print(f"  ✓ 部署完成（审计记录已写入 ops.model_deployment：{record['deployment_id']}）")
            else:
                print(f"  ✓ 部署完成（审计记录已写入 {_deployments_file()}：{record['deployment_id']}）")
            return proc.returncode
    except TimeoutError as exc:
        print(f"  ✗ {exc}", file=sys.stderr)
        return 2
    finally:
        if project is not None:
            shutil.rmtree(project, ignore_errors=True)


def cmd_profile(args: argparse.Namespace) -> int:
    action = args.profile_command
    if action == "set":
        try:
            profiles.set_profile(args.name, args.pairs, use=args.use)
        except ValueError as exc:
            print(f"  ✗ {exc}", file=sys.stderr)
            return 4
        print(f"已保存 profile：{args.name}{'（设为 active）' if args.use else ''}")
        return 0
    if action == "use":
        try:
            profiles.use_profile(args.name)
        except KeyError as exc:
            print(f"  ✗ {exc}", file=sys.stderr)
            return 4
        print(f"当前 profile：{args.name}")
        return 0
    if action == "list":
        data = profiles.load_data()
        if not data["profiles"]:
            print("（没有 profile）")
        for name in sorted(data["profiles"]):
            mark = "*" if name == data["active"] else " "
            print(f"{mark} {name}")
        return 0
    if action == "show":
        data = profiles.load_data()
        name = args.name or data["active"]
        if not name or name not in data["profiles"]:
            print("  ✗ 没有可显示的 profile", file=sys.stderr)
            return 4
        env = profiles.resolved_env(data["profiles"][name])
        print(f"profile: {name}{' (active)' if name == data['active'] else ''}")
        for key in sorted(data["profiles"][name].get("env", {})):
            print(f"  {key}={profiles.mask(key, env.get(key, '<未解析>'))}")
        return 0
    return 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ctx", description="Contexta 平台 CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    model = sub.add_parser("model", help="模型包校验 / 合成 / plan")
    msub = model.add_subparsers(dest="model_command", required=True)

    p_check = msub.add_parser("check", help="校验 manifest / 模型 / 输出 schema / 布局")
    p_check.add_argument("--repo", type=Path, default=_default_repo())
    p_check.add_argument("--allow-transitional", action="store_true", help="允许过渡期残留文件（迁移用）")
    p_check.set_defaults(func=lambda a: model_check(a.repo, a.allow_transitional))

    p_compose = msub.add_parser("compose", help="把模型包合成为临时 SQLMesh 工程")
    p_compose.add_argument("--repo", type=Path, default=_default_repo())
    p_compose.add_argument("--out", type=Path, required=True)
    p_compose.set_defaults(func=lambda a: model_compose(a.repo, a.out))

    p_test = msub.add_parser("test", help="合成工程并运行模型行为测试脚本")
    p_test.add_argument("--repo", type=Path, default=_default_repo())
    p_test.add_argument("--only", action="append", default=[], help="只跑指定脚本名（可重复）")
    p_test.set_defaults(func=lambda a: model_test(a.repo, a.only))

    p_plan = msub.add_parser("plan", help="合成工程并对 SQLMesh 执行 plan")
    p_plan.add_argument("--repo", type=Path, default=_default_repo())
    p_plan.add_argument("--env", default="prod", help="SQLMesh 环境名（prod / dev 等）")
    p_plan.add_argument("--apply", action="store_true", help="追加 --auto-apply")
    p_plan.add_argument("--restate-model", action="append", default=[], metavar="MODEL")
    p_plan.add_argument("--skip-backfill", action="store_true")
    p_plan.add_argument("--out", type=Path, default=None, help="保留合成工程到此目录")
    p_plan.add_argument("--keep", action="store_true", help="保留临时合成工程")
    p_plan.set_defaults(func=model_plan)

    prof = sub.add_parser("profile", help="用户级连接 profile")
    psub = prof.add_subparsers(dest="profile_command", required=True)
    p_set = psub.add_parser("set", help="设置 profile：KEY=VALUE ...")
    p_set.add_argument("name")
    p_set.add_argument("pairs", nargs="+", metavar="KEY=VALUE")
    p_set.add_argument("--use", action="store_true")
    p_set.set_defaults(func=cmd_profile)
    p_use = psub.add_parser("use", help="切换 active profile")
    p_use.add_argument("name")
    p_use.set_defaults(func=cmd_profile)
    p_show = psub.add_parser("show", help="查看 profile（敏感值打码）")
    p_show.add_argument("name", nargs="?")
    p_show.set_defaults(func=cmd_profile)
    p_list = psub.add_parser("list", help="列出 profile")
    p_list.set_defaults(func=cmd_profile)

    dev = sub.add_parser("dev", help="本地数据链路（接入 / 解析）")
    dsub = dev.add_subparsers(dest="dev_command", required=True)
    p_ing = dsub.add_parser("ingest", help="跑一次接入（共享湖仓拒绝写；只写本地栈）")
    p_ing.add_argument("--source", default="seed_s3_apac")
    p_ing.add_argument("--batch", default="")
    p_ing.add_argument("--full", action="store_true")
    p_ing.set_defaults(func=dev_ingest)
    p_parse = dsub.add_parser("parse", help="解析正文并重切（共享湖仓拒绝写；只写本地栈）")
    p_parse.set_defaults(func=dev_parse)

    dep = sub.add_parser("deploy", help="发布模型到 test / prod（含审计记录）")
    dep.add_argument("environment", choices=["test", "prod"])
    dep.add_argument("--repo", type=Path, default=_default_repo())
    dep.add_argument("--model-ref", default="main", help="模型仓 git 引用（回滚时给历史 SHA）")
    dep.add_argument("--plan-only", action="store_true", help="只出计划，不 apply")
    dep.add_argument("--approved", action="store_true", help="生产审批显式标记")
    dep.add_argument("--override-reason", default="", help="跳过 test 成功记录的紧急理由（需审批）")
    dep.add_argument("--restate-model", action="append", default=[])
    dep.set_defaults(func=deploy)

    args = parser.parse_args(argv)
    profiles.apply_active_env()
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
