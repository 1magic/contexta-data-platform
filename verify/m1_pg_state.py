"""DoD：PG 侧「结构归平台、数据归生产者」是不是真的成立。

这句话如果只是写在文档里，三天后就会被绕过（有人图省事用超级用户写游标）。
所以要机器可判，判四件事：

  ① 结构在        ops / gov / idx 三个 schema，三张运行记录表，列齐全
  ② 迁移可重跑    再跑一次 migrate，已应用数不变（幂等）；checksum 是模板口径、不含密码
  ③ 生产者写得进  受限角色能写 ops.ingest_state / ops.run_evidence / gov.contract_violation
  ④ 越界写不进    受限角色不能 DDL、不能 DELETE、看不见 mig 记账表

③④ 是重点。只验 ③ 等于没验：一个给多了权限的角色，③ 也照样全绿。

退出码：
  0  全过
  3  连不上 PG
  4  结构不符
  5  权限边界不符（给多了或给少了）
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
from pathlib import Path

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
ROOT = PLATFORM.parent
MIGRATE = PLATFORM / "infra" / "migrate.py"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def conn(user: str, password: str) -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=user,
        password=password,
        dbname=os.environ.get("PG_DATABASE", "contexta"),
        autocommit=True,
    )


def denied(c: psycopg.Connection, sql: str) -> tuple[bool, str]:
    """执行一条「必须失败」的语句。返回 (是否被拒, 错误摘要)。"""
    try:
        c.execute(sql)
        return False, "居然成功了"
    except psycopg.Error as e:
        msg = str(e).strip().splitlines()[0]
        return ("permission denied" in msg.lower() or "must be owner" in msg.lower()), msg


def allowed(c: psycopg.Connection, sql: str) -> tuple[bool, str]:
    try:
        c.execute(sql)
        return True, ""
    except psycopg.Error as e:
        return False, str(e).strip().splitlines()[0]


def rejects(c: psycopg.Connection, sql: str, expect: str) -> tuple[bool, str]:
    """执行一条「必须被约束拒绝」的语句。返回 (是否符合预期, 错误摘要)。

    跟 denied() 分开：denied 认的是权限错误（permission denied / must be owner），
    这里认的是约束错误（violates check constraint）。混在一起会把「约束坏了」
    当成「权限没问题」放过。
    """
    try:
        c.execute(sql)
        return False, "居然写进去了（约束没生效？）"
    except psycopg.Error as e:
        msg = str(e).strip().splitlines()[0]
        return (expect in msg.lower()), msg


EXPECTED_TABLES = {
    ("ops", "ingest_state"): {
        "source_id", "partition_key", "cursor_updated_at", "cursor_id", "cursor_token",
        "last_batch_id", "last_snapshot_id", "last_success_at",
        "consecutive_failures", "updated_at",
        "last_ref", "last_commit_hash",
    },
    ("ops", "run_evidence"): {
        "run_id", "source_id", "batch_id", "stage", "status",
        "rows_read", "rows_landed", "rows_rejected", "snapshot_id",
        "started_at", "finished_at", "detail",
        "nessie_ref", "nessie_commit_hash",
    },
    ("gov", "contract_violation"): {
        "id", "occurred_at", "source_id", "batch_id", "asset_ref",
        "contract", "failed_field", "severity", "payload",
    },
    ("ops", "cdc_producer_state"): {
        "source_id", "log_file", "log_pos", "snapshot_done", "updated_at",
    },
}


def main() -> int:
    admin_user = os.environ.get("PG_USER", "contexta")
    admin_pwd = os.environ.get("PG_PASSWORD", "contexta_dev")
    model_user = os.environ.get("MODEL_DB_USER", "contexta_model")
    model_pwd = os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev")

    try:
        admin = conn(admin_user, admin_pwd)
    except psycopg.OperationalError as e:
        print(f"[FATAL] 连不上 PG：{str(e).strip()}")
        print("        先 `make up`，再看 `make health`。")
        return 3

    # ---------- ① 结构 ----------
    print("① 结构与迁移状态")
    schemas = {
        r[0] for r in admin.execute(
            "SELECT nspname FROM pg_namespace WHERE nspname IN ('ops','gov','idx')"
        ).fetchall()
    }
    check("ops / gov / idx 三个 schema 都在", schemas == {"ops", "gov", "idx"}, str(sorted(schemas)))
    check("idx schema 已建（P1 前是空的，但有名字）", "idx" in schemas)

    for (schema, table), want_cols in EXPECTED_TABLES.items():
        rows = admin.execute(
            """SELECT column_name FROM information_schema.columns
               WHERE table_schema = %s AND table_name = %s""",
            (schema, table),
        ).fetchall()
        got = {r[0] for r in rows}
        if not got:
            check(f"{schema}.{table} 存在", False, "表不存在，先跑 make migrate")
            continue
        missing = sorted(want_cols - got)
        check(f"{schema}.{table} 列齐全", not missing, f"缺 {missing}" if missing else f"{len(got)} 列")

    # 锚点列光「在」没用，约束得真拦得住 —— 否则「记了锚点」跟没记一样。
    ok, err = rejects(
        admin,
        "INSERT INTO ops.ingest_state (source_id, last_commit_hash) VALUES ('verify-bad-hash', 'abc')",
        "check constraint",
    )
    check("坏 commit hash 写不进（64 位 hex 约束）", ok, err)

    ok, err = rejects(
        admin,
        "INSERT INTO ops.run_evidence (run_id, source_id, batch_id, stage, status, started_at, nessie_ref)"
        " VALUES ('verify-bad-ref', 'verify-bad-ref', 'b', 'land', 'started', now(), '9digit_first')",
        "check constraint",
    )
    check("坏引用名写不进（必须字母开头）", ok, err)

    # 管理员兜底清理：约束真的坏了的时候，上面那两句会写进去，别留下来恶心下一次。
    admin.execute("DELETE FROM ops.ingest_state WHERE source_id IN ('verify-bad-hash')")
    admin.execute("DELETE FROM ops.run_evidence WHERE source_id = 'verify-bad-ref'")
    print()

    # ---------- ② 迁移幂等 + checksum 口径 ----------
    print("② 迁移幂等（再跑一次 migrate）+ checksum 口径")
    before = admin.execute("SELECT count(*) FROM mig.schema_migration").fetchone()[0]
    proc = subprocess.run(
        [sys.executable, str(MIGRATE)],
        capture_output=True, text=True, env=dict(os.environ),
    )
    tail = (proc.stdout + proc.stderr).strip().splitlines()
    after = admin.execute("SELECT count(*) FROM mig.schema_migration").fetchone()[0]
    check(
        "migrate 重跑不重复应用",
        proc.returncode == 0 and before == after,
        f"已应用 {before} → {after}；输出：{tail[-1] if tail else '(空)'}",
    )

    # checksum 必须算在**模板原文**上。这条断言的存在理由：口径曾经是「渲染后的 SQL」，
    # 于是密码一进哈希，轮换密码就伪装成「有人改了历史迁移」，报错文案和真实原因完全错位。
    # 断言写法故意自己算一遍（不 import migrate），否则「用被测对象算、再用它自己判」永远绿。
    recorded = dict(
        admin.execute("SELECT version, checksum FROM mig.schema_migration").fetchall()
    )
    mismatched: list[str] = []
    for path in sorted((PLATFORM / "infra" / "migrations").glob("*.sql")):
        want = hashlib.sha256(path.read_text(encoding="utf-8").encode()).hexdigest()
        got = recorded.get(path.stem)
        if got != want:
            mismatched.append(f"{path.name}: 记录 {str(got)[:12]} ≠ 模板 {want[:12]}")
    check(
        "记账 checksum == 迁移文件的模板哈希（口径：渲染前）",
        not mismatched,
        "; ".join(mismatched) if mismatched else f"{len(recorded)} 个文件逐一核对",
    )

    # 光「算对了」不够：得证明这个口径**不认识密码**。换一个完全不同的密码，
    # 只要文件没动，migrate 就必须照样绿 —— 这正是当初误报的场景。
    probe = subprocess.run(
        [sys.executable, str(MIGRATE), "--status"],
        capture_output=True, text=True,
        env={**os.environ, "MODEL_DB_PASSWORD": "verify-rotated-pw-不参与哈希"},
    )
    check(
        "换掉 MODEL_DB_PASSWORD 后 migrate 仍绿（密码不进 checksum）",
        probe.returncode == 0,
        f"退出码 {probe.returncode}；输出：{(probe.stdout + probe.stderr).strip().splitlines()[:2]}",
    )
    print()

    # ---------- ③④ 权限边界 ----------
    print("③④ 受限角色 contexta_model 的权限边界")
    try:
        model = conn(model_user, model_pwd)
    except psycopg.OperationalError as e:
        print(f"  [FATAL] 角色 {model_user} 连不上：{str(e).strip().splitlines()[0]}")
        print("        先跑 `make migrate`（0004_roles.sql 会建这个角色）。")
        return 5

    tag = "verify-probe"
    ok, err = allowed(
        model,
        "INSERT INTO ops.ingest_state (source_id, partition_key, last_batch_id) "
        f"VALUES ('{tag}', '', 'batch_20261203T0200Z')",
    )
    check("能写 ops.ingest_state（记游标）", ok, err)

    ok, err = allowed(
        model,
        "INSERT INTO ops.run_evidence (run_id, source_id, batch_id, stage, status, started_at) "
        f"VALUES ('run_{tag}', '{tag}', 'batch_20261203T0200Z', 'land', 'started', now())",
    )
    check("能写 ops.run_evidence（记运行证据）", ok, err)

    ok, err = allowed(
        model,
        "INSERT INTO gov.contract_violation (source_id, contract, failed_field, severity) "
        f"VALUES ('{tag}', 'doc_asset@1.0.0', 'object.sha256', 'reject')",
    )
    check("能写 gov.contract_violation（记坏数据）", ok, err)

    ok, err = denied(model, "CREATE TABLE ops.hack_table (id int)")
    check("不能 DDL（不能自己建表）", ok, err)

    ok, err = denied(model, "DELETE FROM ops.ingest_state")
    check("不能 DELETE（运行记录不许删）", ok, err)

    ok, err = denied(model, "ALTER TABLE ops.ingest_state ADD COLUMN hack text")
    check("不能 ALTER（结构归平台）", ok, err)

    ok, err = denied(model, "SELECT * FROM mig.schema_migration LIMIT 1")
    check("看不见 mig 记账表", ok, err)

    # 清理：角色不能删，用管理员删
    admin.execute("DELETE FROM ops.ingest_state WHERE source_id = %s", (tag,))
    admin.execute("DELETE FROM ops.run_evidence WHERE source_id = %s", (tag,))
    admin.execute("DELETE FROM gov.contract_violation WHERE source_id = %s", (tag,))
    print(f"\n已清理验证行（source_id = {tag}）")

    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 5 if any(r[0].startswith(("能", "不能", "看不见")) for r in failed) else 4
    print("PG 侧成立：结构在、迁移可重跑、生产者写得进、越界写不进。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
