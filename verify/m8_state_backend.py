"""M8 DoD：SQLMesh 的 state 到底存在哪儿、谁能碰它。

这一层最容易糊弄的一句话是「state 已经换成 PG 了」——改完配置就能这么说，
但「换成 PG」本身不是目的。目的是三件能不能成立的事：

  ① 介质：跑的是 PG，不是那个 duckdb 文件（防回退，配置级锚点）；
  ② 记忆：state 里真的记着当前 prod 环境的全部模型，而且和磁盘上的模型文件对得上
     （count>0 这种断言等于没断言：3 个快照也叫「记着」）；
  ③ 跨进程：把本地 `.state/` 整个挪走，SQLMesh **照样**认得 prod 是最新的。
     这是换 PG 唯一无法用「改配置」伪造的证据 —— duckdb 时代这么做会直接报
     `Environment 'prod' must exist`，因为记忆就在那个文件里。

外加两条权限边界（和 m1_pg_state 的 ③④ 同一个思路：只验「能写」等于没验）：

  ④ 业务角色进不来 state 库（PUBLIC CONNECT 被 revoke，靠数据库拒绝，不靠自觉）；
  ⑤ state 角色出不去业务库（能重建自己的记忆，但一个字节的业务表都碰不到）。

⑥ 顺带防一条回退：业务库 contexta 里不许出现 state / sqlmesh schema ——
   「图省事塞回业务库」是这条路线上最可能的下一步走歪。

前置条件：PG 里的 state 已经 bootstrap 过（跑过一次 `make plan` 或 `make transform`）。
空 state 是合法的初始态，但那时 ② 会红 —— 报错信息里会说清楚先跑什么。

退出码：
  0  全过
  3  连不上 PG / state 库
  4  介质或记忆不符
  5  权限边界不符（给多了或给少了）
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import psycopg
import yaml

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
TRANSFORMS = DATA_MODEL / "transforms"
SQLMESH = CTX / ".venv" / "bin" / "sqlmesh"

# 期望的 state 位置。这几项写死在 DoD 里而不是从 config 里读回来再比 ——
# 用被测对象当标准答案，改错了也是绿的。
WANT_DB = "sqlmesh"
WANT_ROLE = "contexta_sqlmesh"
WANT_SCHEMA = "state"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def _params(user: str, password: str, dbname: str) -> dict[str, object]:
    return {
        "host": os.environ.get("PG_HOST", "localhost"),
        "port": int(os.environ.get("PG_PORT", "5432")),
        "user": user,
        "password": password,
        "dbname": dbname,
    }


def state_conn() -> psycopg.Connection:
    """用**状态库自己的角色**连，不用超级用户 —— 超级用户连得进去什么都证明不了。"""
    return psycopg.connect(
        **_params(WANT_ROLE, os.environ.get("SQLMESH_DB_PASSWORD", "contexta_sqlmesh_dev"), WANT_DB),
        autocommit=True,
    )


def model_names() -> set[str]:
    """磁盘上应该有的模型名，两个来源加起来：

    · `models/**/*.sql` 里的 `name xxx.yyy`（我们自己写的 bronze / silver）；
    · `external_models.yaml` 里的（raw 那两张 —— SQLMesh 不写它们，但要建快照来管依赖）。

    漏掉第二个来源是第一次跑就红的原因：state 里有 5 个快照，只从 .sql 数出来 3 个。
    这个不对称本身就是知识点 —— **EXTERNAL 模型也是一个 snapshot**，
    所以「state 为空」在只有外部表时才不是「什么都没记」。
    """
    names: set[str] = set()
    for path in sorted((TRANSFORMS / "models").rglob("*.sql")):
        text = path.read_text(encoding="utf-8")
        m = re.search(r"name\s+([A-Za-z_][\w.]*)", text)
        if m:
            names.add(m.group(1).lower())

    ext = TRANSFORMS / "external_models.yaml"
    if ext.exists():
        for entry in yaml.safe_load(ext.read_text(encoding="utf-8")) or []:
            name = entry.get("name") if isinstance(entry, dict) else None
            if name:
                # 声明里写的是 iceberg.raw.doc_asset，catalog 前缀不算模型名的一部分
                names.add(".".join(name.split(".")[-2:]).lower())
    return names


def snapshot_models(conn: psycopg.Connection) -> set[str]:
    """state 里的快照名形如 "iceberg"."bronze"."doc_asset" → 归一成 bronze.doc_asset。"""
    rows = conn.execute(f"SELECT name FROM {WANT_SCHEMA}._snapshots").fetchall()
    out: set[str] = set()
    for (raw,) in rows:
        parts = [p.strip('"') for p in raw.split(".")]
        out.add(".".join(parts[1:]).lower() if len(parts) >= 3 else ".".join(parts).lower())
    return out


def run_plan() -> tuple[int, str]:
    """只出计划、不落库的一次普通 plan。幂等：没漂移就一句话。"""
    proc = subprocess.run(
        [str(SQLMESH), "plan", "prod", "--no-prompts", "--skip-backfill"],
        cwd=TRANSFORMS,
        capture_output=True,
        text=True,
        timeout=600,
    )
    return proc.returncode, (proc.stdout or "") + (proc.stderr or "")


def main() -> int:
    # ---------- ① 介质：配置指向 PG ----------
    print("① 介质：state 不在本地文件里")
    cfg_path = TRANSFORMS / "config.yaml"
    if not cfg_path.exists():
        print(f"  [FATAL] 找不到 {cfg_path}")
        return 4
    cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    gateway = (cfg.get("gateways") or {}).get(cfg.get("default_gateway", ""), {})
    sc = gateway.get("state_connection") or {}
    check(
        "state_connection.type = postgres（不是 duckdb 文件）",
        sc.get("type") == "postgres",
        f"实际 {sc.get('type')!r}",
    )
    check(
        "连的是 state 自己的库 / 自己的角色",
        (sc.get("database"), sc.get("user")) == (WANT_DB, WANT_ROLE),
        f"实际 db={sc.get('database')!r} user={sc.get('user')!r}",
    )
    check(
        f"state schema = {WANT_SCHEMA}（不是默认的 sqlmesh，避免 sqlmesh.sqlmesh._versions）",
        (gateway.get("state_schema") or "sqlmesh") == WANT_SCHEMA,
        f"实际 {gateway.get('state_schema')!r}",
    )
    print()

    # ---------- ② 记忆：state 里记着全部模型 ----------
    print("② 记忆：prod 环境完整，且和模型文件对得上")
    try:
        conn = state_conn()
    except psycopg.Error as e:
        print(f"  [FATAL] 用 {WANT_ROLE} 连不上 {WANT_DB} 库：{str(e).strip().splitlines()[0][:200]}")
        print("        先 `make up`（pg-init 建库和角色），再跑一次 `make plan` 让 SQLMesh 建 state。")
        return 3

    with conn:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
                (WANT_SCHEMA,),
            ).fetchall()
        }
        core = {"_versions", "_snapshots", "_environments", "_intervals"}
        check(
            "四张核心 state 表都在",
            core <= tables,
            f"缺 {sorted(core - tables)}；现有 {sorted(tables)}" if not core <= tables else f"{len(tables)} 张表",
        )

        envs = {row[0] for row in conn.execute(f"SELECT name FROM {WANT_SCHEMA}._environments").fetchall()}
        check(
            "prod 环境存在（不是空 state）",
            "prod" in envs,
            f"现有环境 {sorted(envs)}" if envs else "空 —— 先跑一次 `make plan` 做 bootstrap",
        )

        want = model_names()
        got = snapshot_models(conn)
        check(
            "state 里的快照 == 磁盘上的模型（一个不多一个不少）",
            got == want,
            f"模型文件 {sorted(want)} / state {sorted(got)}",
        )

        # 这条是「记忆」和「缓存」的区别：缓存丢了会重算（结果一样但代价不同），
        # 记忆丢了会**误判**（SQLMesh 以为自己没部署过）。intervals 记录的是后者。
        n_intervals = conn.execute(f"SELECT count(*) FROM {WANT_SCHEMA}._intervals").fetchone()[0]
        check("interval 记录也在（不是只存了模型定义）", n_intervals > 0, f"{n_intervals} 条")
    print()

    # ---------- ③ 跨进程：把本地 .state 挪走，照样认得 ----------
    print("③ 跨进程记忆：本地 .state/ 挪走后仍认得 prod")
    local_state = TRANSFORMS / ".state"
    parked: Path | None = None
    try:
        if local_state.exists():
            parked = local_state.with_name(".state.parked-by-m8")
            if parked.exists():
                shutil.rmtree(parked)
            local_state.rename(parked)
            print(f"  已把 {local_state.name}/ 临时挪到 {parked.name}/")
        else:
            print("  本地没有 .state/（已经是干净状态，直接验）")

        code, out = run_plan()
        no_changes = "No changes to plan" in out or "No differences" in out
        check(
            "没有本地 state 文件，plan 仍报「与 prod 环境一致」",
            code == 0 and no_changes,
            f"退出码 {code}；输出尾部：{out.strip().splitlines()[-1][:160] if out.strip() else '(空)'}",
        )
        # duckdb 时代这里是硬错：`Environment 'prod' must exist`。出现那句就等于状态还在文件里。
        check(
            "没有出现「环境不存在」类错误（说明记忆不是从文件来的）",
            "must exist" not in out and "Environment 'prod'" not in out,
            "出现了 —— state 还在依赖本地文件" if ("must exist" in out or "Environment 'prod'" in out) else "",
        )
    finally:
        if parked is not None and parked.exists():
            if local_state.exists():
                shutil.rmtree(local_state)
            parked.rename(local_state)
            print(f"  已恢复 {local_state.name}/")
    print()

    # ---------- ④ 业务角色进不来 state 库 ----------
    print("④ 边界：业务角色进不了 state 库")
    try:
        psycopg.connect(
            **_params("contexta_model", os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev"), WANT_DB),
            autocommit=True,
        ).close()
        ok, detail = False, "居然连上了 —— PUBLIC 的 CONNECT 没被 revoke"
    except psycopg.Error as e:
        msg = str(e).strip().splitlines()[0]
        ok, detail = ("permission denied" in msg.lower()), msg[:160]
    check("contexta_model 连 sqlmesh 库被拒（数据库级拒绝，不是靠别给权限）", ok, detail)
    print()

    # ---------- ⑤ state 角色出不去业务库 ----------
    print("⑤ 边界：state 角色碰不到业务表")
    business_db = os.environ.get("PG_DATABASE", "contexta")
    try:
        biz = psycopg.connect(
            **_params(WANT_ROLE, os.environ.get("SQLMESH_DB_PASSWORD", "contexta_sqlmesh_dev"), business_db),
            autocommit=True,
        )
    except psycopg.Error as e:
        # 这条也算过：连都被拒了，自然碰不到。
        # （PUBLIC 在业务库上还有 CONNECT，所以正常情况下连得上、但写不进 —— 见下。）
        print(f"  注意：连业务库也被拒了 —— {str(e).strip().splitlines()[0][:120]}")
        biz = None

    if biz is not None:
        with biz:
            for sql, label in (
                ("SELECT count(*) FROM ops.ingest_state", "读 ops.ingest_state"),
                ("INSERT INTO ops.ingest_state (source_id, partition_key, cursor) VALUES ('x','y','z')",
                 "写 ops.ingest_state"),
                ("CREATE SCHEMA m8_probe", "在业务库建 schema"),
                ("CREATE TABLE public.m8_probe (i int)", "在业务库 public 建表"),
            ):
                try:
                    biz.execute(sql)
                    check(f"{label} 被拒", False, "居然成功了")
                except psycopg.Error as e:
                    msg = str(e).strip().splitlines()[0]
                    check(f"{label} 被拒", "permission denied" in msg.lower(), msg[:140])

        # 正向：它必须**能**在自己的库里建表，否则「重建记忆」这个能力实际上没有了。
        # 只验拒绝不验允许，等于用安全换掉了可用性还看不出来。
        try:
            with state_conn() as own:
                own.execute(f"CREATE TABLE IF NOT EXISTS {WANT_SCHEMA}.__m8_probe (i int)")
                own.execute(f"DROP TABLE {WANT_SCHEMA}.__m8_probe")
            check("在自己库里能建表（重建记忆的能力还在）", True, "")
        except psycopg.Error as e:
            check("在自己库里能建表（重建记忆的能力还在）", False,
                  str(e).strip().splitlines()[0][:140])
    else:
        for label in ("读 ops.ingest_state", "写 ops.ingest_state", "在业务库建 schema", "在业务库 public 建表"):
            check(f"{label} 被拒", True, "（连不上，自然做不到）")
    print()

    # ---------- ⑥ 不许塞回业务库 ----------
    print("⑥ 防回退：业务库里没有 state")
    try:
        admin = psycopg.connect(
            **_params(
                os.environ.get("PG_USER", "contexta"),
                os.environ.get("PG_PASSWORD", "contexta_dev"),
                business_db,
            ),
            autocommit=True,
        )
    except psycopg.Error as e:
        print(f"  [FATAL] 超级用户连不上业务库：{str(e).strip().splitlines()[0][:160]}")
        return 3
    with admin:
        stray = {
            row[0]
            for row in admin.execute(
                "SELECT nspname FROM pg_namespace WHERE nspname IN ('state', 'sqlmesh')"
            ).fetchall()
        }
        check(
            "业务库里没有 state / sqlmesh schema",
            not stray,
            f"发现 {sorted(stray)} —— 有人把 state 塞回业务库了" if stray else "",
        )

    # ---------- 结论 ----------
    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        # 权限类的失败单独一个退出码，方便脚本区分「边界坏了」和「记忆坏了」
        if any("被拒" in r[0] or "连" in r[0] for r in failed):
            return 5
        return 4
    print("state 成立：在 PG 的独立库里、跨进程记得住、业务角色进不来、它自己也出不去。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
