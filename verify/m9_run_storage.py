"""M9 DoD：Dagster 的 run storage 到底在哪儿。

这一层最容易糊弄的一句话是「run storage 换成 PG 了」—— 写个 dagster.yaml 就能这么说。
但它本身不是目的，要成立的是四件事：

  ① 介质：从零启动的进程拿到的就是 PG run storage，不是 SQLite；
     而且配置来源是 `DAGSTER_HOME/dagster.yaml`（软链到版本库里的唯一一份）。
  ② 写入：`run.py` 跑一次，PG 的 runs 表**真的多一行**。
     这里顺便钉住一个既有 bug：`materialize()` 不传 instance 就是临时实例，
     run 落 /var/folders 临时目录，跑完就没 —— 这条命令跑了很久，UI 里一次都看不到。
  ③ 记忆不在本地：SQLite 那个 `history/runs.db` 不再被写（mtime/size 不变）；
     把它整个挪走之后，新进程照样列得出历史 run。
     这是「换介质」唯一无法用改配置伪造的证据。
  ④ 四向权限：控制面角色进不去业务库 / state 库；业务角色和 state 角色也进不来控制面库。
     注意业务库这一侧容易被漏掉 —— PG 默认把 CONNECT 授予 PUBLIC，不 revoke 就是谁都进得来
     （迁移 0006 补的正是这一条）。
     加一条「不混库」：dagster 库里不该长出 ops/gov/state，反之亦然。

前置条件：跑过 `make up`（pg-init 建 dagster 库与角色）。空 run 历史是合法初态，
但那时 ② 会先跑一次 run.py 把历史造出来 —— 所以它自己会补上。

退出码：
  0  全过
  3  连不上 PG / dagster 库 / Dagster 实例起不来
  4  介质或记忆不符
  5  权限边界不符（给多了或给少了）
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DAGSTER_HOME = PLATFORM / ".dagster"
ORCH = PLATFORM / "orchestration"
RUN_PY = ORCH / "run.py"

# 期望位置写死在 DoD 里，不从 dagster.yaml 读回来再比 —— 用被测对象当标准答案，
# 配置改错了也是绿的。
WANT_DB = "dagster"
WANT_ROLE = "contexta_dagster"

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


def ctrl_conn(dbname: str = WANT_DB) -> psycopg.Connection:
    """用**控制面自己的角色**连，不用超级用户 —— 超级用户连得进去什么都证明不了。"""
    return psycopg.connect(
        **_params(WANT_ROLE, os.environ.get("DAGSTER_DB_PASSWORD", "contexta_dagster_dev"), dbname),
        autocommit=True,
    )


def child_env() -> dict[str, str]:
    """子进程环境：显式给 DAGSTER_HOME 的绝对路径。

    相对路径 Dagster 直接报错（`must be an absolute path`），而 `.dagster` 这种写法
    在 Makefile 里很自然、在 Python 里是陷阱 —— 所以这里统一成绝对路径。
    """
    env = dict(os.environ)
    env["DAGSTER_HOME"] = str(DAGSTER_HOME)
    return env


def run_count(conn: psycopg.Connection) -> int:
    return conn.execute("SELECT count(*) FROM runs").fetchone()[0]


def run_pipeline(source: str, timeout: int = 240) -> tuple[int, list[str]]:
    """跑一次 run.py，返回（退出码, 输出末尾几行）。

    **这里故意不用 `capture_output=True`。** Dagster 的 capture_logs 会给每个 compute
    log 起一个 `tail -F` 子进程，并把它的 stdout 接到当前进程的 stdout 上。run.py 退出后
    残留的 tail 仍握着那个管道的写端，`communicate()` 等的是「所有写端关闭」，于是永远
    不返回 —— 实测就是这么挂住的：run 在 PG 里早已 success，脚本却一动不动。
    落文件没有这个问题：进程退出即返回，文件里该有的都在。
    """
    with tempfile.NamedTemporaryFile("w", suffix=".log", delete=False) as fh:
        log_path = Path(fh.name)
    try:
        with open(log_path, "w") as out:
            proc = subprocess.run(
                [sys.executable, str(RUN_PY), "--source", source],
                stdout=out, stderr=subprocess.STDOUT,
                env=child_env(), cwd=str(PLATFORM), timeout=timeout,
            )
        lines = log_path.read_text(errors="replace").strip().splitlines()
        return proc.returncode, lines[-3:]
    except subprocess.TimeoutExpired:
        return -1, [f"超时（>{timeout}s）都没退出 —— 又挂住了"]
    finally:
        log_path.unlink(missing_ok=True)


def latest_run(conn: psycopg.Connection) -> tuple[str, str]:
    return conn.execute(
        "SELECT run_id, pipeline_name FROM runs ORDER BY create_timestamp DESC LIMIT 1"
    ).fetchone()


def probe_storage_type() -> tuple[str, str]:
    """在**全新进程**里问它拿到的是什么 run storage。

    不在本进程里 `DagsterInstance.get()`：本进程已经被测试脚本自己搞过环境变量，
    「换个进程还行不行」才是这条要问的。
    """
    code = (
        "from dagster import DagsterInstance\n"
        "i = DagsterInstance.get()\n"
        "print(type(i.run_storage).__module__ + '.' + type(i.run_storage).__name__)\n"
        # 单例持有后台线程，不 dispose 子进程不退出 —— 这里的 subprocess.run 就会一直等。
        # run.py 上也踩过同一个坑，所以两处都显式收摊。
        "i.dispose()\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True, text=True, env=child_env(), cwd=str(PLATFORM),
    )
    return proc.stdout.strip(), (proc.stdout + proc.stderr).strip()


def list_runs_in_child(limit: int = 100) -> tuple[int, str]:
    code = (
        "from dagster import DagsterInstance\n"
        "i = DagsterInstance.get()\n"
        f"print(len(i.get_runs(limit={limit})))\n"
        "i.dispose()\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True, text=True, env=child_env(), cwd=str(PLATFORM),
    )
    out = proc.stdout.strip().splitlines()
    return (int(out[-1]) if out and out[-1].isdigit() else -1), (proc.stdout + proc.stderr).strip()


def main() -> int:
    print("=" * 62)
    print("M9 · Dagster run storage 是不是真的在 PG 里")

    # ---------- ① 介质 ----------
    print("① run storage 介质")
    yaml_link = DAGSTER_HOME / "dagster.yaml"
    check(
        "DAGSTER_HOME 里有 dagster.yaml（软链到版本库那份）",
        yaml_link.is_symlink() and yaml_link.resolve() == (ORCH / "dagster.yaml").resolve(),
        f"{yaml_link} → {yaml_link.resolve() if yaml_link.exists() else '不存在'}",
    )

    storage_type, raw = probe_storage_type()
    if not storage_type:
        print(f"  [FATAL] 起不来 DagsterInstance：\n{raw[-600:]}")
        print("        先 `make up`（建 dagster 库）再看 `make dagster-home`。")
        return 3
    check(
        "全新进程拿到的是 PostgresRunStorage（不是 SqliteRunStorage）",
        storage_type.endswith("PostgresRunStorage"),
        f"实际 {storage_type}",
    )
    print()

    # ---------- ② 写入 ----------
    print("② 跑一次 run.py，PG 的 runs 表要多一行")
    try:
        conn = ctrl_conn()
    except psycopg.Error as e:
        print(f"  [FATAL] 连不上 {WANT_DB} 库：{str(e).strip().splitlines()[0][:160]}")
        print("        先 `make up`（pg-init 会建库和角色），再检查 .env 的 DAGSTER_DB_PASSWORD。")
        return 3

    before = run_count(conn)
    rc, tail = run_pipeline("seed_ticket_apac")
    after = run_count(conn)

    check(
        "run.py 跑成功",
        rc == 0,
        f"退出码 {rc}；末尾：{tail if tail else '(空)'}",
    )
    check(
        "runs 表行数 +1（真的落到 PG，不是临时实例）",
        after == before + 1,
        f"{before} → {after}",
    )

    # 不信「Dagster 说它写了」，直接查 PG 里那一行
    run_id, pipeline = latest_run(conn)
    check(
        "新 run 在 PG 里查得到（按 run_id 直查，不经 Dagster API）",
        bool(run_id) and conn.execute(
            "SELECT count(*) FROM runs WHERE run_id = %s", (run_id,)
        ).fetchone()[0] == 1,
        f"最新 run {run_id[:8]}（{pipeline}）",
    )
    print()

    # ---------- ③ 记忆不在本地 ----------
    print("③ 记忆不在本地 SQLite 里")
    local_db = DAGSTER_HOME / "history" / "runs.db"
    if local_db.exists():
        stat_before = (local_db.stat().st_mtime_ns, local_db.stat().st_size)
        # 再跑一次，看它会不会被写。SQLite 时代每跑一次都会更新这个文件。
        run_pipeline("seed_ticket_apac")
        stat_after = (local_db.stat().st_mtime_ns, local_db.stat().st_size)
        check(
            "旧 SQLite runs.db 不再被写（mtime / size 未变）",
            stat_before == stat_after,
            f"{local_db.name} mtime {stat_before[0]} → {stat_after[0]}",
        )
    else:
        check("旧 SQLite runs.db 不再被写（文件已不存在）", True, "history/runs.db 已被清掉")

    # 把整个 history/ 挪走：换介质之后，历史不该跟着这个目录走。
    # duckdb/SQLite 时代这一步会直接丢光历史 —— 那就是它当初的问题。
    count_before_move, _ = list_runs_in_child()
    stash = Path(tempfile.mkdtemp(prefix="ctx_m9_", dir="/tmp"))
    moved = False
    try:
        if (DAGSTER_HOME / "history").exists():
            shutil.move(str(DAGSTER_HOME / "history"), str(stash / "history"))
            moved = True
        count_after_move, raw_move = list_runs_in_child()
        check(
            "把 .dagster/history 整个挪走，历史 run 仍然列得出来（跨进程记忆）",
            count_after_move == count_before_move and count_after_move > 0,
            f"挪走前 {count_before_move} 个，挪走后 {count_after_move} 个"
            + ("" if count_after_move == count_before_move else f"；输出：{raw_move[-300:]}"),
        )
    finally:
        if moved:
            # 自己新建的空 history 目录先删掉，否则下面这次 move 会嵌套成 history/history
            if (DAGSTER_HOME / "history").exists():
                shutil.rmtree(DAGSTER_HOME / "history")
            shutil.move(str(stash / "history"), str(DAGSTER_HOME / "history"))
        shutil.rmtree(stash, ignore_errors=True)
    print()

    # ---------- ④ 权限边界 ----------
    print("④ 四向权限边界")
    denied_targets = [
        (WANT_ROLE, os.environ.get("DAGSTER_DB_PASSWORD", "contexta_dagster_dev"), "contexta",
         "控制面角色进业务库"),
        (WANT_ROLE, os.environ.get("DAGSTER_DB_PASSWORD", "contexta_dagster_dev"), "sqlmesh",
         "控制面角色进 state 库"),
        ("contexta_model", os.environ.get("MODEL_DB_PASSWORD", "contexta_model_dev"), WANT_DB,
         "业务角色进控制面库"),
        ("contexta_sqlmesh", os.environ.get("SQLMESH_DB_PASSWORD", "contexta_sqlmesh_dev"), WANT_DB,
         "state 角色进控制面库"),
    ]
    for user, pwd, dbname, label in denied_targets:
        try:
            c = psycopg.connect(**_params(user, pwd, dbname), connect_timeout=5)
            c.close()
            check(f"{label}（{dbname}）被拒", False, "居然连上了")
        except psycopg.Error as e:
            msg = str(e).strip().splitlines()[0]
            check(f"{label}（{dbname}）被拒", "permission denied" in msg.lower(), msg[:120])

    # 反过来也要成立：它得能建表，否则「能重建控制面记忆」是假的
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS verify_probe_m9 (i int)")
        conn.execute("DROP TABLE verify_probe_m9")
        check("控制面角色在自己的库里能建表（不是只被拒）", True, "")
    except psycopg.Error as e:
        check("控制面角色在自己的库里能建表（不是只被拒）", False, str(e).strip().splitlines()[0][:120])
    print()

    # ---------- ⑤ 不混库 ----------
    print("⑤ 不混库")
    stray = {r[0] for r in conn.execute(
        "SELECT nspname FROM pg_namespace WHERE nspname IN ('ops', 'gov', 'idx', 'state', 'sqlmesh')"
    ).fetchall()}
    check("dagster 库里没有业务 / state schema", not stray, f"发现 {sorted(stray)}" if stray else "")

    leaked = []
    for db in ("contexta", "sqlmesh"):
        # information_schema 只覆盖「当前连着的库」，所以必须真的连过去看。
        # 在本库里查 information_schema 然后声称「那边没有」，是这类断言最常见的假绿。
        try:
            other = psycopg.connect(
                **_params(
                    os.environ.get("PG_USER", "contexta"),
                    os.environ.get("PG_PASSWORD", "contexta_dev"),
                    db,
                ),
                autocommit=True,
            )
            n = other.execute(
                "SELECT count(*) FROM information_schema.tables"
                " WHERE table_name IN ('runs', 'event_logs', 'daemon_heartbeats')"
            ).fetchone()[0]
            other.close()
            if n:
                leaked.append(f"{db}:{n} 张 run 表")
        except psycopg.Error as e:
            leaked.append(f"{db}:连不上（{str(e).strip().splitlines()[0][:60]}）")
    check("业务库 / state 库里没有 run storage 的表", not leaked, f"{leaked}" if leaked else "")
    print()

    # ---------- 结论 ----------
    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        if any("被拒" in r[0] or "建表" in r[0] for r in failed):
            return 5
        return 4
    print("run storage 成立：在 PG 的独立库里、CLI 和 UI 共用一份记忆、本地 SQLite 已退休。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
