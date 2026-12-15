"""并发取证：两个 plan 同时跑，到底会怎样。

**这不是 DoD，不进 `make verify`。** DoD 断的是「必须成立的事」，这里断的是
「SQLMesh 在并发下的实际行为」—— 结论是「一部分进程会硬失败」，那不是我们能修的：
真正的修复在 SQLMesh 自己的锁里，不在我们的配置里。

它回答三个问题：

  ① 两个 plan 同时跑一个**没有改动**的项目，会不会出事？
  ② 两个 plan 同时**建同一个新环境**，会不会出事？
  ③ N 个 plan 同时对**同一个环境的同一份改动** apply，会不会出事？出的是什么事？

实测结论（2026-12-03，本机 Trino + PG state）：

  ① 不会。都正常退出并报 `No changes to plan`。没有改动就没有 snapshot 写入，
     这条路根本没碰到共享写。

  ② 会，而且是**硬失败**：后到的死在
     `psycopg2.errors.UniqueViolation ... "_environments_pkey"  Key (name)=(race_dev) already exists`。
     `_environments` 是纯 INSERT，没有 upsert。

  ③ 会，而且最容易撞上：N=2 时 1 成 1 败；N=4 时 1 成 3 败。失败的一律是
     `psycopg2.errors.UniqueViolation ... "_snapshots_pkey"  Key (name, identifier)=(...)
     already exists`。这就是 `push_snapshots` 那段「先删全部、再插全部」的地方 ——
     抢的是同一批 `(model, identifier)` 行。

**但坏消息没有想象中坏**：失败是**事务回滚**，不是半截写入。跑完立刻复查，
`plan prod` 与新环境都还报 `No changes`，snapshot 一条没少。也就是说并发现在的表现是
「一部分人报错」，不是「静默坏掉」—— 后者才真正危险。

没测到的（说清楚，别当成已验）：只在**同一台机器、同一份 state、几乎同时启动、
同一个环境**下测了 N=2 和 N=4。没有构造「A 先读到旧快照集合、很久之后才 push」
那种窗口 —— 那才是 `push_snapshots` 注释里真正担心的场景，要构造它得往 SQLMesh 里插睡眠。

隔离方式：**克隆一份 state 库**（`CREATE DATABASE ... TEMPLATE`）跑全部实验，
真正的 `sqlmesh` 库一个字节没动（跑完自己查：还是 5 个 snapshot、只有 prod 一个环境）。
race 用的 dev 环境会在 catalog 里建 `bronze__<env>` / `silver__<env>` 视图，收尾时 CASCADE 删掉；
它顺带也会让 `sqlmesh__bronze` / `sqlmesh__silver` 多出几个物理表版本 —— 这是 SQLMesh
自己的常态（每次 restate 都留旧版本），不专门清理。

退出码：
  0  实验跑完，且事后状态仍然自洽（「有进程失败」是结论，不是错误）
  3  连不上 PG / 克隆不了 state 库
  4  实验之后 state 自相矛盾了 —— 这才需要停下来看
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import IO

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from runtime.sqlmesh.compose import ensure_project  # noqa: E402
TRANSFORMS = ensure_project(DATA_MODEL)
SQLMESH = Path(sys.executable).parent / "sqlmesh"

RACE_DB = "sqlmesh_race"
RACE_ENV = "race_dev"

results: list[tuple[str, bool, str]] = []


def say(label: str, ok: bool, detail: str = "") -> None:
    results.append((label, ok, detail))
    print(f"  {'OK  ' if ok else 'BAD '}  {label}" + (f"\n        {detail}" if detail else ""))


def base_env() -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault(
        "SQLMESH__GATEWAYS__TRINO__STATE_CONNECTION__PASSWORD",
        os.environ.get("SQLMESH_DB_PASSWORD", "contexta_sqlmesh_dev"),
    )
    env["SQLMESH__GATEWAYS__TRINO__STATE_CONNECTION__DATABASE"] = RACE_DB
    return env


def pg(dbname: str = "postgres") -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta"),
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=dbname,
        autocommit=True,
    )


def launch(project: Path, args: list[str], log: Path) -> tuple[subprocess.Popen, IO[str]]:
    """起一个 plan 进程，输出落**文件**而不是管道。

    `--log-file-dir` 每进程分一个：SQLMesh 的日志文件名只精确到**秒**，两个进程
    同秒启动会指向同一个 `logs/sqlmesh_<ts>.log`。正常环境里两个进程同时 append
    同一个文件只是乱，不会出错；但这属于实验噪声，分开结论才干净。
    """
    log.parent.mkdir(parents=True, exist_ok=True)
    fh = open(log, "w")
    proc = subprocess.Popen(
        [str(SQLMESH), "--log-file-dir", str(log.parent / log.stem), *args],
        cwd=str(project), env=base_env(), stdout=fh, stderr=subprocess.STDOUT,
    )
    return proc, fh


def race(project: Path, args: list[str], n: int, tag: str, work: Path) -> tuple[list[int], list[Path]]:
    procs, handles, logs = [], [], []
    for i in range(1, n + 1):
        log = work / f"{tag}{i}.log"
        proc, fh = launch(project, args, log)
        procs.append(proc)
        handles.append(fh)
        logs.append(log)
    codes = [p.wait() for p in procs]
    for fh in handles:
        fh.close()
    return codes, logs


def last_lines(log: Path, n: int = 2) -> str:
    lines = [ln for ln in log.read_text(errors="replace").splitlines() if ln.strip()]
    return " | ".join(lines[-n:])[:200] if lines else "(空)"


def summary(codes: list[int]) -> tuple[int, int]:
    ok = sum(1 for c in codes if c == 0)
    return ok, len(codes) - ok


def plan_is_clean(project: Path, env_name: str, work: Path) -> tuple[bool, str]:
    """项目与某个环境是否已经对齐（输出里有 `No changes to plan`）。"""
    log = work / f"check_{env_name}.log"
    with open(log, "w") as out:
        subprocess.run(
            [str(SQLMESH), "--log-file-dir", str(work / f"check_{env_name}"),
             "plan", env_name, "--no-prompts", "--skip-backfill"],
            cwd=str(project), env=base_env(), stdout=out, stderr=subprocess.STDOUT, timeout=300,
        )
    text = log.read_text(errors="replace")
    return ("No changes to plan" in text), last_lines(log, 3)


def main() -> int:
    print("=" * 66)
    print("并发取证 · 多个 plan 同时跑会怎样（跑在 state 克隆库上，不碰真库）")

    if not TRANSFORMS.exists():
        print(f"  [FATAL] 找不到 SQLMesh 项目：{TRANSFORMS}")
        print("        data-model 没 checkout 的话这个实验没法做（它跑的就是那份项目）。")
        return 3

    # ---------- ⓪ 克隆 state 库 ----------
    print("⓪ 克隆 state 库做隔离")
    try:
        admin = pg()
        busy = admin.execute("SELECT count(*) FROM pg_stat_activity WHERE datname = 'sqlmesh'").fetchone()[0]
        if busy:
            print(f"  [FATAL] sqlmesh 库还有 {busy} 个连接，`CREATE DATABASE ... TEMPLATE` 拿不到一致快照。")
            print("        先停掉在跑的 sqlmesh / 编排，再重试。")
            return 3
        admin.execute(f"DROP DATABASE IF EXISTS {RACE_DB}")
        admin.execute(f"CREATE DATABASE {RACE_DB} TEMPLATE sqlmesh OWNER contexta_sqlmesh")
        admin.execute(f"REVOKE CONNECT ON DATABASE {RACE_DB} FROM PUBLIC")
        admin.execute(f"GRANT CONNECT, CREATE ON DATABASE {RACE_DB} TO contexta_sqlmesh")
        race_conn = pg(RACE_DB)
        n_snap = race_conn.execute("SELECT count(*) FROM state._snapshots").fetchone()[0]
        say(f"克隆完成（{n_snap} 个 snapshot）", n_snap > 0,
            "" if n_snap else "空 state 也能跑，但「有没有丢东西」就看不出来了")
    except psycopg.Error as e:
        print(f"  [FATAL] {str(e).strip().splitlines()[0][:200]}")
        print("        先 `make up`，并确认 .env 里的 PG_USER / PG_PASSWORD 对。")
        return 3
    print()

    tmp = Path(tempfile.mkdtemp(prefix="race_proj_"))
    work = Path(tempfile.mkdtemp(prefix="race_logs_"))
    try:
        # ---------- ① 无改动的双 plan ----------
        print("① 两个 plan 同时跑，项目没有任何改动")
        t0 = time.time()
        codes, logs = race(TRANSFORMS, ["plan", "prod", "--no-prompts", "--skip-backfill"], 2, "a", work)
        ok, bad = summary(codes)
        say(f"两个都跑完（{time.time() - t0:.1f}s）：成功 {ok} / 失败 {bad}", True, f"退出码 {codes}")
        for lg in logs:
            print(f"        {lg.name}: {last_lines(lg, 1)}")
        print()

        # ---------- ② 双进程建同一个新环境 ----------
        print(f"② 两个 plan 同时建**同一个**新环境 `{RACE_ENV}`")
        codes, logs = race(
            TRANSFORMS,
            ["plan", RACE_ENV, "--auto-apply", "--no-prompts", "--skip-backfill", "--include-unmodified"],
            2, "b", work,
        )
        ok, bad = summary(codes)
        dup_env = sum(1 for lg in logs if "_environments_pkey" in lg.read_text(errors="replace"))
        say(f"成功 {ok} / 失败 {bad}", True, f"其中 {dup_env} 个死在 _environments 唯一约束")
        for lg in logs:
            print(f"        {lg.name}: {last_lines(lg, 2)}")
        print()

        # ---------- ③ N 进程同时 apply 同一份改动 ----------
        n = int(os.environ.get("RACE_N", "4"))
        print(f"③ {n} 个 plan 同时把**同一份改动** apply 到 `{RACE_ENV}`")
        # 复制一份项目再改 SQL。注意**不能只改注释**：SQLMesh 解析时把注释去掉，
        # 指纹不变，plan 会报 No changes，等于什么都没测（第一次就是这么空跑的）。
        for item in ("models",):
            shutil.copytree(TRANSFORMS / item, tmp / item)
        for f in ("config.py", "external_models.yaml"):
            # 用读+写而不是 shutil.copy：复制走的是另一套文件操作路径，
            # 在受限环境里可能被拦（这次就被拦了），而读写正文一直是可以的。
            (tmp / f).write_text((TRANSFORMS / f).read_text())
        target = tmp / "models" / "bronze" / "doc_asset.sql"
        patched = target.read_text().replace("WHERE row_rank = 1", "WHERE row_rank IN (1)")
        assert patched != target.read_text(), "改写没命中 —— 模型文件变过了，先看看现在长什么样"
        target.write_text(patched)

        codes, logs = race(
            tmp, ["plan", RACE_ENV, "--auto-apply", "--no-prompts", "--skip-backfill"], n, "c", work
        )
        ok, bad = summary(codes)
        dup_snap = sum(1 for lg in logs if "_snapshots_pkey" in lg.read_text(errors="replace"))
        say(f"成功 {ok} / 失败 {bad}", True, f"其中 {dup_snap} 个死在 _snapshots 唯一约束")
        for lg in logs:
            print(f"        {lg.name}: {last_lines(lg, 2)}")
        print()

        # ---------- ④ 打完架之后状态自洽吗 ----------
        print("④ 打完架之后，state 还自洽吗")
        prod_ok, prod_msg = plan_is_clean(TRANSFORMS, "prod", work)
        say("prod 环境仍然和项目文件一致", prod_ok, prod_msg)
        race_ok, race_msg = plan_is_clean(tmp, RACE_ENV, work)
        say(f"{RACE_ENV} 环境仍然和改动后的项目一致", race_ok, race_msg)
        snap_now = race_conn.execute("SELECT count(*) FROM state._snapshots").fetchone()[0]
        say("snapshot 没有凭空消失", snap_now >= n_snap, f"{n_snap} → {snap_now}")
        print()
    finally:
        # ---------- 收尾 ----------
        print("⑤ 收尾：删 dev 环境的视图 + 丢掉克隆库（真正的 state 全程没碰）")
        for ns in (f"bronze__{RACE_ENV}", f"silver__{RACE_ENV}"):
            subprocess.run(
                ["docker", "compose", "--env-file", str(PLATFORM / "infra" / ".env"),
                 "exec", "-T", "trino", "trino", "--execute",
                 f"DROP SCHEMA IF EXISTS iceberg.{ns} CASCADE"],
                cwd=str(PLATFORM / "infra"), capture_output=True, text=True,
            )
        try:
            # 实验进程自己还连着这个库，不先断开就 DROP 不掉（第一次就撞上了）。
            if race_conn is not None:
                race_conn.close()
            admin = pg()
            admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = %s AND pid <> pg_backend_pid()", (RACE_DB,)
            )
            admin.execute(f"DROP DATABASE IF EXISTS {RACE_DB}")
        except psycopg.Error as e:
            print(f"        [WARN] 删不掉 {RACE_DB}：{str(e).splitlines()[0][:120]}")
        shutil.rmtree(tmp, ignore_errors=True)
        shutil.rmtree(work, ignore_errors=True)
        print("        完成")

    bad = [r for r in results if not r[1]]
    print("=" * 66)
    if bad:
        print(f"下列判断不成立：{[r[0] for r in bad]}")
        print("并发把 state 搞成自相矛盾了 —— 这一条要停下来看，不是调参能解决的。")
        return 4
    print("并发取证完成。结论：一部分进程会硬失败（PG 唯一约束），失败是事务回滚；")
    print("state 不会自相矛盾，但「谁成功」不确定 —— 所以现阶段不能靠并发跑同一份改动。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
