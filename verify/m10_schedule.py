"""M10 DoD：**定时真的会跑** —— 不是「配置里写了 schedule」。

这个脚本存在的原因是上一轮 m9 教会的那件事：配置能写成任何样子，绿不绿和它没关系
（dagster.yaml 写着 PG，实际退回 SQLite，DoD 全绿）。所以这里每一步都要一条
**配置伪造不出来**的证据：

  ① 代码里的定义     —— cron / 时区 / 默认状态 / job 覆盖了哪些 asset（在**干净的子进程**里读，
                        不让本进程的环境变量把答案改掉）
  ② 配置没退化       —— run_coordinator 是排队式且并发 1；schedule/run both 在 PG，不在本地 SQLite
  ③ daemon 真心跳     —— `daemon_heartbeats` 里出现本次启动的新行（不是「进程还在」）
  ④ tick 真发生       —— `job_ticks` 里出现一条 SUCCESS 的 tick，并拿到它**产生的 run_id**
  ⑤ run 真跑完        —— 那个 run 终态 SUCCESS，且物化的 asset 集合 == 期望集合（不多不少）
  ⑥ 定时跑不改坏数据  —— 三张表主键唯一、bronze 行数 == raw distinct（每小时一次不许把表跑胖）
  ⑦ 调度记忆不落本地  —— 本地 schedules.db / runs.db 的 mtime 一格没动（用「有没有被写」
                        做判据，不是「文件在不在」：切换前的遗留空库会让后者误报）

## 为什么允许覆盖 cron

④ 要的是「一次真实的 tick」。真实的周期是一小时，等不起；而「只断言 schedule 定义存在」
等于拿配置证明配置。所以 definitions.py 留了一个显式口子
`CONTEXTA_SCHEDULE_CRON_OVERRIDE`，本脚本把它设成每分钟，只在 daemon 那个子进程里生效，
① 又在不带它的子进程里断言真实 cron 仍是整点 —— 默认值有独立证据，不靠自我保证。

## 顺带量到的一件事（写在这里，免得下次又怀疑）

库里 `jobs.job_specific_data.cron_schedule` 存的是**展示用的副本**，不是 tick 的判据：
用覆盖值跑过之后，那个副本会一直停在 `* * * * *`；但不带覆盖重启 daemon，
到点**不会**每分钟 tick（实测 45 秒内零 tick）。真正决定 tick 的是代码里的 cron。
这一点值得知道，否则会被那个副本吓到，去手工改库。

退出码：
  0  全过
  3  连不上 Trino / PG / Dagster 实例
  4  DoD 有条目没通过
  5  daemon 起不来或 run 失败
"""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import yaml

PLATFORM = Path(__file__).resolve().parents[1]
# 容器名跟栈走（见 infra/.env.test 的 CTX_CONTAINER_PREFIX）。m10 会 stop/start 这个容器，
# 名字写死的话，`STACK=test` 下拉起来的会是**生产**的 daemon。
DAEMON_CONTAINER = f"{os.environ.get('CTX_CONTAINER_PREFIX', 'ctx')}-dagster-daemon"
CTX = PLATFORM.parent
ORCHESTRATION = PLATFORM / "orchestration"
DAGSTER_HOME = PLATFORM / ".dagster"
DATA_MODEL = CTX / "data-model"
COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
DAEMON_BIN = Path(sys.executable).parent / "dagster-daemon"

# 索引那一组要 import serve.lexical_index（它住在 PLATFORM 根下的包）。
# 其余 DoD 脚本都做同样的注入，这里的差异只是「本脚本以前不需要跨包读」。
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

SCHEDULE_NAME = "ingest_all_hourly"
JOB_NAME = "ingest_all"
EXPECTED_CRON = "0 * * * *"

# 宿主机上「不该还活着」的 dagster 进程。两个都要扫：
#   · `dagster-daemon run` —— 它会按 cron 排队新 run，也会发 daemon 心跳；
#   · `dagster api grpc ...` —— daemon 拉起的 code server（**孙进程**），
#     terminate 父进程带不走它，它会继续发心跳。
PID_PATTERNS = ("dagster-daemon run", "dagster api grpc")


def stray_dagster_pids() -> list[int]:
    """返回宿主机上残留的 dagster 进程。容器里的看不见，也不该杀。"""
    pids: set[int] = set()
    for pat in PID_PATTERNS:
        try:
            out = subprocess.run(
                ["pgrep", "-f", pat], capture_output=True, text=True, timeout=15
            )
        except (OSError, subprocess.SubprocessError):  # pragma: no cover - 平台无关兜底
            continue
        for tok in out.stdout.split():
            try:
                pids.add(int(tok))
            except ValueError:
                pass
    return sorted(p for p in pids if p != os.getpid())


def reap_stray_dagster(tag: str) -> int:
    """杀掉残留进程，返回杀掉的个数。

    为什么必须有这一步：本脚本在 finally 里 kill 自己起的那个进程**组**，但有两个漏洞 ——
    ① 脚本被外部打断（超时被杀 / Ctrl-C / 上一处失败先退出）时 finally 不一定跑到；
    ② 历史上 Popen 没开 `start_new_session`，daemon 拉起的 code server 不在同一组里。
    留下的残留会干两件坏事：继续发 daemon 心跳（新 daemon 起来就报
    「Another SCHEDULER daemon is still sending heartbeats」），以及按 `* * * * *`
    每分钟排一个新 run —— 而 `max_concurrent_runs=1`，队列只进不出。

    2026-12-07 全量回归就是这么红的：14 个 run 每分钟排一个、一个都没跑，
    症状是「run 终态是 None」，病因在**上一轮**没收干净的孙进程。
    """
    left = stray_dagster_pids()
    if not left:
        return 0
    for pid in left:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    deadline = time.time() + 20
    while time.time() < deadline and stray_dagster_pids():
        time.sleep(0.5)
    for pid in stray_dagster_pids():  # 还赖着的直接 -9
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    time.sleep(1)
    print(f"  [准备·{tag}] 清掉 {len(left)} 个残留 dagster 进程 {left}"
          f"（否则它们会抢着排 run、并发发心跳）")
    return len(left)


# 期望被物化的 asset —— **手写在这里，不从 definitions 推**。
# 从模块里读同一个常量来对比自己，是循环论证；这里写的是「我认为定时该跑什么」，
# 模块变了而我没改这里，⑤ 会红，那正是要的。
# 2026-12-04：加了解析与切片两节（parse_doc_asset / silver_doc_chunk），
# 这里红了两次 —— 一次因为编排真加了资产，一次因为加完没同步这份清单。两次都红得对。
EXPECTED_ASSETS = {
    "raw_seed_s3_apac", "raw_seed_s3_emea",
    "raw_seed_record_apac", "raw_seed_record_emea",
    "bronze_doc_asset", "bronze_record_event",
    "silver_doc_object", "silver_record_current",
    # 解析与切片：只有文档链路有（记录是事件流，没有正文）
    "parse_doc_asset", "silver_doc_chunk",
    # 索引：挂在链尾、**全局一个**（不按契约拆 —— idx.index_release 上那条
    # 「同时只有一个 ready」的唯一约束就是全局语义，拆开会让两批索引互相顶替）。
    # 2026-12-04 加，红了就该这样红。
    "build_index",
    # 业务库 CDC producer + raw + silver 当前态
    "cdc_land_flex_order", "cdc_land_flex_order_renew",
    "raw_cdc_flex_order", "raw_cdc_flex_order_renew",
    "silver_flex_order_current",
}
# 探针源不该进定时任务（它装的是 m4/m5/m6 写进去的测试对象）
MUST_NOT_RUN = {"raw_seed_verify"}

# 覆盖用的 cron：每分钟。只在 daemon 子进程里生效。
FAST_CRON = "* * * * *"

# DagsterInstance.get() 只认环境变量，不认模块里的常量 —— 不设就是
# DagsterHomeNotSetError。definitions.py 里也有同样的 setdefault，两边都要有：
# 本脚本并不总是经过 definitions（① 是故意绕开它的）。
os.environ.setdefault("DAGSTER_HOME", str(DAGSTER_HOME))

TICK_TIMEOUT = 180      # 等一次 tick（cron 是每分钟，daemon 轮询 30 秒上下，180 秒很宽）
RUN_TIMEOUT = 420       # 等 run 跑完（4 个源接入 + 一次 plan，实测 60~90 秒）

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
    p = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True, text=True, timeout=180,
    )
    return p.returncode, (p.stdout.strip() if p.returncode == 0 else (p.stderr or p.stdout).strip())


def scalar(sql: str) -> str | None:
    rc, out = trino(sql)
    return out.splitlines()[0].strip() if rc == 0 and out else None


def child_env(**extra: str) -> dict[str, str]:
    """子进程环境：继承 + 显式覆盖。**先剔掉 cron 覆盖**，避免本进程的环境漏进去。"""
    env = {k: v for k, v in os.environ.items() if k != "CONTEXTA_SCHEDULE_CRON_OVERRIDE"}
    env["DAGSTER_HOME"] = str(DAGSTER_HOME)
    env.update(extra)
    return env


def pg() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("DAGSTER_PG_HOST", "localhost"),
        port=int(os.environ.get("DAGSTER_PG_PORT", "5432")),
        user=os.environ.get("DAGSTER_DB_USER", "contexta_dagster"),
        password=os.environ["DAGSTER_DB_PASSWORD"],
        dbname=os.environ.get("DAGSTER_DB_NAME", "dagster"),
        autocommit=True,
    )


def read_definitions() -> dict:
    """在**干净子进程**里读 definitions：cron/时区/状态/job 覆盖了哪些 asset。

    为什么不在本进程 import：本脚本等下要把 daemon 的 cron 改成每分钟，
    一旦本进程也带着那个环境变量，① 断言的就是被覆盖后的值 —— 自己骗自己。
    """
    code = (
        "import json, definitions as d\n"
        "g = d.defs.resolve_asset_graph()\n"
        "sel = d.ingest_all_job.selection.resolve(g)\n"
        "print(json.dumps({\n"
        "  'schedules': [{'name': s.name, 'cron': s.cron_schedule,"
        " 'tz': s.execution_timezone, 'status': s.default_status.value,"
        " 'job': s.job.name} for s in d.defs.schedules],\n"
        "  'assets': sorted(k.to_user_string() for k in sel),\n"
        "}))\n"
    )
    p = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(ORCHESTRATION), env=child_env(), capture_output=True, text=True, timeout=180,
    )
    if p.returncode != 0:
        raise RuntimeError(f"读 definitions 失败：{p.stderr[-800:]}")
    # stderr 里可能有那行「调度周期被覆盖」的警告 —— 这里用 stdout 的最后一行 JSON
    return json.loads(p.stdout.strip().splitlines()[-1])


def wait_for(fn, timeout: int, interval: float = 3.0):
    """轮询直到 fn() 返回真值。超时返回最后一次的结果（None 或假值）。"""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    return last


# 「记状态 / 退回去」放在 `_state.py` 里，因为那件事必须能被单独验证 ——
# 留在本文件里的话，只有某次 ingest 真产生新 commit 才会执行到，
# 而它多数时候不产生。于是那行会一直显示 PASS，可能从来没跑过。
# 逐段真造一次的地方是 `m33_isolation`。
from _state import restore as _restore, snapshot as _snapshot  # noqa: E402


def main() -> int:
    """入口：**先记状态，跑完退回。**

    拆成 `_snapshot / _run / _restore` 而不是把 try/finally 塞进 `_run`，
    是因为 `_run` 里有五处 `return`（预检失败直接退）。那些路径还没动数据，
    退回是空操作 —— 但「退不退」这件事只该有一处判断，散在各处早晚漏一处。

    记不下状态就**不要往下跑**：拿不到起点，跑完也退不回去，
    那还不如一开始就说「这个环境现在不适合跑这一项」。
    """
    print("=" * 62)
    print("M10 DoD：定时调度（schedule + daemon）")

    try:
        before = _snapshot()
    except Exception as e:  # noqa: BLE001 - PG 或 Nessie 读不到，就是不该跑
        print(f"\n  [FATAL] 记不下跑之前的状态：{type(e).__name__}: {e}")
        print("          这一项跑完会改生产数据，拿不到起点就不能开跑")
        return 3

    rc = 0
    try:
        rc = _run()
    finally:
        ok, detail = _restore(before)
        check("跑完把生产状态退回跑之前（数据版本 + ready 批次）", ok, detail)
        if not ok:
            print(f"  ⚠ 收尾失败：{detail}")
            print("    手工修：`make svc-rollback ROLLBACK=\"to <跑之前的 release>\"`")

    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    print(f"{len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("未通过：")
        for label, _, detail in failed:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return rc


def _run() -> int:

    # ---------- ⓪ 预检 ----------
    print("\n⓪ 预检")
    if not DAEMON_BIN.exists():
        print(f"  [FATAL] 找不到 {DAEMON_BIN}，先 make env")
        return 3
    if scalar("SELECT 1") != "1":
        print("  [FATAL] Trino 连不上，先 make up")
        return 3
    if not DAGSTER_HOME.joinpath("dagster.yaml").exists():
        print("  [FATAL] DAGSTER_HOME 里没有 dagster.yaml —— 先 make dagster-home")
        return 3
    try:
        db = pg()
    except KeyError:
        print("  [FATAL] 缺 DAGSTER_DB_PASSWORD —— 用 make verify-schedule（它会带上 .env）")
        return 3
    except psycopg.Error as e:
        print(f"  [FATAL] 连不上 dagster 库：{e}")
        return 3
    check("daemon 二进制在、Trino 与 dagster 库连得上", True)

    # ⑦ 要的基线必须在 daemon 起来之前记：旧 runs.db 的 mtime 若被 daemon 写过，
    # 说明 run storage 悄悄退回了本地 SQLite。放在起 daemon 之后再记就等于没记。
    legacy = DAGSTER_HOME / "history" / "runs.db"
    legacy_mtime = legacy.stat().st_mtime_ns if legacy.exists() else None
    # schedules.db 同理。注意这台机器上它**本来就存在**（切成 PG 之前的遗留空库，
    # 0 tick / 0 schedule —— 第一版就是拿「文件在不在」当证据，于是红在这儿）。
    # 存在与否不能说明任何事，**有没有被写**才能。
    sched_db = DAGSTER_HOME / "schedules" / "schedules.db"
    sched_db_mtime = sched_db.stat().st_mtime_ns if sched_db.exists() else None

    # ---------- ① 代码里的定义 ----------
    print("\n① 代码里声明的 schedule 与它覆盖的 asset")
    try:
        info = read_definitions()
    except Exception as e:  # noqa: BLE001
        print(f"  [FATAL] {e}")
        return 3
    by_name = {s["name"]: s for s in info["schedules"]}
    sched = by_name.get(SCHEDULE_NAME)
    check(f"存在名为 {SCHEDULE_NAME} 的 schedule", sched is not None,
          f"实际有 {sorted(by_name)}")
    if sched:
        check(f"cron 是整点 `{EXPECTED_CRON}`（默认值，没被环境变量改掉）",
              sched["cron"] == EXPECTED_CRON, f"实际 {sched['cron']!r}")
        check("时区写死 Asia/Shanghai（以后改成每天几点时这条才有意义）",
              sched["tz"] == "Asia/Shanghai", f"实际 {sched['tz']}")
        check("默认状态 RUNNING（daemon 一起来就真的在跑，不用记得去按开关）",
              sched["status"] == "RUNNING", f"实际 {sched['status']}")
        check(f"挂的 job 是 {JOB_NAME}", sched["job"] == JOB_NAME, f"实际 {sched['job']}")

    got_assets = set(info["assets"])
    check("job 覆盖的 asset 集合 == 期望（不多不少）",
          got_assets == EXPECTED_ASSETS,
          f"缺 {sorted(EXPECTED_ASSETS - got_assets)} / 多 {sorted(got_assets - EXPECTED_ASSETS)}")
    check("探针源 raw_seed_verify 不在定时任务里",
          not (got_assets & MUST_NOT_RUN),
          f"实际含 {sorted(got_assets & MUST_NOT_RUN)}")

    # ---------- ② 配置没退化 ----------
    print("\n② 存储与队列配置")
    import dagster as dg  # noqa: E402 - 放这里是为了 ① 之前不碰 Dagster 的全局状态

    instance = dg.DagsterInstance.get()
    try:
        run_storage = type(instance.run_storage).__name__
        sched_storage = type(instance.schedule_storage).__name__
        check("run storage 是 PG（不是本地 SQLite）",
              run_storage == "PostgresRunStorage", f"实际 {run_storage}")
        # schedule storage 是最容易被漏掉的那块：run 搬了、调度状态还躺在 .dagster/schedules/。
        check("schedule storage 也是 PG",
              sched_storage == "PostgresScheduleStorage", f"实际 {sched_storage}")

        coord = type(instance.run_coordinator).__name__
        limit = getattr(instance.run_coordinator, "_max_concurrent_runs", None)
        check("run_coordinator 是排队式且 max_concurrent_runs = 1",
              coord == "QueuedRunCoordinator" and limit == 1,
              f"实际 {coord} / max_concurrent_runs={limit}")

        # ---------- ③ 起 daemon，等心跳进 PG ----------
        print("\n③ 起 dagster-daemon（cron 临时覆盖成每分钟），等心跳落 PG")
        # 先保证**同一时刻只有一个 daemon**。常驻容器（compose 的 dagster-daemon）如果同时在跑，
        # 它会用**真实 cron**（每小时整点）把这个 slot 先评估掉，结果是 SKIPPED、run_ids 为空，
        # 于是本脚本起的 daemon 拿不到 tick —— ④ 红，而且红得像「schedule 坏了」。
        # 「不要同时开两个 daemon」是我们写在 README 里的纪律，DoD 自己更得守。
        paused = False
        probe = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", DAEMON_CONTAINER],
            capture_output=True, text=True,
        )
        if probe.returncode == 0 and probe.stdout.strip() == "true":
            subprocess.run(["docker", "stop", DAEMON_CONTAINER],
                           capture_output=True, text=True, timeout=120)
            paused = True
        check("常驻 daemon 已临时让位（同一时刻只有一个 daemon 看调度状态）",
              True, "已停容器，跑完这里会重新拉起" if paused else "没有常驻容器在跑，无需让位")
        start = datetime.now(timezone.utc).replace(tzinfo=None)
        log_path = Path("/tmp") / f"m10_daemon_{int(time.time())}.log"
        # 起之前先清场：**「同时只有一个 daemon」这件事必须由脚本保证，不能靠人手**
        # （上一轮没收干净的孙进程会让本次 tick 排队排到天荒地老，而症状长在别处）。
        reap_stray_dagster("启动前")
        check("起 daemon 之前，宿主机上没有残留的 dagster 进程（清场失败就不该往下测）",
              not stray_dagster_pids(), f"仍有 {stray_dagster_pids()}")
        # 日志必须落**文件**，不能用管道：Dagster 的 capture_logs 会起 tail 子进程继承
        # stdout，父进程退了它还握着管道写端 —— 那就是坑 20，这里不再踩第二次。
        log = log_path.open("w")
        proc = subprocess.Popen(
            [str(DAEMON_BIN), "run"],
            cwd=str(ORCHESTRATION),
            env=child_env(CONTEXTA_SCHEDULE_CRON_OVERRIDE=FAST_CRON),
            stdout=log, stderr=subprocess.STDOUT,
            # **必须自成进程组**：daemon 的 code server 是孙进程，
            # terminate 父进程之后孙进程会活着继续发心跳、继续按 cron 排 run。
            start_new_session=True,
        )
        try:
            beat = wait_for(
                lambda: db.execute(
                    "SELECT count(*) FROM daemon_heartbeats WHERE timestamp > %s", (start,)
                ).fetchone()[0] or None,
                timeout=90,
            )
            check("daemon 心跳写进了 PG（daemon_heartbeats 有新行）",
                  bool(beat), f"日志：{log_path}")

            # ---------- ④ 等一次真实 tick ----------
            # ── 先把**别人的**僵尸 run 清掉，再等 tick ──────────────────────
            # `max_concurrent_runs=1`，而收尾那段（见 finally）只取消**本轮自己造的** run。
            # 于是上一个 DoD 被打断时留下的 STARTED/QUEUED 会一直占着那个唯一的并发位，
            # 本次 tick 调度出的 run 就永远排在它后面 —— 症状出现在这里（「run 终态是 None」），
            # 病因却在上一轮。2026-12-07 全量回归就是这么红的：⑧ 个遗留 run 排着队。
            #
            # 判据：**「等不到」和「坏了」必须能分开**。等之前先确认队列是空的，
            # 否则这次等待测的是别人的残留，不是调度器。
            zombies = db.execute(
                "SELECT run_id, status FROM runs WHERE status IN ('STARTED', 'QUEUED')"
                " AND create_timestamp <= %s",
                (start,),
            ).fetchall()
            for rid, _st in zombies:
                try:
                    instance.report_run_canceled(instance.get_run_by_id(rid))
                except Exception:  # noqa: BLE001 - 清僵尸失败不该盖住真正要测的东西
                    pass
            if zombies:
                print(f"  [准备] 取消了 {len(zombies)} 个上一轮遗留的 STARTED/QUEUED run"
                      f"（否则它们会占住唯一的并发位，让本次 run 永远排队）")

            print(f"\n④ 等一次 tick（cron={FAST_CRON}，最多 {TICK_TIMEOUT} 秒）")

            def latest_tick():
                # **必须按 job_name 过滤**：加了失败告警之后，sensor 每 30 秒也往 job_ticks
                # 写一条（`Sensor function returned an empty result`，状态 SKIPPED）。
                # 不过滤的话「最新一条 tick」经常是传感器的，于是 ④ 拿到 SKIPPED + 空 run_ids，
                # 红得像「schedule 坏了」—— 这跟前面那个「断言口径错了」是同一类事故。
                return db.execute(
                    "SELECT timestamp,"
                    "       tick_body::json -> 'status' ->> '__enum__',"
                    "       tick_body::json -> 'run_ids'"
                    "  FROM job_ticks"
                    " WHERE timestamp > %s AND tick_body::json ->> 'job_name' = %s"
                    " ORDER BY id DESC LIMIT 1",
                    (start, SCHEDULE_NAME),
                ).fetchone()

            tick = wait_for(latest_tick, timeout=TICK_TIMEOUT, interval=5)
            check("到点真的产生了 tick（job_ticks 有新行）", bool(tick),
                  f"日志：{log_path}")
            if not tick:
                return 4

            # tick 行**一出现就是 STARTED**，表示 daemon 接手了、还没算完。
            # 直接读它等于赌「评估比我的轮询快」—— asset 越多这个赌越容易输
            # （2026-12-04 加了 parse/chunk 之后就这么红了一次，红得像「schedule 没调度出 run」，
            #   实际只是读得太早）。所以再等一次终态。
            def settled_tick():
                row = latest_tick()
                return row if row and row[1] != "TickStatus.STARTED" else None

            tick = wait_for(settled_tick, timeout=90, interval=3) or tick
            tick_ts, tick_status, run_ids = tick
            check("tick 结果是 SUCCESS（不是 SKIPPED/FAILURE）",
                  tick_status == "TickStatus.SUCCESS", f"实际 {tick_status}")
            run_ids = run_ids or []
            check("tick 真的调度出了一个 run（run_ids 非空）", len(run_ids) >= 1,
                  f"实际 {run_ids}")
            if not run_ids:
                return 4
            run_id = run_ids[0]

            # ---------- ⑤ run 跑完、物化的 asset 对得上 ----------
            print(f"\n⑤ 等 run {run_id[:8]} 跑完")

            def run_status():
                row = db.execute("SELECT status FROM runs WHERE run_id = %s", (run_id,)).fetchone()
                return row[0] if row else None

            final = wait_for(
                lambda: (lambda s: s if s in ("SUCCESS", "FAILURE", "CANCELED") else None)(run_status()),
                timeout=RUN_TIMEOUT, interval=4,
            )
            check(f"run 终态是 SUCCESS（不是卡在 QUEUED 或失败）",
                  final == "SUCCESS", f"实际 {final}；日志：{log_path}")
            if final != "SUCCESS":
                return 5

            records = instance.get_records_for_run(
                run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION
            ).records
            materialized = {
                rec.event_log_entry.dagster_event.asset_key.to_user_string()
                for rec in records
                if rec.event_log_entry.dagster_event
            }
            check("这次 run 物化的 asset 集合 == 期望集合",
                  materialized == EXPECTED_ASSETS,
                  f"缺 {sorted(EXPECTED_ASSETS - materialized)} / 多 {sorted(materialized - EXPECTED_ASSETS)}")
            check("探针源没被定时任务碰：raw_seed_verify 没物化",
                  not (materialized & MUST_NOT_RUN), "")

            # ── 索引：接进链的真正理由不是「省一次手动跑」，是「配对别过期」──
            # idx.index_release.data_release_id 钉的是构建时的 Nessie commit。
            # 语料变了而索引没重建时，服务照样答得好好的，只是答的是**旧版本**内容 ——
            # 不报错、不降级、无从发现。所以这里断言的是配对，不是「跑过」。
            try:
                from serve import lexical_index as _lx

                current_commit = _lx.data_release()
                with _lx.pg_conn() as pconn:
                    row = pconn.execute(
                        "SELECT index_release_id, data_release_id, chunk_count "
                        "FROM idx.index_release WHERE state = 'ready'"
                    ).fetchone()
                ready = dict(zip(("rid", "commit", "chunks"), row)) if row else None
                check("定时 run 之后索引仍有 ready 批次（没被这次 run 弄挂）",
                      ready is not None, str(ready))
                check("ready 批次的 data_release_id == 当前 Nessie main（配对没过期）",
                      bool(ready) and ready["commit"] == current_commit,
                      f"索引钉 {(ready or {}).get('commit', '')[:12]} / 当前 {current_commit[:12]}")
            except Exception as e:  # noqa: BLE001 - 查不了就当这一组失败，别吞
                check("索引配对可查（PG + Nessie 都通）", False, f"{type(e).__name__}: {e}")
        finally:
            # **杀进程组，不是杀进程**：daemon 的 code server 是孙进程，
            # `proc.terminate()` 只送信号给 daemon 自己，孙进程会活下来继续发心跳。
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except OSError:
                proc.terminate()
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:  # pragma: no cover - 兜底
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except OSError:
                    proc.kill()
            log.close()
            # run 是 daemon 拉起的子进程。daemon 一 terminate，正在跑的那个 run 就**永远停在
            # STARTED** —— 而 run_coordinator 是 max_concurrent_runs=1，于是它把之后所有
            # 定时 run 全堵在 QUEUED 里。2026-12-04 全量回归就是这么卡住的：本脚本在 tick
            # 刚起 run 时被上一处失败打断，留下一个僵尸 run，后面 17 个 run 排了一小时队，
            # 症状出现在**下一个** DoD 里（「run 终态是 None」），查了两轮才回溯到这里。
            # 所以收尾必须带走自己制造的东西：这个窗口里没跑完的 run 一律取消。
            leftover = db.execute(
                "SELECT run_id, status FROM runs"
                " WHERE status IN ('STARTED', 'QUEUED') AND create_timestamp > %s",
                (start,),
            ).fetchall()
            for rid, _ in leftover:
                try:
                    instance.report_run_canceled(instance.get_run_by_id(rid))
                except Exception:  # noqa: BLE001 - 收尾失败不该盖住真正的失败
                    pass
            if leftover:
                print(f"  （收尾：取消了 {len(leftover)} 个没跑完的 run，避免堵住队列）")
            # 再扫一遍：**这一扫不是冗余**。实测 dagster 的 code server 会自建会话
            # （`start_new_session`），所以 killpg 够不着它 —— 上面那次 killpg 是快路径，
            # 这里按进程名扫才是兜底。留下的会被**下一个** DoD 读到，
            # 而那时症状完全不像「m10 漏杀」（是「run 终态 None」）。
            reap_stray_dagster("收尾")
            # 把常驻服务还给人家。放在同一个 finally 里：中途 return 4 也必须恢复，
            # 否则一次失败的 DoD 会把生产上的定时器留在停止状态。
            if paused:
                subprocess.run(["docker", "start", DAEMON_CONTAINER],
                               capture_output=True, text=True, timeout=120)

    finally:
        # DagsterInstance 是进程级单例且带后台线程，不 dispose 脚本退不出去（上一轮踩过）
        instance.dispose()

    # ---------- ⑥ 定时跑不改坏数据 ----------
    print("\n⑥ 定时跑了一轮之后，表没被跑胖")
    dup_doc = scalar(
        "SELECT count(*) - count(DISTINCT (source_id, asset_id)) FROM iceberg.bronze.doc_asset"
    )
    dup_evt = scalar(
        "SELECT count(*) - count(DISTINCT (source_id, event_id)) FROM iceberg.bronze.record_event"
    )
    dup_sil = scalar(
        "SELECT count(*) - count(DISTINCT (source_id, tenant_id, record_id)) "
        "FROM iceberg.silver.record_current"
    )
    check("bronze.doc_asset 无重复 (source_id, asset_id)", dup_doc == "0", f"重复 {dup_doc} 行")
    check("bronze.record_event 无重复 (source_id, event_id)", dup_evt == "0", f"重复 {dup_evt} 行")
    check("silver.record_current 无重复记录", dup_sil == "0", f"重复 {dup_sil} 行")
    # ⚠️ 这里必须数 (source_id, event_id) 而不是只数 event_id：
    # event_id 由 (记录号, 事件类型, 发生时间) 派生，两个源喂同一批事件时**会算出相同的 id**
    # —— 那是契约要的。只数 event_id 会把跨源的同号事件合成一个，得到 76 vs 81 这种
    # 「bronze 比 raw 还多」的假警报（第一版就这么错的）。
    raw_evt = scalar(
        "SELECT count(*) FROM (SELECT DISTINCT source_id, event_id FROM iceberg.raw.record_event)"
    )
    bro_evt = scalar("SELECT count(*) FROM iceberg.bronze.record_event")
    check("bronze.record_event 行数 == raw 的 distinct event_id 数（重复接入被吃掉了）",
          raw_evt == bro_evt, f"raw distinct={raw_evt} / bronze={bro_evt}")

    # ---------- ⑦ 调度记忆不落本地 ----------
    print("\n⑦ 调度器的记忆不在本地")
    now_sched = sched_db.stat().st_mtime_ns if sched_db.exists() else None
    check("本地 schedules.db 的 mtime 一格没动（调度状态没往本地写）",
          sched_db_mtime is None or now_sched == sched_db_mtime,
          f"{now_sched} vs 开始时 {sched_db_mtime}"
          + ("" if sched_db_mtime is None else "（这个文件存在是切换前的遗留空库，不代表退回 SQLite）"))
    now_mtime = legacy.stat().st_mtime_ns if legacy.exists() else None
    # 基线就没有本地 runs.db（干净的 checkout）→ 这条无事可证，按通过算，
    # 否则新机器上跑 DoD 会凭空红一条。
    check("旧 runs.db 的 mtime 一格没动（daemon 没往它里面写）",
          legacy_mtime is None or now_mtime == legacy_mtime,
          f"{now_mtime} vs 开始时 {legacy_mtime}")

    # ---------- ⑧ 容器里的直连地址 ----------
    print("\n⑧ 容器里的直连地址没有落回 localhost")
    # 这条断言的形状是「从代码推出该有什么」，不是「检查我记得配了什么」。
    #
    # 2026-12-08 之前 compose 里只配了 SQLMesh 网关那两条
    # （SQLMESH__GATEWAYS__TRINO__CONNECTION__HOST），于是 bronze / silver 能过，
    # 而**直连 Trino 的 parse 步骤**在容器里连 localhost:8080 被拒：
    # 宿主机 `make orchestrate` 全绿，容器整点 run 红在 `parse_doc_asset`，
    # 报 `TrinoConnectionError: Connection refused` —— 报错长得像数据问题。
    #
    # 根因不是「忘了一个变量」，是**两个仓用了两个名字**：
    #   parse/run.py（已迁到 data-platform）→ CONTEXTA_TRINO_HOST
    #   data-platform/serve/*.py  → TRINO_HOST
    # 而网关只管 SQLMesh 自己那条通道，一条直连都不覆盖。清单式检查记不住这件事，
    # 扫代码能：**将来谁再新增一个直连点，这里会自动把它算进来**。
    localhost_default = re.compile(
        r'os\.environ\.get\(\s*"([A-Z_]+)"\s*,\s*'
        r'"(localhost[^"]*|http://localhost[^"]*)"\s*\)'
    )
    scan_roots = [
        PLATFORM / "serve", PLATFORM / "orchestration",
        PLATFORM / "parse", PLATFORM / "ingest", PLATFORM / "lakehouse",
    ]
    need: dict[str, list[str]] = {}
    for root in scan_roots:
        if not root.is_dir():
            continue
        for py in sorted(root.rglob("*.py")):
            text = py.read_text(encoding="utf-8", errors="ignore")
            for m in localhost_default.finditer(text):
                need.setdefault(m.group(1), []).append(py.name)
    # 扫描器自己空转的话，下面两条会「因为什么都没扫到」而全绿 —— 先证它在干活。
    check("扫得出「默认 localhost」的变量（扫描器不是空转的）", len(need) >= 3,
          f"扫到 {sorted(need)}")

    compose_doc = yaml.safe_load(COMPOSE.read_text(encoding="utf-8")) or {}
    daemon_env = ((compose_doc.get("services") or {}).get("dagster-daemon") or {}).get(
        "environment") or {}
    missing = sorted(v for v in need if v not in daemon_env)
    check("每个「默认 localhost」的变量都在 daemon 容器里被覆盖", not missing,
          f"缺 {missing} —— 容器里会连 localhost，而那是容器自己" if missing
          else f"{len(need)} 个：{sorted(need)}")
    # 「配了但配成 localhost」和「没配」在容器里是同一个后果，所以分开查一遍。
    leaked = {v: daemon_env[v] for v in need if v in daemon_env and "localhost" in str(daemon_env[v])}
    check("覆盖的值里没有 localhost（配错和没配同罪）", not leaked, str(leaked))

    # 汇总交给 `main()`：它要等 `_restore()` 那条断言跑完才数得对。
    # 留在这里的话，输出会是「20/20 通过」而紧接着一行「⚠ 收尾失败」——
    # 同一个屏幕上一半说全过一半说没退回去，比多改一行代码贵得多。
    return 4 if any(not ok for _, ok, _ in results) else 0


if __name__ == "__main__":
    sys.exit(main())
