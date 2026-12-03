"""调度到底在不在跑 —— 查 PG，不看进程名。

为什么要有这个：`ps | grep dagster` 是个骗人的答案。`dagster dev` 自带一个 daemon，
手工起 `dagster-daemon run` 又是一个，两者在进程表里长得一模一样。真正的证据只有两条：
**心跳有没有在跳、schedule 有没有产生 tick**。run storage 搬到 PG 之后，这两样都在
`dagster` 库里 —— 它们就是唯一的真相。

    make daemon-status

顺带看一**眼库里生效的 cron**：那是 daemon 真正拿来算时间的值，和代码里写的可能不一样
（`CONTEXTA_SCHEDULE_CRON_OVERRIDE` 被设过的话）。两边都打出来，不一致一眼可见。

退出码：0 = 心跳新鲜；1 = 没有新鲜心跳（或连不上库）。
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLATFORM))

# 复用编排层的 DAGSTER_HOME 准备逻辑（含两份 yaml 的软链）。这段 import 有副作用，
# 正好也是要的：任何入口都拿到同一份配置。顺手把「代码里声明了什么」一起读出来对照。
import definitions  # noqa: E402,F401

# 心跳新鲜度门槛。daemon 默认心跳间隔十五秒左右，给到 60 秒已经很宽：
# 超了就是「它没在跑」，不是「它慢了一点」。
HEARTBEAT_FRESH_SECONDS = 60


def conn() -> psycopg.Connection:
    return psycopg.connect(
        host="localhost",
        port=5432,
        user=os.environ.get("DAGSTER_DB_USER", "contexta_dagster"),
        password=os.environ["DAGSTER_DB_PASSWORD"],
        dbname=os.environ.get("DAGSTER_DB_NAME", "dagster"),
        autocommit=True,
    )


def main() -> int:
    try:
        db = conn()
    except KeyError:
        print("[FATAL] 缺 DAGSTER_DB_PASSWORD —— 用 make daemon-status（它会带上 .env）")
        return 1
    except psycopg.Error as e:
        print(f"[FATAL] 连不上 dagster 库：{e}")
        return 1

    with db:
        print("① daemon 心跳（表 daemon_heartbeats）")
        # 年龄在 SQL 里算。**不要在 Python 里拿 datetime.now() 去减**：库里存的是 UTC 的
        # naive timestamp，.now() 是本机时区 —— 差 8 小时，会把「刚停的 daemon」显示成
        # 「八小时前」。第一版就这么显示错过，而且看着特别像真的。
        beats = db.execute(
            "SELECT daemon_type, daemon_id, max(timestamp) AS last,"
            "       EXTRACT(EPOCH FROM ((now() AT TIME ZONE 'UTC') - max(timestamp)))::int AS age"
            "  FROM daemon_heartbeats GROUP BY 1, 2 ORDER BY 4"
        ).fetchall()
        alive = False
        if not beats:
            print("   （一条心跳都没有 —— daemon 从来没起过，或起过就再没来过）")
        for dtype, did, last, age in beats:
            fresh = age <= HEARTBEAT_FRESH_SECONDS
            alive = alive or fresh
            print(f"   {'●' if fresh else '○'} {dtype:22} {did[:12]}  "
                  f"{age:5d} 秒前{'（活着）' if fresh else '（过期：daemon 已经停了）'}")

        print("\n② 代码里声明的 schedule（definitions.py）")
        for sched in definitions.defs.schedules:
            print(f"   {sched.name:24} cron={sched.cron_schedule!r:14} "
                  f"tz={sched.execution_timezone:14} 默认状态={sched.default_status.value}"
                  f"  job={sched.job.name}")

        print("\n③ PG 里调度器**实际生效**的状态（表 jobs）")
        rows = db.execute(
            "SELECT status,"
            "       coalesce(job_body::json -> 'job_specific_data' ->> 'cron_schedule', '—') AS cron,"
            "       job_body::json -> 'job_specific_data' ->> 'last_iteration_timestamp' AS iter"
            "  FROM jobs ORDER BY 1"
        ).fetchall()
        if not rows:
            print("   （没有登记任何调度器 —— daemon 还没把这批定义加载进去）")
        for status, cron, last_iter in rows:
            when = (
                datetime.fromtimestamp(float(last_iter), tz=timezone.utc).astimezone()
                .strftime("%Y-%m-%d %H:%M:%S")
                if last_iter else "—"
            )
            # DECLARED_IN_CODE 不是「没开」：意思是「用户没显式 start/stop 过，按代码里的
            # default_status 跑」。光看这个名字会误判成停着的。
            note = "（按代码默认，等价于 RUNNING）" if status == "DECLARED_IN_CODE" else ""
            print(f"   {status:18} 生效 cron={cron!r:14} 上次计算 {when}{note}")

        print("\n④ 最近 tick（表 job_ticks，倒序前 5 条）")
        ticks = db.execute(
            "SELECT timestamp,"
            "       coalesce(tick_body::json -> 'status' ->> '__enum__', '?') AS st,"
            "       coalesce(tick_body::json ->> 'job_name', '?') AS job_name,"
            "       coalesce(tick_body::json ->> 'run_ids', '[]') AS run_ids"
            "  FROM job_ticks ORDER BY timestamp DESC, id DESC LIMIT 5"
        ).fetchall()
        if not ticks:
            print("   （还没有 tick —— 到点了没被触发，第一件要查的是 daemon 在不在跑）")
        for ts, st, job_name, run_ids in ticks:
            print(f"   {ts:%Y-%m-%d %H:%M:%S}  {st:12} {job_name:12} runs={run_ids}")

        print()
        if not alive:
            print("结论：没有新鲜的 daemon 心跳 —— 定时任务**不会**跑。起一个："
                  "另开终端 `make dagster-daemon`（或 `make dagster`，它自带 daemon）")
            return 1
        print("结论：daemon 活着，调度器按上面的 cron 在跳。")
        return 0


if __name__ == "__main__":
    sys.exit(main())
