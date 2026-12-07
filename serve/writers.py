"""谁可能在回滚窗口里写 Nessie / idx。**只读，不改任何调度状态。**

## 为什么需要这个模块

坑 76：2026-12-07 第一次真跑三件套，回滚完成 **4 秒后**，dagster 的定时作业把
Nessie main 又推回去了，而回滚报告写着 `complete`。

回滚本身没写错。错在它**不知道自己站在一个有写入者的窗口里**：三件套退的是「此刻」，
而此后每个整点都有人把它刚退下去的那一格推回来。所以「回滚成功」这句话有一个从未
被检查过的隐含前提 —— 窗口里没有别的写入者。

这个模块只回答一个问题：**现在有没有人（或马上会有人）在写？** 它不负责拦住谁，
也不负责停掉谁 —— 拒绝还是不拒绝，是 `rollback.py` 的判断。

## 三个判据，一个结论

| 判据 | 从哪读 | 含义 |
|---|---|---|
| 进行中的 run | `run_storage`：QUEUED / STARTING / STARTED / CANCELING | **正在写**。硬冲突 |
| SCHEDULER 心跳 | `get_daemon_heartbeats()['SCHEDULER'].timestamp` | daemon 活着 = 整点会排新 run |
| schedule 状态 | `all_instigator_state()`，只取 `InstigatorType.SCHEDULE` | **不是 STOPPED 就会跑** |

### 第三条是最容易判错的那条

`ingest_all_hourly` 此刻的状态是 `DECLARED_IN_CODE`，**不是 `RUNNING`**。
按字面读，「没启动」像是「不会跑」；但它每小时都在跑 —— `DECLARED_IN_CODE` 的语义是
「代码里声明了，由 daemon 决定何时执行」，对「会不会跑」的回答和 `RUNNING` 完全一样。

所以判据必须是 `status != STOPPED`。写成 `status == RUNNING` 的话，这道门在本地
**永远不响** —— 而本地就是它唯一在用的环境。顺带一提，README 里那句
「默认状态 RUNNING，不用记得去按开关」也不准：真正的默认是 `DECLARED_IN_CODE`。

### sensor 不参与这条判据

`alert_on_run_failure` 是 SENSOR，它触发时会产生 run —— 那已经在第一条判据里被抓到了。
把 sensor 也算进「会写」，只会让「有没有在写」这个问题在大多数时候答成「有」，
而一个永远说有写入者的门，等于没有门。

## 读不到时不拒绝，但必须留痕

`probe()` 可能什么都读不到（平台没起 / `DAGSTER_HOME` 不对 / 连不上 PG）。
这种情况一律 `verdict=UNKNOWN`：

  · **不拒绝回滚** —— 连体检都读不到的时候，多半是整个平台没起，那时也没有写入者；
    强行拒绝等于让「平台没起时连回滚都做不了」；
  · **但报告里明写这一项没看成**。

「没看成」和「看过了，没有」必须是两句话。这是这个项目里反复出现的那条线：
`unlabeled` 不进分母、`insufficient_evidence` 不是 pass、`warn` 不是通过。
把它们合成一句「没问题」，就是拿「不知道」冒充「知道」。
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for _p in (str(PLATFORM), str(CTX / "data-model")):
    if _p not in sys.path:
        sys.path.insert(0, _p)


# 心跳多久算「还在」。Dagster daemon 默认 15 秒一次，120 秒是 8 个周期。
# 为什么不取紧一点：判死的后果是「这道门不响」，是**静默的漏**；
# 判活的后果只是「白警告一次」，而警告会写在报告里，看得见。
# 两个方向的代价不对称，所以往松的一边取。
STALE_SECS = 120.0

BUSY = "busy"            # 有 run 正在跑 —— 硬冲突
WAITING = "queued"       # 队列里有 run 在等：还没写，但会逐个开跑
SCHEDULED = "scheduled"  # 此刻没有 run，但整点会来一个
STALE = "stale"          # 心跳过期：daemon 可能正在重启，回来就会写
IDLE = "idle"            # 没人会写
UNKNOWN = "unknown"      # 读不到 —— 这一项**没看成**，不等于「没有写入者」

# ── QUEUED 为什么不进 BUSY ──────────────────────────────────────────────
# 这是跑 m25 时撞出来的：整点 daemon 排了一个 run，在 `QUEUED → STARTED`
# 之间有那么几十秒，而回滚恰好落在那几十秒里，于是被 own 的门挡住 —— 挡得没错，
# 但**结论错了**：排队中的 run 一行数据都还没写。
#
# 更要命的是队列会堵（`max_concurrent_runs=1`，坑 80 记过「只进不出」）：
# 一个卡住的 QUEUED 如果算硬冲突，回滚就**永远做不了** —— 用一个「以防万一」
# 把最需要恢复的动作锁死，比不检查更糟。
#
# 所以它单独一档：不算「正在写」，但也不是「没人写」。处置是去看队列里是什么。
_INFLIGHT = {"STARTING", "STARTED", "CANCELING"}
_QUEUED = {"QUEUED"}

# schedule 的三种「会跑」。判据写 `!= STOPPED` 的等价形式，这里列全是为了
# 让读的人看见 `DECLARED_IN_CODE` 确实在里面 —— 它不是个意外。
_WILL_RUN = {"RUNNING", "DECLARED_IN_CODE", "AUTOMATICALLY_RUNNING"}


def classify(*, runs, heartbeat_age, schedules) -> dict:
    """三堆事实 → 一个结论。**不碰 Dagster、不碰时钟**，所以能拿构造输入验。

    runs           [{"run_id": str, "status": str, "job_name": str}]
    heartbeat_age  距最后一次 SCHEDULER 心跳多少秒；None = 从来没有过心跳记录
    schedules      [{"name": str, "status": str}]，只含 schedule（不含 sensor）

    为什么抽成纯函数：判定的对错和「这台机器此刻有没有 run 在跑」是两件事。
    混在一起写的话，想验「busy 会不会拒绝」就必须真的起一个 run —— 那要么很慢，
    要么最后没人验。README 的「判定逻辑要抽成纯函数」说的就是这个。
    """
    inflight = [r for r in runs if r.get("status") in _INFLIGHT]
    queued = [r for r in runs if r.get("status") in _QUEUED]
    will = [s for s in schedules if s.get("status") in _WILL_RUN]
    names = [s["name"] for s in will]

    base = {
        "runs": inflight,
        "queued": queued,
        "heartbeat_age": heartbeat_age,
        "schedules": schedules,
        "will_write": names,
    }

    if inflight:
        who = ", ".join(f"{r['job_name']}({r['status']})" for r in inflight[:3])
        more = "" if len(inflight) <= 3 else f" 等 {len(inflight)} 个"
        return {**base, "verdict": BUSY,
                "detail": f"有 {len(inflight)} 个 run 正在跑：{who}{more}",
                "advice": "等它跑完再回滚；要强行打断用 `dagster run terminate <run_id>`，"
                          "打断之后它会走上失败分支（重试 / 告警都会响）"}

    if queued:
        who = ", ".join(f"{r['job_name']}" for r in queued[:3])
        more = "" if len(queued) <= 3 else f" 等 {len(queued)} 个"
        return {**base, "verdict": WAITING,
                "detail": f"队列里有 {len(queued)} 个 run 在等：{who}{more} —— "
                          f"它们一行都还没写，但会逐个开跑",
                "advice": "先看排的是什么（`dagster run list`）；队列堵住时它可能永远不开跑，"
                          "那就 `dagster run terminate <run_id>` 清掉再回滚 —— "
                          "**不阻断回滚**，因为它还没写任何东西"}

    if heartbeat_age is None:
        return {**base, "verdict": IDLE,
                "detail": "没有 SCHEDULER 心跳，也没有进行中的 run —— 窗口里没有写入者",
                "advice": ""}

    if heartbeat_age > STALE_SECS:
        return {**base, "verdict": STALE,
                "detail": f"SCHEDULER 最后一次心跳在 {heartbeat_age:.0f}s 前"
                          f"（阈值 {STALE_SECS:.0f}s）—— daemon 可能正在重启",
                "advice": "先确认 daemon 状态（`make daemon-status`）；"
                          "要稳的话 `docker stop ctx-dagster-daemon` 之后再回滚 —— "
                          "它 `restart: unless-stopped`，容器自己回来时可能就是整点"}

    if will:
        return {**base, "verdict": SCHEDULED,
                "detail": f"SCHEDULER 心跳 {heartbeat_age:.0f}s 前还在，"
                          f"且 {', '.join(names)} 不是 STOPPED —— 下一个整点会写 main",
                "advice": "本地手法是 `docker stop ctx-dagster-daemon`；"
                          "不停也能回滚，但报告会把这条警告带上"}

    return {**base, "verdict": IDLE,
            "detail": f"SCHEDULER 活着（心跳 {heartbeat_age:.0f}s）"
                      f"但所有 schedule 都是 STOPPED —— 没人会写",
            "advice": ""}


def _unknown(err: str) -> dict:
    return {
        "verdict": UNKNOWN,
        "runs": [],
        "queued": [],
        "heartbeat_age": None,
        "schedules": [],
        "will_write": [],
        "detail": f"读不到 Dagster：{err}",
        # 这句话是给人读的，也是给以后的自己读的：UNKNOWN **不是**「没有写入者」。
        "advice": "这一项没看成。回滚照常进行，但报告里会写明窗口状态未知 —— "
                  "别把「没报错」当成「没人写」",
    }


def _ensure_home() -> None:
    """Makefile 里每个 dagster 目标都显式传了 DAGSTER_HOME，但 `svc-rollback` 没有。

    不设的话 `DagsterInstance.get()` 会去 `~/.dagster` 找一个空的 run storage，
    然后自信地告诉你「没有进行中的 run」—— 一个**看起来成功**的错误答案，
    正是这个项目最怕的那种。所以这里补一次，只在没设的时候补。
    """
    if os.environ.get("DAGSTER_HOME"):
        return
    cand = PLATFORM / ".dagster"
    if (cand / "dagster.yaml").exists():
        os.environ["DAGSTER_HOME"] = str(cand)


def probe() -> dict:
    """读真 Dagster。只读；读不到返回 UNKNOWN，不抛异常。"""
    try:
        import dagster as dg  # noqa: E402 - 放这里：没装 dagster 的环境（单仓 checkout）也能 import 本模块
        from dagster._core.storage.dagster_run import DagsterRunStatus, RunsFilter  # noqa: E402
    except Exception as e:  # noqa: BLE001
        return _unknown(f"import dagster 失败：{type(e).__name__}: {e}")

    _ensure_home()
    inst = None
    try:
        inst = dg.DagsterInstance.get()
        statuses = [DagsterRunStatus.QUEUED, DagsterRunStatus.STARTING,
                    DagsterRunStatus.STARTED, DagsterRunStatus.CANCELING]
        runs = [
            {"run_id": r.run_id, "status": r.status.name, "job_name": r.job_name}
            for r in inst.get_runs(RunsFilter(statuses=statuses))
        ]
        hb = (inst.get_daemon_heartbeats() or {}).get("SCHEDULER")
        age = (time.time() - hb.timestamp) if hb else None
        schedules = [
            {"name": s.instigator_name, "status": s.status.name}
            for s in inst.all_instigator_state()
            if "SCHEDULE" in str(getattr(s, "instigator_type", ""))
        ]
        return classify(runs=runs, heartbeat_age=age, schedules=schedules)
    except Exception as e:  # noqa: BLE001
        return _unknown(f"{type(e).__name__}: {e}")
    finally:
        # DagsterInstance 是**进程级单例**，它自己带后台线程。不 dispose 脚本退不出去
        # —— m10 在这上面踩过一次，代价是「run 终态是 None」那种查不出病因的红。
        if inst is not None:
            try:
                inst.dispose()
            except Exception:  # noqa: BLE001
                pass


def summary_line(w: dict) -> str:
    """一行给人看的结论。报告和 CLI 共用，避免两处措辞走散。"""
    tag = {
        BUSY: "有人正在写",
        WAITING: "队列里有人在等（还没写）",
        SCHEDULED: "整点会有人写",
        STALE: "写入者状态不明（daemon 可能正在重启）",
        IDLE: "窗口里没有写入者",
        UNKNOWN: "窗口状态没看成",
    }.get(w["verdict"], w["verdict"])
    return f"{tag} —— {w['detail']}"


def main(argv: list[str] | None = None) -> int:
    import argparse
    import json

    ap = argparse.ArgumentParser(description="回滚窗口体检：谁可能在写 Nessie / idx")
    ap.add_argument("--json", action="store_true", help="机器读的完整结构")
    args = ap.parse_args(argv)

    w = probe()
    if args.json:
        print(json.dumps(w, ensure_ascii=False, indent=2))
    else:
        print(f"窗口：{summary_line(w)}")
        if w.get("advice"):
            print(f"建议：{w['advice']}")
        if w["verdict"] in (SCHEDULED, STALE, UNKNOWN):
            # 这三种都**不阻断**回滚，但每一种都有自己的代价，所以各说一句。
            print("注意：这不阻断回滚，但回滚报告会带上这一条。")
    # 退出码：只有 BUSY 是 1。UNKNOWN 也是 0 —— 它不是一个「坏」的状态，
    # 它是一个「没看成」的状态，用非零退出码表达会把两者混成一个。
    return 1 if w["verdict"] == BUSY else 0


if __name__ == "__main__":
    raise SystemExit(main())
