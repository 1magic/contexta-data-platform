"""失败告警：把「一次失败的 run」变成一条**能投递出去、也能被断言**的记录。

存在理由：`make verify` 全绿只证明「今天跑的时候是对的」。上了定时之后，真正会伤人的
是**没人看着的那一次失败** —— 上游资料库挂了、PG 抖了一下、state 库被锁，run 红了，
然后什么都没有发生：没有重试，没有通知，第二天的表还是昨天的数据，而盘里看起来一切正常。
这是整个项目里唯一一种「悄无声息地错」的故障，所以它单独成模块。

## 为什么拆成「取数 / 投递」两个纯函数，而不是直接写在 sensor 里

Dagster 的 `run_failure_sensor` 只给一个 `context`，而这个版本的 dagster 1.13 **没有公开的
`build_run_failure_sensor_context`** —— 想测 sensor 函数本身，就得伪造一个 context，那测的
是伪造品。所以：

  · `from_instance(instance, run_id)` —— 拿真实 instance 和真实 run_id 取数，可在 DoD 里
    拿一次真失败的 run 直接调用；
  · `deliver(alert, ...)` —— 落文件 + 可选 webhook，纯输入输出，可单独断言；
  · sensor 只剩两行胶水：取数 → 投递。

这和 definitions.py 里 `_silver_decide` 是同一个理由（那里也是为了「兜底分支平时跑不到、
但必须有证据」才抽成纯函数的）。**能测的逻辑，不要放在只有起 run 才走得到的地方。**

## 为什么投递失败不抛异常

告警通道自己挂了（webhook 502、DNS 不通）时抛异常，只会让 sensor 也红一次，
然后你在「两个失败」里找原因 —— 而真正该修的上游反而被埋了。所以投递失败只记录，
返回值里带上 `webhook` 字段的结果，DoD 用它断言「话说出去没有」。
"""

import json
import os
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve()
PLATFORM = HERE.parents[1]
DAGSTER_HOME = Path(os.environ.get("DAGSTER_HOME") or (PLATFORM / ".dagster"))

# 告警落到哪：默认在 .dagster/ 下，和 run 历史同一个「运行态」区域，不进版本库。
# 不放进 data-model：告警是控制面的事，跟数据无关（两仓定界）。
DEFAULT_ALERT_FILE = DAGSTER_HOME / "alerts" / "failures.jsonl"

# webhook 的载荷格式。三个 IM 的入站机器人各要一套外壳，实测差异在这儿：
#   · 企业微信群机器人：{"msgtype": "text", "text": {"content": "..."}}
#   · 飞书自定义机器人：{"msg_type": "text", "content": {"text": "..."}}
#   · Slack incoming webhook / 自建服务：{"text": "..."}
# 默认 text：最通用，自建一个接收端就能收，不绑定任何一家。
WEBHOOK_FORMATS = ("text", "wecom", "feishu")


@dataclass
class FailureAlert:
    """一条失败告警。字段只留「值班的人第一时间要看的」那几样。"""

    run_id: str
    job_name: str
    failed_steps: list[str] = field(default_factory=list)
    error: str = ""
    started_at: str = ""
    ended_at: str = ""
    when: str = ""

    def summary(self) -> str:
        steps = "、".join(self.failed_steps) if self.failed_steps else "(未记录到失败步骤)"
        lines = [
            f"[Contexta] 编排失败：{self.job_name}",
            f"失败步骤：{steps}",
        ]
        if self.error:
            # 只截第一段：Dagster 的失败信息经常带一整个堆栈，IM 里刷屏没人看。
            first = self.error.strip().splitlines()[0]
            lines.append(f"原因：{first[:300]}")
        lines.append(f"run_id：{self.run_id}")
        lines.append(f"时间：{self.when}")
        return "\n".join(lines)

    def to_dict(self) -> dict:
        return asdict(self)


def _iso(ts: float | None) -> str:
    """Dagster 的时间戳是 epoch 秒。转成本地时区的可读串 —— 值班的人看的是本地时间。"""
    if not ts:
        return ""
    return datetime.fromtimestamp(ts).astimezone().strftime("%Y-%m-%d %H:%M:%S%z")


def from_instance(instance, run_id: str) -> FailureAlert | None:
    """从真实 instance 取出一条告警。**run 没失败就返回 None。**

    那个 None 不是防御性代码，是主逻辑：sensor 有可能被重放/重触发，
    而「重放一次的副作用是多发一条『失败』通知」比漏发更难解释。
    真正判定「该不该告警」的地方只有这一处 —— run 的最终状态。
    """
    from dagster import DagsterRunStatus, RunsFilter

    run = instance.get_run_by_id(run_id)
    if run is None:
        return None
    if run.status != DagsterRunStatus.FAILURE:
        return None

    # 时间从 RunRecord 取，不从 DagsterRun 取 —— 1.13 的 DagsterRun 上**没有**
    # start_time / create_timestamp 这两个属性（实测 AttributeError），
    # 它们在 RunRecord 上。这个坑值得记一句：报错是「属性不存在」，
    # 而直觉会让人去怀疑 run 是不是没加载，方向全错。
    start_ts = end_ts = None
    try:
        records = instance.get_run_records(filters=RunsFilter(run_ids=[run_id]))
        if records:
            start_ts, end_ts = records[0].start_time, records[0].end_time
    except Exception:  # noqa: BLE001 - 时间只是给人看的，取不到不影响告警本身
        pass

    # 失败在哪个 step：资产名就是 step key（asset 物化一步一个 step key），
    # 所以这里拿到的直接就是「哪个源 / 哪张表」。
    failed_steps = sorted(
        s.step_key
        for s in instance.get_run_step_stats(run_id)
        if str(getattr(s.status, "value", s.status)) == "FAILURE"
    )

    error = ""
    try:
        from dagster._core.events import DagsterEventType

        records = instance.get_records_for_run(run_id, of_type=DagsterEventType.RUN_FAILURE).records
        if records:
            # 三层 getattr：1.13 的 EventLogRecord 接口在版本之间挪过位置
            # （.event → .dagster_event → .event_log_entry.dagster_event），
            # 直接取属性会在小版本升级时炸，而这段代码的价值远不值那个炸。
            entry = getattr(records[-1], "event_log_entry", None)
            event = getattr(entry, "dagster_event", None)
            error = getattr(event, "message", "") or ""
    except Exception:  # noqa: BLE001 - 取不到原因不能影响「发不发告警」这件事
        error = ""

    return FailureAlert(
        run_id=run_id,
        job_name=run.job_name or "",
        failed_steps=failed_steps,
        error=error,
        started_at=_iso(start_ts),
        ended_at=_iso(end_ts),
        when=_iso(end_ts or start_ts),
    )


def _post(webhook: str, body: dict) -> str:
    """POST 一次。返回一句人能读的结果，**从不抛异常**（理由见文件头）。"""
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        webhook, data=data, method="POST",
        headers={"Content-Type": "application/json; charset=utf-8"},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return f"sent:{resp.status}"
    except urllib.error.HTTPError as e:
        return f"http-error:{e.code}"
    except Exception as e:  # noqa: BLE001 - 网络/DNS/超时都走这里
        return f"error:{type(e).__name__}"


def deliver(
    alert: FailureAlert,
    *,
    path: Path | str | None = None,
    webhook: str | None = None,
    fmt: str | None = None,
) -> dict:
    """落文件 +（可选）推 webhook。返回投递结果，给 DoD 断言用。

    文件是**总是**写的，webhook 是**可选**的 —— 这不是二选一：
    文件是「事后能查」的地面真相（IM 消息会被刷掉、会被撤回、公司换了群就没了），
    webhook 是「当场能被看见」的那条路。两条都要有，缺一条就有一类失败看不见。
    """
    path = Path(path or os.environ.get("CONTEXTA_ALERT_FILE") or DEFAULT_ALERT_FILE)
    webhook = webhook if webhook is not None else os.environ.get("CONTEXTA_ALERT_WEBHOOK", "")
    fmt = (fmt or os.environ.get("CONTEXTA_ALERT_WEBHOOK_FORMAT") or "text").lower()

    text = alert.summary()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(
            {"text": text, **alert.to_dict(), "logged_at": datetime.now(timezone.utc).isoformat()},
            ensure_ascii=False,
        ) + "\n")

    result = {"file": str(path), "webhook": "skipped", "format": fmt}

    if webhook:
        if fmt == "wecom":
            body = {"msgtype": "text", "text": {"content": text}}
        elif fmt == "feishu":
            body = {"msg_type": "text", "content": {"text": text}}
        else:
            body = {"text": text, "alert": alert.to_dict()}
        result["webhook"] = _post(webhook, body)

    return result
