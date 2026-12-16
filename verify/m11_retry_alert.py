"""M11 DoD：失败之后会怎样 —— 重试够不够、失败了有没有人知道。

这一项和前面十一项的区别：前面每一组都在验「对的时候是对的」，这一组验的是
**错的时候会发生什么**。上了定时之后，唯一会悄无声息伤人的故障就是「run 红了，
然后什么都没有发生」——第二天的表还是昨天的，而盘里看起来一切正常。

所以每组都要一条**配置伪造不出来**的证据（m9 的教训：dagster.yaml 写着 PG、
实际退回 SQLite，DoD 照样全绿）：

  ① 策略挂在 asset 上 —— 读的是 Dagster 解析后的 asset 定义对象（`node_def.retry_policy`），
                        不是 grep 源码。改配置不生效，这条立刻红。
  ② 重试真发生过       —— 真跑一次注入失败的 run，然后看 `run_step_stats` 的 attempts，
                        再看 PG 里 `STEP_UP_FOR_RETRY` 的条数。两个独立来源互证：
                        只写 RetryPolicy 是不会让库里多出 STEP_UP_FOR_RETRY 的。
  ③ 失败 run 产告警    —— 取数用的是**真实 run_id + 真实 instance**，不是伪造的 sensor context
                        （1.13 没有 build_run_failure_sensor_context，伪造出来的是取景框里的证据）。
  ④ 成功 run 不产告警  —— 同一个函数、同一个 instance，喂一个成功 run，必须返回 None。
                        这条防的是「反正每次 run 都发一条」式的假告警。
  ⑤ webhook 真发出去   —— 本地起一个接收端，断言它收到了；顺带验企业微信那种外壳。
                        「消息发出去了」只有接收端能作证，deliver 的返回值自己说了不算。
  ⑥ 告警通道挂了不炸   —— 连不上照样落文件、返回 error 而不是抛异常。
                        告警通道自己坏掉时把 sensor 也弄红，等于让真故障埋进二次故障里。

## 为什么②要真跑一次失败（要 40 秒）

`RetryPolicy(max_retries=2)` 是声明，不是证据。真实重试会在 run 里留下
`STEP_UP_FOR_RETRY` 事件和 `attempts=3` 的统计；不真跑，就只能拿源码证明源码。
代价是这条 DoD 每次跑 40 秒左右（3 次尝试 + 10s/20s 退避），这是它的成本，不省。

退出码：
  0  全过
  3  连不上 PG / Dagster 实例起不来
  4  DoD 有条目没通过
  5  注入失败的 run 没有按预期失败（退出码不是 5）
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
ORCH = PLATFORM / "orchestration"
RUN_PY = ORCH / "run.py"
DAGSTER_HOME = PLATFORM / ".dagster"

# 探针源：它装的是 DoD 写进去的测试对象，不进定时任务，拿它造失败不会污染真链路。
SOURCE = "seed_verify"
WANT_RETRIES = 2          # definitions.py 里 RetryPolicy(max_retries=2)
WANT_ATTEMPTS = WANT_RETRIES + 1

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def child_env() -> dict[str, str]:
    env = dict(os.environ)
    env["DAGSTER_HOME"] = str(DAGSTER_HOME)   # Dagster 只认绝对路径
    return env


def ctrl_conn() -> psycopg.Connection:
    """用控制面自己的角色连 dagster 库 —— 超级用户连得进去什么都证明不了。"""
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user="contexta_dagster",
        password=os.environ.get("DAGSTER_DB_PASSWORD", "contexta_dagster_dev"),
        dbname="dagster",
        autocommit=True,
    )


def latest_run(conn: psycopg.Connection, status: str | None = None) -> str | None:
    if status:
        row = conn.execute(
            "SELECT run_id FROM runs WHERE status = %s ORDER BY create_timestamp DESC LIMIT 1",
            (status,),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT run_id FROM runs ORDER BY create_timestamp DESC LIMIT 1"
        ).fetchone()
    return row[0] if row else None


def run_failing_chain() -> tuple[int, str]:
    """跑一次**必定失败**的编排链。输出落文件，不接管道 —— 这是坑 20。

    坑 20：Dagster 的 capture_logs 会起 `tail -F` 子进程并把 stdout 接过去，
    父进程退了它还在握着管道写端，`communicate()` 永远等不到 EOF。
    所以这里把子进程输出直接写进临时文件，父进程不去读那个管道。
    """
    raw = f"raw_{SOURCE}"
    with tempfile.NamedTemporaryFile("w+", suffix=".log", delete=False) as fh:
        log_path = fh.name
        proc = subprocess.run(
            [sys.executable, str(RUN_PY), "--source", SOURCE,
             "--ignore-cursor", "--inject-failure", "record"],
            env=child_env(), cwd=str(PLATFORM),
            stdout=fh, stderr=subprocess.STDOUT,
        )
    return proc.returncode, log_path


def _free_port() -> int:
    """拿一个当前没人监听、但**确实曾经存在**的端口号（用来模拟「通道挂了」）。"""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _Sink(BaseHTTPRequestHandler):
    """本地 webhook 接收端。只收一条，收到就存下来。"""

    received: list[tuple[str, dict]] = []

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 的接口名
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n).decode("utf-8")
        try:
            _Sink.received.append((self.path, json.loads(body)))
        except json.JSONDecodeError:
            _Sink.received.append((self.path, {"_raw": body}))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args) -> None:   # 别把 http.server 的访问日志混进 DoD 输出
        return


def main() -> int:
    if not RUN_PY.exists():
        print(f"[FATAL] 找不到 {RUN_PY}")
        return 3

    try:
        conn = ctrl_conn()
    except psycopg.Error as e:
        print(f"[FATAL] 连不上 dagster 库：{e}")
        return 3

    sys.path.insert(0, str(ORCH))
    os.environ.setdefault("DAGSTER_HOME", str(DAGSTER_HOME))
    import alerts  # noqa: E402
    import definitions as orc  # noqa: E402
    from dagster import DagsterInstance  # noqa: E402

    print("\n① 重试策略真的挂在 asset 上（读的是定义对象，不是源码）")
    missing, wrong = [], []
    for asset_def in orc._ALL:
        name = asset_def.key.to_user_string()
        policy = getattr(asset_def.node_def, "retry_policy", None)
        if policy is None:
            missing.append(name)
        elif policy.max_retries != WANT_RETRIES:
            wrong.append(f"{name}={policy.max_retries}")
    total = len(orc._ALL)
    check(f"全部 {total} 个 asset 都挂了重试策略", not missing,
          f"没挂的：{missing}" if missing else "")
    check(f"重试次数都是 {WANT_RETRIES}（含首发共 {WANT_ATTEMPTS} 次尝试）", not wrong,
          f"不对的：{wrong}" if wrong else "")
    # 三类 asset 是三个独立工厂，只给其中一类加策略的话，上面两条照样绿（只要那类全加）。
    groups = {("raw" if a.key.to_user_string().startswith("raw_")
               else "bronze" if a.key.to_user_string().startswith("bronze_") else "silver")
              for a in orc._ALL
              if getattr(a.node_def, "retry_policy", None) is not None}
    check("raw / bronze / silver 三类都覆盖到了（不是只给其中一类加）",
          groups == {"raw", "bronze", "silver"}, f"覆盖到的：{sorted(groups)}")

    print("\n② 真跑一次注入失败的 run —— 看它到底重试了几次")
    code, log_path = run_failing_chain()
    log_tail = ""
    try:
        log_tail = "\n".join(Path(log_path).read_text(errors="replace").strip().splitlines()[-4:])
    except OSError:
        pass
    check("注入失败的 run 以退出码 5 结束（run.py 的「链失败」约定）", code == 5,
          f"实际 {code}；末尾：{log_tail}")

    run_id = latest_run(conn)
    row = conn.execute("SELECT status FROM runs WHERE run_id = %s", (run_id,)).fetchone()
    check("该 run 在 PG 里终态是 FAILURE", bool(row) and row[0] == "FAILURE",
          f"{run_id[:8] if run_id else '(无)'} → {row[0] if row else '(查不到)'}")

    inst = DagsterInstance.get()
    try:
        stats = {s.step_key: s for s in inst.get_run_step_stats(run_id)}
        raw_stat = stats.get(f"raw_{SOURCE}")
        attempts = getattr(raw_stat, "attempts", None) if raw_stat else None
        check(f"raw_{SOURCE} 的 attempts == {WANT_ATTEMPTS}（首发 + {WANT_RETRIES} 次重试）",
              attempts == WANT_ATTEMPTS, f"实际 {attempts}")

        # 第二个独立来源：PG 里的事件。只写 RetryPolicy 不会让库里多出这个事件。
        retried = conn.execute(
            "SELECT count(*) FROM event_logs"
            " WHERE run_id = %s AND step_key = %s AND dagster_event_type = 'STEP_UP_FOR_RETRY'",
            (run_id, f"raw_{SOURCE}"),
        ).fetchone()[0]
        check(f"event_logs 里 STEP_UP_FOR_RETRY 出现 {WANT_RETRIES} 次", retried == WANT_RETRIES,
              f"实际 {retried} 次（两次尝试之间没有这个事件 = 压根没重试）")

        print("\n③ 失败的 run 产出一条告警（真实 run_id，不是伪造的 context）")
        alert = alerts.from_instance(inst, run_id)
        check("从真实 run 取到了告警对象", alert is not None)
        if alert is not None:
            check(f"告警指向失败的那一步（raw_{SOURCE}）",
                  f"raw_{SOURCE}" in alert.failed_steps, f"failed_steps={alert.failed_steps}")
            check("告警带了原因文本（不是空字符串）", bool(alert.error.strip()),
                  (alert.error or "")[:80])
            check("告警里的 run_id 就是这次失败的 run", alert.run_id == run_id)

            sent = alerts.deliver(alert, webhook="")   # 只落文件，不推 webhook
            check("投递结果里有落盘路径", bool(sent.get("file")), str(sent))
            recorded = Path(sent["file"]).read_text(encoding="utf-8").strip().splitlines()
            mine = [json.loads(x) for x in recorded if run_id in x]
            check("告警文件里能按 run_id 查到这一条", bool(mine),
                  f"共 {len(recorded)} 条记录，文件 {sent['file']}")
            if mine:
                check("那条记录里带着人要看的三样：文本 / 失败步骤 / 原因",
                      bool(mine[-1].get("text")) and mine[-1].get("failed_steps")
                      and "text" in mine[-1],
                      str(mine[-1])[:160])
                check("告警带 owner / severity / runbook（可按责任路由）",
                      bool(mine[-1].get("owner")) and bool(mine[-1].get("severity"))
                      and bool(mine[-1].get("runbook")),
                      str({k: mine[-1].get(k) for k in ("owner", "severity", "runbook")}))

        print("\n④ 成功的 run 不产告警（同一个函数、同一个 instance）")
        ok_run = latest_run(conn, status="SUCCESS")
        check("库里有成功 run 可以对照", ok_run is not None)
        if ok_run:
            check("喂一个成功 run，返回 None（不会「每次 run 都发一条」）",
                  alerts.from_instance(inst, ok_run) is None, f"对照 run {ok_run[:8]}")

        print("\n⑤ webhook 真发出去（本地起一个接收端作证）")
        _Sink.received.clear()
        server = ThreadingHTTPServer(("127.0.0.1", 0), _Sink)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            tmpdir = Path(tempfile.mkdtemp(prefix="m11_alerts_"))
            res = alerts.deliver(alert, path=tmpdir / "t.jsonl",
                                 webhook=f"http://127.0.0.1:{port}/hook", fmt="text")
            check("text 外壳的 POST 收到 200", res.get("webhook") == "sent:200", str(res))
            body = _Sink.received[-1][1] if _Sink.received else {}
            check("接收端拿到的 body 里有可读文本", bool(body.get("text")),
                  str(body)[:120])

            _Sink.received.clear()
            res2 = alerts.deliver(alert, path=tmpdir / "t.jsonl",
                                  webhook=f"http://127.0.0.1:{port}/hook", fmt="wecom")
            body2 = _Sink.received[-1][1] if _Sink.received else {}
            check("企业微信外壳对（msgtype=text / text.content 有内容）",
                  res2.get("webhook") == "sent:200"
                  and body2.get("msgtype") == "text"
                  and bool(body2.get("text", {}).get("content")),
                  str(body2)[:120])
        finally:
            server.shutdown()
            server.server_close()

        print("\n⑥ 告警通道自己挂了，也不能把 sensor 弄红")
        dead = _free_port()
        tmpd = Path(tempfile.mkdtemp(prefix="m11_dead_"))
        try:
            res3 = alerts.deliver(alert, path=tmpd / "d.jsonl",
                                  webhook=f"http://127.0.0.1:{dead}/hook")
            raised = False
        except Exception as e:  # noqa: BLE001 - 这里就是要证明它不抛
            raised = True
            res3 = {"error": f"{type(e).__name__}: {e}"}
        check("连不上 webhook 时不抛异常", not raised, str(res3)[:120])
        check("webhook 那一路记为失败（不是静默 skipped）",
              str(res3.get("webhook", "")).startswith(("error:", "http-error:")),
              str(res3)[:120])
        check("文件那一路照样写成了（地面真相不依赖网络）",
              (tmpd / "d.jsonl").exists() and (tmpd / "d.jsonl").stat().st_size > 0)

        print("\n⑦ 传感器注册了，且默认是 RUNNING")
        sensors = {s.name: s for s in (orc.defs.sensors or [])}
        check("Definitions 里有 alert_on_run_failure", "alert_on_run_failure" in sensors,
              f"实际：{sorted(sensors)}")
        if "alert_on_run_failure" in sensors:
            status = str(getattr(sensors["alert_on_run_failure"], "default_status", ""))
            check("默认状态是 RUNNING（不 RUNNING 的失败传感器比没有更坏）",
                  "RUNNING" in status, status)
    finally:
        inst.dispose()

    # ---------- ⑧ 生产链路真能读到那两个变量 ----------
    #
    # 前面 ③④⑤ 验的是「`deliver()` 拿到 webhook 之后会不会发」，
    # 而这一组验的是**「生产里那个 deliver() 拿不拿得到 webhook」** ——
    # 两件事，之前只验了前一件。
    #
    # 实测 2026-12-08：`docker-compose.yml` 的 `dagster-daemon.environment`
    # 里根本没有 `CONTEXTA_ALERT_WEBHOOK`。也就是说，哪怕有人在 `infra/.env`
    # 里填了地址，**容器里的告警也永远不会发** —— 而宿主机 `make verify` 跑得通
    # （`WITH_ENV` 会加载 .env），于是这个洞在本地看是隐形的。
    #
    # 「只落文件」是设计好的降级路径：不报错、不红、看着像没出事。
    # 这类「配置在了但没传进去」的坑，只有结构断言抓得住 —— 因为它不是运行时错误。
    print("\n⑧ 生产链路真能读到那两个变量（不是只有宿主机能读）")
    compose_path = PLATFORM / "infra" / "docker-compose.yml"
    try:
        import yaml
        compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
        svc = (compose.get("services") or {}).get("dagster-daemon") or {}
        env = svc.get("environment") or {}
        if isinstance(env, list):        # compose 两种写法都合法，别只认一种
            env = dict(x.split("=", 1) for x in env if "=" in x)
        check("daemon 容器透传了 CONTEXTA_ALERT_WEBHOOK",
              "CONTEXTA_ALERT_WEBHOOK" in env,
              f"daemon 的 environment 里有 {sorted(env)[:8]}…")
        check("daemon 容器透传了 CONTEXTA_ALERT_WEBHOOK_FORMAT",
              "CONTEXTA_ALERT_WEBHOOK_FORMAT" in env)
        check("默认是空（不填就保持「只落文件」，不会顺手发到某个地址）",
              not str(env.get("CONTEXTA_ALERT_WEBHOOK", "")).strip()
              or "${" in str(env.get("CONTEXTA_ALERT_WEBHOOK", "")),
              str(env.get("CONTEXTA_ALERT_WEBHOOK")))
    except Exception as e:  # noqa: BLE001
        check("能读到 docker-compose.yml 并解析 daemon 的 environment", False,
              f"{type(e).__name__}: {e}")

    # 自检入口必须真存在：它和本项是互补的（一项验代码，一项验这台机器上那串地址）。
    # 没有它，「配好了」只能靠一次真实事故来确认。
    if str(ORCH) not in sys.path:
        sys.path.insert(0, str(ORCH))
    import alerts as alerts_mod  # noqa: E402  放在这里 import，是因为它要读 DAGSTER_HOME
    check("alerts.py 有自检入口（python -m orchestration.alerts test）",
          hasattr(alerts_mod, "main"))

    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    print(f"{len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("未通过：")
        for label, _, detail in failed:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main())
