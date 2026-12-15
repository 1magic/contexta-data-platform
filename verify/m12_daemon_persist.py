"""M12 DoD：**常驻真的常驻** —— 不是「docker-compose.yml 里写了 restart」。

这一项和 m10（定时真会跑）是配套的：定时器只有在有人守着的时候才叫定时器。
m10 证明了「daemon 在的时候 tick 会发生」，m12 要证明的是「没有人的时候它还在」。

所以每一步都必须是**配置伪造不出来**的证据：

  ① 容器在跑 + 重启策略是 unless-stopped（`docker inspect`，不是读 YAML 文本）
  ② 容器里的依赖装全了（dagster / sqlmesh / psycopg2 / pyiceberg 真能 import，
     版本和宿主机一致）—— 镜像里缺包的表现是 run 里 ImportError，看起来像数据问题
  ③ 容器里的 run storage 是 PG（不是 SQLite）—— 这是最容易静默退化的一格：
     DAGSTER_HOME 里少了 dagster.yaml，Dagster 不报错，直接退回本地 SQLite
  ④ 代码是只读挂载：容器没有理由改代码（这一条是边界，不是洁癖）
  ⑤ 心跳新鲜：PG 的 daemon_heartbeats 最近有行，且调度器那一个是活的
  ⑥ 调度定义在容器里加载到了：instigators 里有 ingest_all_hourly
     （workspace.yaml 解析不到时，daemon 正常心跳、一个 tick 都不产生）
  ⑦ **kill 掉之后自己回来**：docker kill → 新容器起来 → 心跳继续。

⑦ 是这一项的核心。「restart: unless-stopped」写在 YAML 里只说明你想让它常驻；
只有真的杀掉它、看它自己爬起来，才说明它常驻。前面六组都能靠改配置做假，这一组不能。

退出码：
  0  全过
  3  环境不可用（docker / PG 连不上）
  4  DoD 有条目没通过
  5  容器起不来，或 kill 之后没有自己回来
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg

PLATFORM = Path(__file__).resolve().parents[1]
INFRA = PLATFORM / "infra"
COMPOSE = INFRA / "docker-compose.yml"
ENV_FILE = Path(os.environ.get("CONTEXTA_ENV_FILE") or INFRA / ".env")

SERVICE = "dagster-daemon"
# 容器名跟栈走（测试栈是 ctx-test-dagster-daemon）。写死 ctx- 的话，
# `make verify-daemon STACK=test` 检查的是生产的容器 —— 它当然在跑，于是报绿。
CONTAINER = f"{os.environ.get('CTX_CONTAINER_PREFIX', 'ctx')}-dagster-daemon"
WANT_RESTART_POLICY = "unless-stopped"
WANT_INSTIGATOR = "ingest_all_hourly"

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def compose(*args: str, timeout: int = 120) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "--env-file", str(ENV_FILE), *args],
        capture_output=True, text=True, timeout=timeout,
    )


def inspect(fmt: str) -> str:
    proc = subprocess.run(
        ["docker", "inspect", "-f", fmt, CONTAINER], capture_output=True, text=True, timeout=30
    )
    return proc.stdout.strip() if proc.returncode == 0 else ""


def in_container(py: str, timeout: int = 60) -> tuple[int, str]:
    """在容器里跑一段 python，拿 (退出码, 输出)。容器里没有 .env，所以不依赖它。"""
    proc = compose("exec", "-T", SERVICE, "python", "-c", py, timeout=timeout)
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def ctrl_conn() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user="contexta_dagster",
        password=os.environ.get("DAGSTER_DB_PASSWORD", "contexta_dagster_dev"),
        dbname="dagster",
        autocommit=True,
    )


def fresh_heartbeats(conn: psycopg.Connection, seconds: int = 90) -> list[tuple[str, int]]:
    """最近 N 秒内的心跳，按守护进程分类。**用 PG 的时间**，不用本机时间 ——
    容器和宿主机的时区不一定相同，用本地时间比会得出「心跳是未来的」这种荒唐结论。"""
    return conn.execute(
        "SELECT daemon_type, count(*) FROM daemon_heartbeats"
        " WHERE timestamp > (now() AT TIME ZONE 'UTC') - make_interval(secs => %s)"
        " GROUP BY 1 ORDER BY 1",
        (seconds,),
    ).fetchall()


def wait_for(fn, timeout: int, interval: float = 2.0):
    """轮询到 fn() 为真或超时。返回 (是否成功, 最后一次的值)。"""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return True, last
        time.sleep(interval)
    return False, last


def main() -> int:
    if not COMPOSE.exists() or not ENV_FILE.exists():
        print(f"[FATAL] 缺 {COMPOSE} 或 {ENV_FILE}")
        return 3

    try:
        conn = ctrl_conn()
    except psycopg.Error as e:
        print(f"[FATAL] 连不上 dagster 库：{e}")
        return 3

    print("\n① 常驻容器在跑，且重启策略真的是 unless-stopped")
    running = inspect("{{.State.Running}}")
    check("容器在跑", running == "true", f"{CONTAINER} → State.Running={running or '(查不到)'}")
    policy = inspect("{{.HostConfig.RestartPolicy.Name}}")
    check(f"重启策略是 {WANT_RESTART_POLICY}", policy == WANT_RESTART_POLICY,
          f"实际 {policy or '(空)'}（'no' 表示崩了不会自己回来）")
    image = inspect("{{.Config.Image}}")
    check("跑的是本项目构建的镜像（不是随手 pull 的）", image.startswith("contexta/"),
          f"实际 {image}")

    print("\n② 容器里的依赖装全了（缺包的表现是 run 里 ImportError，像数据问题）")
    code, out = in_container(
        "import dagster, sqlmesh, psycopg2, pyiceberg\n"
        "print(dagster.__version__, sqlmesh.__version__)"
    )
    check("dagster / sqlmesh / psycopg2 / pyiceberg 都能 import", code == 0, out[:200])
    if code == 0 and out:
        ver = out.split()[0]
        check("dagster 版本是 1.13.x（和宿主机 requirements 同一个大版本）",
              ver.startswith("1.13"), f"容器里 {ver}")

    print("\n③ 容器里的 run storage 是 PG —— 最容易静默退化的一格")
    code, out = in_container(
        "from dagster import DagsterInstance\n"
        "i = DagsterInstance.get()\n"
        "print(type(i.run_storage).__module__ + '.' + type(i.run_storage).__name__)\n"
        "i.dispose()\n"
    )
    check("DagsterInstance 拿到的是 PostgresRunStorage", code == 0 and "postgres" in out.lower(),
          out[:200] or "(无输出)")
    code, out = in_container(
        "import os, pathlib\n"
        "h = pathlib.Path(os.environ['DAGSTER_HOME'])\n"
        "print(h)\n"
        "print(sorted(p.name for p in h.iterdir() if p.is_symlink() or p.suffix == '.yaml'))\n"
    )
    check("DAGSTER_HOME 里两份配置都在（dagster.yaml / workspace.yaml）",
          code == 0 and "dagster.yaml" in out and "workspace.yaml" in out, out[:200])

    print("\n④ 代码是只读挂载（容器不该改代码）")
    mounts_raw = inspect("{{json .Mounts}}")
    mounts = []
    if mounts_raw:
        try:
            mounts = json.loads(mounts_raw)
        except json.JSONDecodeError:
            mounts = []
    ctx = next((m for m in mounts if m.get("Destination") == "/ctx"), None)
    check("/ctx 是只读挂载", bool(ctx) and ctx.get("RW") is False,
          f"/ctx → {ctx.get('Mode') if ctx else '(没挂上)'}")
    home = next((m for m in mounts
                 if (m.get("Destination") or "").endswith("/data-platform/.dagster")), None)
    check("运行态目录（DAGSTER_HOME）是可写的命名卷", bool(home) and home.get("RW") is True,
          f"{home.get('Destination') if home else '(没挂上)'}（类型 {home.get('Type') if home else '?'}）")

    print("\n⑤ 心跳新鲜：看 PG，不看进程名")
    beats = fresh_heartbeats(conn)
    check("最近 90 秒内有心跳", bool(beats), f"{beats}")
    check("调度器那个守护进程是活的（SCHEDULER 有心跳）",
          any(b[0] == "SCHEDULER" for b in beats), f"{[b[0] for b in beats]}")

    print("\n⑥ 调度定义在容器里加载到了")
    rows = conn.execute(
        "SELECT instigator_body::json->'job_specific_data'->>'cron_schedule'"
        " FROM instigators WHERE instigator_body LIKE %s",
        (f"%{WANT_INSTIGATOR}%",),
    ).fetchall()
    check(f"instigators 里有 {WANT_INSTIGATOR}", bool(rows),
          "空的话说明 workspace.yaml 没解析到 —— daemon 会正常心跳、一个 tick 都不产生")

    print("\n⑦ 进程意外退出 → 自己回来；人为停止 → 不擅自起来（两个方向都要对）")
    start_before = inspect("{{.State.StartedAt}}")
    restarts_before = int(inspect("{{.RestartCount}}") or 0)
    before_beat = conn.execute(
        "SELECT coalesce(max(timestamp), 'epoch'::timestamp) FROM daemon_heartbeats"
    ).fetchone()[0]

    # 为什么不是 `docker kill`：docker 会把 kill / stop 记成**人为停止**
    # （内部的 HasBeenManuallyStopped 标记），重启策略于是**故意**不生效 —— 那正是
    # 「别擅自把我要停的东西拉起来」的本意，不是 bug。第一版就是这么红的：
    # 容器被杀掉、RestartCount 一动不动，看着像策略没配上。
    # 所以这里从容器**内部**给 PID 1 发 SIGTERM，让 dockerd 认为它是自己崩的。
    # 客户端里连 ps / kill 二进制都没有（slim 镜像），用 python 发信号最稳。
    code, out = in_container("import os, signal; os.kill(1, signal.SIGTERM)")
    check("容器内的 daemon 收到 SIGTERM 并退出", code == 0, out[:160] or "(无输出)")

    ok, _ = wait_for(
        lambda: inspect("{{.State.Running}}") == "true"
        and inspect("{{.State.StartedAt}}") != start_before,
        timeout=90,
    )
    after_start = inspect("{{.State.StartedAt}}")
    check("容器被自动拉起来了（StartedAt 变了）", ok,
          f"{start_before} → {after_start or '(没起来)'}")

    restarts_after = int(inspect("{{.RestartCount}}") or 0)
    check("RestartCount 涨了（是 docker 拉起来的，不是脚本里手动 start 的）",
          restarts_after > restarts_before, f"{restarts_before} → {restarts_after}")

    def beat_advanced():
        now_max = conn.execute(
            "SELECT coalesce(max(timestamp), 'epoch'::timestamp) FROM daemon_heartbeats"
        ).fetchone()[0]
        return now_max if now_max > before_beat else None

    ok2, after_beat = wait_for(beat_advanced, timeout=150, interval=3)
    check("重启之后心跳继续往前（不是「容器起来了但 daemon 没干活」）", ok2,
          f"{before_beat} → {after_beat or '(没推进)'}")

    # 重启后必须重新确认一次：这一步防的是「重启之后静默退回 SQLite / 空跑」。
    code, out = in_container(
        "from dagster import DagsterInstance\n"
        "i = DagsterInstance.get()\n"
        "print(type(i.run_storage).__module__)\n"
        "i.dispose()\n"
    )
    check("重启之后 run storage 仍然是 PG（没退回 SQLite）",
          code == 0 and "postgres" in out.lower(), out[:160] or "(无输出)")

    # 反方向：人为停止不该被擅自拉起来。少了这条，「常驻」就变成了「停不掉」。
    subprocess.run(["docker", "stop", CONTAINER], capture_output=True, text=True, timeout=120)
    time.sleep(12)
    check("docker stop 之后**没有**被自动拉起（尊重人为停止）",
          inspect("{{.State.Running}}") == "false",
          "被拉起来了说明策略把「人不想让它跑」也覆盖掉了")

    subprocess.run(["docker", "start", CONTAINER], capture_output=True, text=True, timeout=120)
    ok3, _ = wait_for(lambda: inspect("{{.State.Running}}") == "true", timeout=90)
    check("手动 start 能恢复（测试自己不留下一个停着的服务）", ok3)

    failed = [r for r in results if not r[1]]
    print("\n" + "=" * 62)
    print(f"{len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("未通过：")
        for label, _, detail in failed:
            print(f"  · {label}" + (f"\n    {detail}" if detail else ""))
        return 5 if any("自己回来" in r[0] or "拉起来" in r[0] for r in failed if not r[1]) else 4
    return 0


if __name__ == "__main__":
    sys.exit(main())
