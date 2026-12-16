"""Dagster 编排：把「接入」和「变换」串成一条依赖链。

存在理由只有一句：bronze 是 FULL 模型、raw 是 EXTERNAL 表，SQLMesh **看不见 raw 的内容变化**，
所以数据进来后没人触发，bronze 就停在旧口径（见 infra/README 第三节）。
在 Dagster 之前，这个触发是手工的 `make transform` —— 靠人记得，上量必漏。

## 拓扑：**按源一个 raw asset，按契约一个 bronze asset**

    raw_seed_s3_apac  ┐
    raw_seed_s3_emea  ├─▶ bronze_doc_asset ─▶ silver_doc_object ─▶ parse_doc_asset ─▶ silver_doc_chunk
    raw_seed_verify   ┘        （契约 doc_asset）      ← 探针源，不进定时任务
                                                              │
                                                              ▼
                                                    build_index（PG 两路，全局一个）

    raw_seed_ticket_apac ┐
                         ├─▶ bronze_ticket_event ─▶ silver_ticket_current
    raw_seed_ticket_emea ┘        （契约 ticket_event）

    每小时的 schedule 跑「除探针源之外的全部」，见文件末尾「定时」那节。

## 解析与切片这两节为什么在编排层，而不在 data-model 里自己串

因为它们的触发条件不在自己手里：
  · `parse_doc_asset` 要等「有新文档落进来」—— 那个信号只有编排层看得见（bronze 的落行数）；
  · `silver_doc_chunk` 的上游 `bronze.doc_text` 是 **EXTERNAL 表**，SQLMesh 看不见它的内容变化
    （和 raw 对 bronze 是同一个问题）。没人 restate，它就一直停在旧切法上。

两条都比「跑一次命令」多一个「什么时候该跑」的判断，所以归编排层。数据加工本身仍归 data-model。

`build_index` 是第三种情况：它不需要判断「什么时候该跑」（`build()` 自己幂等，语料没变就空转），
**但必须跟着数据走**。理由是配对会静默过期 —— 索引批次钉着构建时的 Nessie commit，
语料变了而索引没重建时，服务照样答得好好的，只是答的是旧版本内容。不报错、不降级、无从发现。

上一版是**一个** `raw_doc_asset` 加上一个 `source` 配置项。能跑，但控制面上是瞎的：
UI 里看到的是「同一个 asset 被物化了 12 次」，分不出哪个源跑过、哪天跑过；
也不能「只重跑 emea」。配置项能表达参数，表达不了**身份** —— 源是个实体，不是参数。

所以改成工厂：`sources/*.yaml` 里每个源长一个 asset，名字就叫 `raw_<source_id>`。
顺带三个好处（不是副作用，是选它的理由）：
  ① 单个源可以单独 materialize / 单独重跑，互不牵连；
  ② UI 的 asset 图直接就是「哪些源接进来了」的实况，加一个源，图上多一个节点；
  ③ 上游落 0 行时只有**那条边**是空的，别的源该跑照跑。

bronze 为什么按**契约**拆、不按源拆：bronze 是「一张表」，两个源写的是同一张表。
按源拆会变成两个 asset 抢一张表的物化权，谁先跑谁覆盖 —— 那是 bug 不是设计。

## 扇入（多个 raw → 一个 bronze）怎么拿上游的行数

Dagster 的 asset 形参是**静态**的（`def bronze(raw_a, raw_b)`），源的数量是**配置**的
（`sources/*.yaml` 加一个文件就多一个），两者对不上。三种可选做法，选第三种：

  ① 给每个源写死一个形参 —— 加源就要改代码，把「加源只改 YAML」这条承诺废掉。
  ② 用 `context.instance` 查上游最近一次 materialization 的 metadata —— **选这个**。
  ③ 让 bronze 自己去查 PG 的证据表 —— 要猜「哪些源属于这次 run」，比 ② 更容易错。

② 有一个必须做对的细节：`get_latest_materialization_event()` 给的是**全局最近一次**，
不一定是本次 run 的。不按 run_id 过滤的话，「只选了 raw_emea 的 run」会读到上一次
apac 物化留下的 rows_landed=2，于是 bronze 白跑一次全量重算 —— 而且看起来完全正常。
所以下面 `_upstream_facts()` 里那句 `event.run_id != context.run_id` 不是防御性代码，是主逻辑。

## 三个决定（沿用，未改）

① **Dagster 跑在宿主机，不进容器 —— 这是开发期取舍，不是架构决定。**
   早先这里写的理由是「代码全按 localhost 配，进容器要做两套 endpoint 解析」，**那条不成立**：
   catalog.py 早就留了 CONTEXTA_CATALOG_URI / S3_ENDPOINT 的环境变量口子，搬家改两个值就行。
   真实理由：改得勤（容器化把反馈从 2 秒变 2 分钟）、要吃两个仓的代码、没有要保护的运行时状态。

② **Dagster 不碰 Iceberg，只触发。** 它读 PG 的证据表、调 SQLMesh，自己不写一行数据。
   写入权仍在 data-model 手里，两仓定界不变。

③ **下游靠「本批落了几行」决定跑不跑，不靠猜。** 这个数字不从 ingest 的返回值拿
   （`run()` 只回退出码），而是回查 `ops.run_evidence`。好处是：raw 没新数据时
   bronze 一行都不动，不是「跑了但没变化」。

放在 data-platform 而不是 data-model：它是编排能力，跟 infra/Makefile 同类，不定义任何数据。
"""

# 注意：这里**不能**写 `from __future__ import annotations`。
# 它会把所有注解变成字符串，Dagster 解析 Config 类时就拿不到真实类型，报
#   DagsterInvalidPythonicConfigDefinitionError: Unable to resolve config type 'IngestConfig'
# 而报错信息完全不提 future import，会让人以为是 Config 类写错了。
# Python 3.13 本来也不需要它（`dict` / `X | None` 都是原生支持的）。

import json
import os
import re
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    Backoff,
    Config,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    Failure,
    FilesystemIOManager,
    RetryPolicy,
    RunFailureSensorContext,
    ScheduleDefinition,
    asset,
    define_asset_job,
    run_failure_sensor,
)

HERE = Path(__file__).resolve()
PLATFORM = HERE.parents[1]          # data-platform
CTX = PLATFORM.parent               # 工作区根
DATA_MODEL = CTX / "data-model"
TRANSFORMS = DATA_MODEL / "sqlmesh"

# Dagster 的 run history / IO manager 要一个落地目录。不设的话它每次用临时目录，
# UI 关掉再开就看不到历史 run —— 「编排层自己也没记忆」比没有编排更糟。
DAGSTER_HOME = PLATFORM / ".dagster"
DAGSTER_HOME.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("DAGSTER_HOME", str(DAGSTER_HOME))

# system config 必须落在 DAGSTER_HOME 里，Dagster 只去那儿读 dagster.yaml。
# **找不到时它不报错，静默退回 SQLite run storage** —— 这正是最难发现的那类问题：
# 配置明明写了 PG，实际还在写本地文件。所以这里自己补软链，任何入口
# （run.py / verify / dagster dev）都拿到同一份配置，不依赖「你记得先 make dagster-home」。
#
# workspace.yaml 同理、后果更极端：daemon 找不到它就**不知道该加载什么代码**，
# 于是正常心跳、正常退出、一个 tick 都不产生（不是报错，是静默无操作）。
# 两份都是「唯一真相在 orchestration/，.dagster/ 只放运行态」。
_SRC_DIR = Path(__file__).resolve().parent
for _name in ("dagster.yaml", "workspace.yaml"):
    _src, _link = _SRC_DIR / _name, DAGSTER_HOME / _name
    if _src.exists() and not _link.exists():
        _link.symlink_to(_src)

# 平台模块（ingest/parse/lakehouse）随 ADR 0014 迁到了 data-platform 根下。
# 迁移期仍需 data-model：SQLMesh 工程与 mig 作业还在那边（见 docs/plans/ 阶段 1/3）。
if str(DATA_MODEL) not in sys.path:
    sys.path.insert(0, str(DATA_MODEL))
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from runtime.sqlmesh.compose import ensure_project  # noqa: E402
from runtime.spark import submit as spark_submit  # noqa: E402
from ingest import db, mirror as mirror_run, registry, run as ingest_run  # noqa: E402
from parse import run as parse_run  # noqa: E402

# orchestration/ 自己也得在 sys.path 上。Dagster 用 `python_file` 方式加载本文件时，
# **不保证**把同目录塞进 sys.path（workspace.yaml 里 working_directory 指的是 PLATFORM）。
# 少了这句，`import alerts` 在 run.py 下能过、在 daemon 下报 ModuleNotFoundError ——
# 而 daemon 的报错是「一小时后才发现 tick 没跑」，不是当场可见。
if str(HERE.parent) not in sys.path:
    sys.path.insert(0, str(HERE.parent))

# serve/ 在 PLATFORM 根下（不是 orchestration 里）。索引构建放在编排链上之后，
# 这里要 import 它 —— 同一条规则：路径从本文件推，不依赖 pwd 和 PYTHONPATH。
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from alerts import deliver, from_instance  # noqa: E402
from serve import lexical_index as lx  # noqa: E402

# SQLMesh 用同一个解释器启动，别去 PATH 里捞：Dagster 可能跑在别的 shell 环境里，
# PATH 里那个 sqlmesh 未必是 .venv 里这个（版本不同 = state 不兼容 = 全量重建）。
SQLMESH_BIN = Path(sys.executable).parent / "sqlmesh"

# 契约 → 下游模型。**这是编排层唯一需要知道业务的地方**：它要知道 restate 谁、
# 以及下游该拿哪个模型的输出当证据。契约没登记在这里 = 有源声明了它但编排不知道怎么跑，
# 下面 _contract_sources() 会当场报错（不静默跳过）。
# silver 为 None 表示这个契约暂时只到 bronze —— 现在两个契约都到底了。
# chunks 只有文档才有：工单是事件流，没有「正文」可切。缺这个键 = 这个契约没有解析/切片两节。
CONTRACTS: dict[str, dict[str, str | None]] = {
    "doc_asset": {"silver": "silver.doc_object", "chunks": "silver.doc_chunk"},
    "ticket_event": {"silver": "silver.ticket_current"},
}


def _contract_sources() -> dict[str, list[str]]:
    """契约 → 声明了这个契约的源列表。从注册表推，不是手写常量。

    未知契约直接抛：注册表里有个源指向 CONTRACTS 里没有的契约时，
    静默跳过等于「这个源的数据永远不会被 bronze 看见」—— 表是空的但没有任何报错。
    """
    out: dict[str, list[str]] = {}
    for sid in registry.list_sources():
        spec = registry.load(sid)
        if spec.contract_name not in CONTRACTS:
            raise RuntimeError(
                f"源 {sid} 声明的契约 {spec.contract_name} 没在 orchestration/definitions.py 的 "
                f"CONTRACTS 里登记 —— 编排不知道 restate 哪个模型、下游是谁。"
                f"已知契约：{sorted(CONTRACTS)}"
            )
        out.setdefault(spec.contract_name, []).append(sid)
    return out


def _backfilled_rows(output: str, model: str) -> int | None:
    """从 SQLMesh plan 输出里提「某个模型这次实际处理了多少行」。提不到返回 None。

    为什么靠解析文本而不是查库：SQLMesh 没有给「这次 plan 里谁被重算了」的结构化出口
    （Python API 有 Plan 对象，但要在 Dagster 进程里长跑 SQLMesh 的全局状态，风险更大）。
    而 plan 自己会把每个模型的行数打在输出里：

        [1/1] silver.doc_object   [insert/update rows (78 rows)]   0.27s

    这行的好处是它**只能来自真跑过** —— 计划阶段打印的是 `* model: [区间]`，格式不同。
    所以「有这行」= 这个模型这次真的被算了，「行数」= 算了多少。

    脆弱性存在（SQLMesh 改输出格式就提不到），所以调用方必须把 None 当「不知道」
    而不是「没跑」，并且有兜底路径 —— 见 silver asset。
    """
    pat = re.compile(
        rf"^\s*(?:\[\d+/\d+\]\s*)?{re.escape(model)}\s+\[[^\]]*?\((\d+)\s+rows?\)[^\]]*\]",
        re.MULTILINE,
    )
    m = pat.search(output)
    return int(m.group(1)) if m else None


def _run_plan(context: AssetExecutionContext, extra: list[str]) -> tuple[int, str]:
    """跑一次 SQLMesh plan，返回 (退出码, 完整输出)。失败由调用方决定要不要 raise。"""
    # --log-file-dir 不是可有可无的：SQLMesh 默认往**当前目录**写 logs/sqlmesh_<ts>.log，
    # 而当前目录是 data-model/sqlmesh —— 在容器里那是只读挂载（代码不该被容器写），
    # 于是每次 plan 都会在最后一步炸在「日志写不进去」上，而错误看起来像数据问题。
    # 默认放 DAGSTER_HOME 下：和 compute log、alert 文件同一个「运行态」区域。
    # 顺带解决一个老问题：日志文件名只精确到秒，两进程同秒启动会撞同一个文件
    # （并发取证时踩过，见 infra/README 的「并发」那节）。
    log_dir = Path(os.environ.get("CONTEXTA_SQLMESH_LOG_DIR") or (DAGSTER_HOME / "sqlmesh-logs"))
    log_dir.mkdir(parents=True, exist_ok=True)
    project = ensure_project(DATA_MODEL)
    cmd = [
        str(SQLMESH_BIN), "--log-file-dir", str(log_dir),
        "plan", "prod", "--auto-apply", "--no-prompts", *extra,
    ]
    context.log.info("SQLMesh: " + " ".join(cmd))
    proc = subprocess.run(cmd, cwd=str(project), capture_output=True, text=True)
    out = (proc.stdout or "") + (proc.stderr or "")
    # 只把尾部打进日志：数据量大时输出能到几百行，全打会把关键信息淹掉。
    # 但**解析要用完整 out** —— 教训是 tail 会截断掉后半段的模型行。
    for line in out[-1500:].splitlines():
        if line.strip():
            context.log.info(line)
    return proc.returncode, out


def _in_container() -> bool:
    """当前进程是否跑在容器里（docker / k8s）。

    Spark 的 hosts 文件补丁只在宿主机上成立：那里 `minio` 要通过 hosts 指到 127.0.0.1
    才能命中 docker 的端口映射。容器（以及将来 k8s）里 DNS 是正常的，而
    `-Djdk.net.hosts.file` 会**整体替换**解析表，反而让 `host.docker.internal` /
    集群内 Service 名解析失败 —— 表现是 Python 侧 curl 通、JVM 侧 RESTException。
    """
    if Path("/.dockerenv").exists():
        return True
    try:
        cgroup = Path("/proc/self/cgroup").read_text()
    except OSError:
        return False
    return any(tag in cgroup for tag in ("docker", "kubepods", "containerd"))


def _upstream_facts(context: AssetExecutionContext, keys: list[AssetKey]) -> dict[str, dict]:
    """本次 run 里真的跑过、且落在这些 key 上的上游 metadata。**按 run_id 过滤**。

    不过滤的后果见文件头「扇入」那节：会读到上一次 run 的 rows_landed，
    于是「这次什么都没接」被当成「这次接了 2 行」，bronze 白跑一次全量重算。
    """
    facts: dict[str, dict] = {}
    for key in keys:
        event = context.instance.get_latest_materialization_event(key)
        if event is None or event.run_id != context.run_id:
            continue
        mat = event.asset_materialization
        facts[key.to_user_string()] = (
            {k: v.value for k, v in (mat.metadata or {}).items()} if mat else {}
        )
    return facts


class IngestConfig(Config):
    """一次接入的入参。

    注意这里**没有 source** —— 源是 asset 身份（名字里带着），不是参数。
    这正是这次改动的全部意义：能靠配置区分的东西，UI 和调度器都表达不了身份。
    """

    batch_id: str = ""           # 空 = 按当前分钟生成，格式由契约钉死
    ignore_cursor: bool = False  # True = 不看游标全量重扫（验证幂等时用）
    inject_failure: str = ""     # 只在验证里用：让某个阶段人为失败，检查下游不跑


def _meta(event_md: dict) -> dict:
    """把 evidence 里那几个用不上的字段摘掉，metadata 只留人能读的。"""
    return {
        "batch_id": event_md.get("batch_id", ""),
        "rows_landed": event_md.get("rows_landed", 0),
        "rows_rejected": event_md.get("rows_rejected", 0),
    }


# ------------------------------------------------------------------ 重试

# 三类 asset 都挂同一个策略：**一共 3 次机会**（首发 + 2 次重试），间隔 10s → 20s（指数）。
#
# 为什么是 2 次、为什么这么短 —— 都是按这台机器上的真实失败模式定的，不是拍脑袋：
#   · 会自己好的失败：PG 连接被重置、Trino 还在起、Nessie 正在 GC 锁一下、对方 HTTP 抖一下。
#     这类几乎都在几秒内恢复，10s 后的第二次基本就过了；
#   · 不会自己好的失败：SQL 写错、契约对不上、state 库权限不对、上游真挂了。
#     这类重试 100 次也没用，多等只是把「报错时间」往后推。
# 所以策略是「给瞬时故障一次机会，然后立刻说」，不是「尽力救回来」。
#
# 时间预算：最坏 30s/asset。整条链 7 个 asset 全挂是 3.5 分钟，仍远小于 1 小时的调度间隔，
# 不会和下一次 tick 撞车（撞车会撞上 SQLMesh 的 _snapshots_pkey，见 dagster.yaml 的注释）。
RETRY_POLICY = RetryPolicy(max_retries=2, delay=10, backoff=Backoff.EXPONENTIAL)


# ------------------------------------------------------------------ 告警

# 失败告警的传感器。**默认 RUNNING**：和 schedule 一样，「记得去 UI 里打开它」本身就是漏的一端
# —— 一个不跑的失败传感器，比没有更坏：你以为有人在看。
#
# 它只做两行胶水（取数 / 投递），逻辑都在 alerts.py 里，理由是那边要能被 DoD 直接调用：
# dagster 1.13 没有 build_run_failure_sensor_context，测 sensor 函数本身只能伪造 context。
#
# 起效前提：daemon 在跑（sensor 由 SensorDaemon 评估）。所以这条能力和 `make daemon-install`
# 是绑在一起的 —— 这也是它排在重试之后做的原因：先让失败能被发现，再让它不用人看着。
@run_failure_sensor(
    name="alert_on_run_failure",
    default_status=DefaultSensorStatus.RUNNING,
    description="run 失败时写一条告警记录（.dagster/alerts/failures.jsonl），配了 webhook 就顺带推出去。",
)
def alert_on_run_failure(context: RunFailureSensorContext) -> None:
    alert = from_instance(context.instance, context.dagster_run.run_id)
    if alert is None:
        # 不是失败 run（重放 / 状态已变）—— 不重复喊一次。
        return
    result = deliver(alert)
    context.log.warning(f"编排失败告警：\n{alert.summary()}\n投递：{result}")



# --------------------------------------------------------------------- raw（按源）


def _make_raw_asset(source_id: str, contract: str):
    """一个源 = 一个 asset。失败一律 raise Failure，理由见函数体。"""

    @asset(name=f"raw_{source_id}", group_name="raw", compute_kind="python",
           retry_policy=RETRY_POLICY)
    def _raw(context: AssetExecutionContext, config: IngestConfig) -> dict:
        """一次接入：fetch → gate → land → record。

        失败一律 raise Failure —— 这是「上游挂了下游不许跑」的实现方式。
        别改成记一条日志就返回：Dagster 看到的是 success，bronze 会照跑，
        结果是拿旧数据算出新表，比直接报错更坏。
        """
        # 先定批次号再传进去：run() 内部也会生成一次，两边不一致的话，
        # 下面回查证据就查不到本次的记录（这是个很容易犯的错，所以显式传）。
        bid = config.batch_id or ingest_run.default_batch_id()

        context.log.info(f"接入开始：源 {source_id}（契约 {contract}），批次 {bid}")
        try:
            code = ingest_run.run(
                source_id,
                batch_id=bid,
                ignore_cursor=config.ignore_cursor,
                inject_failure=config.inject_failure or None,
                quiet=True,  # 过程细节已在 ops.run_evidence 里，这里只要汇总
            )
        except Exception as e:  # noqa: BLE001 - 任何异常都必须是失败，不许静默
            raise Failure(description=f"接入抛异常（源 {source_id}）：{type(e).__name__}: {e}") from e

        if code != 0:
            raise Failure(
                description=f"接入失败（源 {source_id}，批次 {bid}），退出码 {code}。"
                f"退出码含义见 ingest/run.py 头部。"
            )

        # 回查证据 —— 这是本 asset 唯一的输出来源，也是下游判断依据。
        #
        # 别只查 land：**零新对象时作业会在 fetch 之后正常返回**，只留一条 fetch=skipped 证据
        # （见 ingest/run.py 的 `if not objects: return 0`）。只查 land 会把这个正常情况
        # 误判成「证据链断了」——第一版就是这么炸的。
        with db.connection() as conn:
            rows = conn.execute(
                """SELECT stage, status, rows_read, rows_landed, rows_rejected,
                          nessie_ref, nessie_commit_hash
                     FROM ops.run_evidence
                    WHERE source_id = %s AND batch_id = %s
                    ORDER BY started_at""",
                (source_id, bid),
            ).fetchall()

        if not rows:
            # 一条证据都没有：run() 连 fetch 都没记，说明它根本没进去。这是真异常。
            raise Failure(description=f"批次 {bid} 没有任何运行证据（查 ops.run_evidence），证据链断了")

        by_stage = {r[0]: r for r in rows}      # 同批次重跑时后面的覆盖前面的，取最新
        land, gate = by_stage.get("land"), by_stage.get("gate")

        if land is not None:
            landed = land[3] or 0
            ref, commit = land[5] or "", land[6] or ""
        elif (by_stage.get("fetch") or (None, None, 0))[2] == 0:
            # fetch 读到 0 个对象 → 正常提前结束，没有新数据。这不是失败，
            # 但也不能让下游误以为「落了数据」：landed=0，bronze 会跳过。
            landed, ref, commit = 0, "", ""
            context.log.info("本批没有新对象（fetch 读到 0 个），水位未动，未写入任何数据")
        else:
            # fetch 读到了对象却没有 land 证据 → 中途断了（被 kill，或异常没落证据）。
            raise Failure(
                description=f"批次 {bid} 读到了对象但没有 land 证据，作业中途断裂（查 ops.run_evidence）"
            )

        rejected = (gate[4] or 0) if gate is not None else 0

        context.add_output_metadata(
            {
                "source_id": source_id,
                "contract": contract,
                "batch_id": bid,
                "rows_landed": landed,
                "rows_rejected": rejected,
                "nessie_ref": ref,
                "nessie_commit_hash": (commit[:16] + "…") if commit else "",
            }
        )
        context.log.info(f"接入完成：落 {landed} 行，拒 {rejected} 行，commit {commit[:12] or '(无)'}")

        return {
            "source_id": source_id,
            "contract": contract,
            "batch_id": bid,
            "rows_landed": landed,
            "commit_hash": commit,
        }

    return _raw


# ------------------------------------------------------------- transform（按契约）


def _make_bronze_asset(contract: str, sources: list[str], silver_model: str | None):
    """一个契约 = 一个 bronze asset（一张表），上游是本契约下所有源的 raw asset。"""
    upstream = [AssetKey(f"raw_{s}") for s in sources]
    model = f"bronze.{contract}"

    @asset(name=f"bronze_{contract}", group_name="transform", compute_kind="sqlmesh", deps=upstream,
           retry_policy=RETRY_POLICY)
    def _bronze(context: AssetExecutionContext) -> dict:
        """bronze 重算。**只在本次 run 的某个上游真落了新行时才跑。**

        为什么要有「落 0 行就跳过」这个分支：重跑同一批是合法且常见的（重试、补跑、验证），
        此时幂等键去重让 rows_landed = 0。没有这个判断的话，每重试一次就全量重算一遍 bronze ——
        数据量上来就是纯浪费，而且会让 Nessie 里堆一串内容完全相同的 commit。

        注意 `--restate-model` 会**连带重算下游**（silver），不是只算 bronze 自己。
        这不是副作用，是 SQLMesh 的语义：上游重建了，依赖它的下游必然失效。
        所以这里顺手把下游处理的行数解析出来，交给下游 asset 当证据用。
        """
        facts = _upstream_facts(context, upstream)
        if not facts:
            # 一个上游都没在本 run 里跑过（比如单独 materialize bronze）。
            # 这种情况下**不猜**：既不知道有没有新数据，也不该默默全量重算。
            context.log.warning("本次 run 没有任何上游 raw 被物化 —— 跳过重算，也不猜数据新旧。")
            context.add_output_metadata({"skipped": True, "reason": "本 run 无上游物化"})
            return {"skipped": True, "contract": contract, "batch_id": "", "silver_rows_updated": None}

        landed_by_source = {k: int(v.get("rows_landed") or 0) for k, v in facts.items()}
        total = sum(landed_by_source.values())
        batches = sorted({v.get("batch_id", "") for v in facts.values() if v.get("batch_id")})
        batch_id = ",".join(batches)

        if total == 0:
            context.log.info(
                f"本批（{batch_id}）所有上游都落 0 行 —— 全是重复对象或没有新对象，跳过重算。"
            )
            context.add_output_metadata(
                {"skipped": True, "reason": "上游 rows_landed 全为 0", "by_source": landed_by_source}
            )
            # 跳过也要返回完整结构：下游靠 `skipped` 判断，缺字段会静默当成 False。
            return {
                "skipped": True,
                "contract": contract,
                "batch_id": batch_id,
                "silver_rows_updated": None,
            }

        code, out = _run_plan(context, ["--restate-model", model])
        silver_rows = _backfilled_rows(out, silver_model) if silver_model else None

        if code != 0:
            raise Failure(description=f"SQLMesh plan 失败（退出码 {code}）：\n{out[-1500:]}")

        context.add_output_metadata(
            {
                "skipped": False,
                "contract": contract,
                "upstream_rows_landed": total,
                "landed_by_source": landed_by_source,
                "upstream_batch": batch_id,
                # 元数据里 None 不好看也不好读，换成能自解释的字符串
                "downstream_silver_rows": (
                    silver_rows if silver_rows is not None
                    else (silver_model or "（本契约无 silver）")
                ),
            }
        )
        if silver_rows is not None:
            context.log.info(f"传播已发生：{silver_model} 本次处理 {silver_rows} 行（SQLMesh DAG 自动带下去的）")

        return {
            "skipped": False,
            "contract": contract,
            "batch_id": batch_id,
            "silver_rows_updated": silver_rows,
            "landed_by_source": landed_by_source,
        }

    return _bronze


def _silver_decide(context, upstream: dict | None, silver_model: str) -> tuple[dict, dict]:
    """silver 的判定本身**抽成纯函数**，asset 只是它的壳。返回 (结果, 要写进 metadata 的字典)。

    两个理由：

    ① **可测**。兜底分支（上游没报传播行数）平时永远不触发，只有在 SQLMesh 改输出格式
       或它认为无需重算时才走。没测过的防御代码等于没有 —— 而走 asset 去测它，需要伪造
       一整个 run 的 metadata，太贵。抽成函数之后，DoD 可以直接喂一个「没证据的上游」进来。

    ② **不绑死 context 的输出通道**。Dagster 的 `add_output_metadata` 只在真有 run
       的时候可用；函数被直接调用时（DoD 走这条路）会抛
       `DagsterInvalidPropertyError: add_output_metadata is not set on the context`。
       第一版就是这么翻的车 —— 判定逻辑里顺手写了 metadata，结果逻辑对了、测试跑不了。
       现在函数只**返回** metadata，谁有 run 谁来贴。

    什么时候该 Failure：plan 退出码非 0（说明 state 或引擎出问题了）。
    数据对不对不归这里管 —— 那是 m5_silver.py 的活，编排层不重复做数据质量断言。
    """
    # 上游没在本 run 跑过 = 一个字都不知道，按跳过处理（理由是「不知道」，不是「没数据」）
    if upstream is None:
        context.log.warning(f"本 run 没有 {silver_model} 的上游物化 —— 不猜，跳过。")
        return (
            {"skipped": True, "evidence": "none", "propagated_rows": None},
            {"skipped": True, "reason": "上游未在本 run 物化"},
        )

    if upstream.get("skipped"):
        context.log.info("上游 bronze 被跳过（上游落 0 行），silver 无需对齐。")
        return (
            {"skipped": True, "evidence": "none", "propagated_rows": None},
            {"skipped": True, "reason": "上游 bronze skipped"},
        )

    propagated = upstream.get("downstream_silver_rows")
    if isinstance(propagated, int):
        return (
            {"skipped": False, "evidence": "upstream_plan_output", "propagated_rows": propagated},
            {
                "skipped": False,
                "evidence": "upstream_plan_output",
                "propagated_rows": propagated,
                "upstream_batch": upstream.get("upstream_batch", ""),
            },
        )

    # 兜底路径：上游没给出可解析的证据，自己跑一次普通 plan 让状态收敛。
    context.log.warning(
        f"上游 bronze 的 plan 输出里没提到 {silver_model}（可能是 SQLMesh 改了输出格式）"
        "—— 跑一次普通 plan 兜底核对，幂等。"
    )
    code, out = _run_plan(context, [])
    if code != 0:
        raise Failure(description=f"silver 兜底 plan 失败（退出码 {code}）：\n{out[-1500:]}")

    rows = _backfilled_rows(out, silver_model)
    up_to_date = "No changes to plan" in out or "No differences" in out
    return (
        {"skipped": False, "evidence": "fallback_plan", "propagated_rows": rows},
        {
            "skipped": False,
            "evidence": "fallback_plan_up_to_date" if rows is None else "fallback_plan_backfilled",
            "propagated_rows": rows if rows is not None else "无需重算",
            "note": "上游未报传播行数，走兜底；结果若是 No changes 说明之前那次已经把 silver 算到位了"
            if up_to_date
            else "",
        },
    )


def _make_silver_asset(contract: str, bronze_asset_name: str, silver_model: str):
    """silver 对齐：确认 bronze 的变更真的传下来了。

    这个 asset 的定位是**作证 + 兜底**，不是「再算一遍」。理由见文件头：restate bronze
    时 SQLMesh 已经把 silver 一起重算了，再单独 restate 一次是纯二次计算。

    所以分两路：

    · 上游报了传播行数 → 证据已到手，不跑任何命令。这是常路径（几千次里几千次）。
    · 上游没报（SQLMesh 改格式了，或它认为无需重算）→ 跑一次**普通 plan** 兜底。
      普通 plan 不带 --restate-model，幂等：已经对齐就输出 `No changes to plan`，
      确实有漂移才会补算。**不会**因为「怕它没跑」就无条件全表重建 —— 那会把
      「silver 本来就已经对了」和「silver 真错了」混成同一件事，让真正的问题显不出来。
    """
    name = silver_model.replace(".", "_")

    @asset(name=name, group_name="transform", compute_kind="sqlmesh",
           deps=[AssetKey(bronze_asset_name)], retry_policy=RETRY_POLICY)
    def _silver(context: AssetExecutionContext) -> dict:
        facts = _upstream_facts(context, [AssetKey(bronze_asset_name)])
        result, metadata = _silver_decide(context, facts.get(bronze_asset_name), silver_model)
        context.add_output_metadata(metadata)
        return result

    return _silver


# ------------------------------------------------------- 解析（按契约，只有文档有）

def _make_parse_asset(contract: str, bronze_asset_name: str):
    """解析：把 bronze 里的「对象引用」变成 bronze.doc_text 里的「正文」。

    为什么不经过 subprocess 调 `python -m parse.run`：解析作业是 data-model 的普通模块，
    已经在 sys.path 上（和 ingest 一样），直接调函数能拿到结构化结果。
    走子进程的话，「这批解析了几份、几份没成功」只能靠正则去扒中文输出 ——
    那种代码一旦输出文案改了就静默失效，而失效之后看起来像「没有新文档」。
    """
    @asset(name=f"parse_{contract}", group_name="transform", compute_kind="python",
           deps=[AssetKey(bronze_asset_name)], retry_policy=RETRY_POLICY)
    def _parse(context: AssetExecutionContext) -> dict:
        """**即使上游 bronze 这次跳过了也照跑。**

        和 bronze 的判断不一样：bronze 跳过意味着「没有新数据，重算纯浪费」；
        而解析跑一次的成本是「扫一遍已解析指纹」，而且它带自愈能力 ——
        上次跑到一半崩了、或者某个格式后来支持了，这次都会补上。
        把「有没有新文档」的判断交给它自己（按 asset_id 幂等），比在这里猜更可靠。
        """
        try:
            result = parse_run.parse_all()
        except Exception as e:  # noqa: BLE001 - 连不上 Trino 之类，必须是失败
            raise Failure(description=f"解析失败（契约 {contract}）：{type(e).__name__}: {e}") from e

        meta = {
            "contract": contract,
            "parsed": result.parsed,
            "skipped_already_parsed": result.skipped,
            **{f"status_{k}": v for k, v in sorted(result.by_status.items())},
            "nessie_commit_hash": (result.commit_hash[:16] + "…") if result.commit_hash else "",
        }
        context.add_output_metadata(meta)
        if result.failures:
            # 打印但**不 raise**：一份 pdf 解不了不该让整条链停下（P1 认这个格式）。
            # 但必须让它出现在日志和元数据里 —— 静默跳过会让「解析成功率」变成一个谜。
            context.log.warning(
                f"{len(result.failures)} 份未解出正文（不影响本批其它文档）：\n  "
                + "\n  ".join(result.failures[:5])
            )
        context.log.info(f"解析完成：写入 {result.parsed} 行，跳过 {result.skipped} 行，状态 {result.by_status}")
        return {
            "parsed": result.parsed,
            "skipped": result.skipped,
            "by_status": result.by_status,
            "commit_hash": result.commit_hash,
        }

    return _parse


# ------------------------------------------------------- 切片（按契约，只有文档有）

def _make_chunk_asset(contract: str, parse_asset_name: str, chunk_model: str):
    """切片：bronze.doc_text → silver.doc_chunk。**只有解析真写了新行才重算。**

    这张模型是 FULL（切片必须按整篇重算，理由见模型头的注释），所以「每次都重算」
    在文档量上来之后会变成每小时一次的纯浪费。跳过条件就是这次的 parsed 行数，
    和 bronze/silver 用 rows_landed 决定跑不跑是同一套逻辑。
    """
    name = chunk_model.replace(".", "_")

    @asset(name=name, group_name="transform", compute_kind="sqlmesh",
           deps=[AssetKey(parse_asset_name)], retry_policy=RETRY_POLICY)
    def _chunk(context: AssetExecutionContext) -> dict:
        facts = _upstream_facts(context, [AssetKey(parse_asset_name)])
        upstream = facts.get(parse_asset_name)
        if upstream is None:
            context.log.warning("本 run 没有解析产物 —— 不知道有没有新文档，跳过重算（不猜）。")
            context.add_output_metadata({"skipped": True, "reason": "上游 parse 未在本 run 物化"})
            return {"skipped": True, "chunks": None}

        parsed = int(upstream.get("parsed") or 0)
        if parsed == 0:
            context.log.info("本次没有新解析的文档 —— 切片不重算（FULL 模型重算=整表重建）。")
            context.add_output_metadata({"skipped": True, "reason": "本次解析 0 行", "by_status": upstream.get("status_ok", 0)})
            return {"skipped": True, "chunks": None}

        code, out = _run_plan(context, ["--restate-model", chunk_model])
        if code != 0:
            raise Failure(description=f"切片 plan 失败（退出码 {code}）：\n{out[-1500:]}")
        rows = _backfilled_rows(out, chunk_model)
        context.add_output_metadata(
            {
                "skipped": False,
                "upstream_parsed": parsed,
                "chunks": rows if rows is not None else "（plan 输出里没提这个模型，见日志）",
            }
        )
        return {"skipped": False, "chunks": rows}

    return _chunk


# ------------------------------------------------------- Spark 清洗（mig 层，C 方案）

# 契约 → 负责它的 Spark 作业模块。**加一个清洗作业 = 这里加一行
# + lakehouse/mig_tables.py 加一张表 + sqlmesh/external_models.yaml 加一段**，
# 编排逻辑本身不用动。三处都得改，少一处不会报错、只会让下游读到一张看不见的表。
MIG_JOBS: dict[str, str] = {
    "doc_asset": "spark.clean_doc_asset",
    # 第二个：事件流 LEFT JOIN 工单当前态。产出表是 `mig.ticket_activity` 而不是
    # `mig.ticket_event` —— 键是**输入契约**，表名是**产出物**，两者本来就不必同名。
    # 「这条清洗吃的是 ticket_event」比「这条清洗产出的表叫什么」更稳定：
    # 产出表可能会拆、会改名，输入契约不会。
    "ticket_event": "spark.clean_ticket_activity",
}


def _make_mig_asset(contract: str, job_module: str, upstream_asset_name: str):
    """Spark 清洗作业：算 `mig` 层，SQLMesh 以 EXTERNAL 只读接走。

    为什么走 subprocess，而 `parse_doc_asset` 是直接 import 调函数：
      Spark 会在进程里拉一个 JVM。daemon 是常驻进程、Spark 作业是批处理，两者生命周期
      本来就不该绑在一起 —— 作业 OOM 会带走 daemon，而 daemon 挂了是整个调度停摆，
      比一个 asset 红严重得多。子进程隔离之后，将来搬去 k8s 只是换一条命令
      （subprocess → spark-submit / k8s job），编排结构不用改。
      代价是拿不到结构化返回值，所以作业支持 `--json-out`：读文件比从 Spark 那几百行
      进度条里扒一行可靠得多。
    """

    @asset(name=f"mig_{contract}", group_name="mig", compute_kind="spark",
           deps=[AssetKey(upstream_asset_name)], retry_policy=RETRY_POLICY)
    def _mig(context: AssetExecutionContext) -> dict:
        """**上游明确说「没新数据」才跳过。**

        判断方向和 parse 相反，理由也相反：解析跑一次的成本是「扫一遍已解析指纹」，
        还自带补跑能力，所以它每次都跑；Spark 清洗是**全量重算**（INSERT OVERWRITE），
        没有新数据时跑一遍纯粹烧 CPU —— 千行级要 30 秒，真实清洗作业是分钟级起步。

        但「上游根本没在本 run 出现」和「上游说没新数据」是两件事，不能一起跳过：
          · 前者出现在**手动单独 materialize 这个 asset** 时（`dagster asset materialize
            --select mig_doc_asset`），那是明确的执行意图，跳过它等于让这个 asset 永远
            只能跟着整点 run 跑，调试和补跑都没法做；
          · 后者才是「真的没活干」。
        bronze 那边两种情况都跳过（`_make_bronze_asset` 里「不猜」那段），因为它上面
        还有 raw 这一层判据；这里没有，所以照跑 —— 代价是一次可能多余的全量重算，
        比「手动触发却什么都不发生」便宜得多。
        """
        facts = _upstream_facts(context, [AssetKey(upstream_asset_name)])
        upstream = facts.get(upstream_asset_name) or {}
        if upstream.get("skipped"):
            context.log.info("上游本次跑过但明确跳过了（没新数据）—— 不重算 Spark 清洗。")
            context.add_output_metadata({"skipped": True, "reason": "上游明确无新数据"})
            return {"skipped": True, "contract": contract}
        if not facts:
            context.log.warning(
                "上游不在本 run 里（多半是单独 materialize 这个 asset）—— 看不出有没有新数据，"
                "按手动触发处理，照跑全量清洗。"
            )

        with tempfile.TemporaryDirectory(prefix="mig-") as tmp:
            out = Path(tmp) / "mig.json"
            cmd, env = spark_submit.build_command(
                job_module,
                ["--json-out", str(out)],
                repo_root=DATA_MODEL,
                app_name=f"contexta-mig-{contract}",
            )
            # 把 Dagster run_id 作为业务 trace_id 传给 Spark 子进程，日志/trace 可互查。
            env["CONTEXTA_TRACE_ID"] = str(getattr(context, "run_id", "") or "").replace("-", "")[:16]
            context.log.info(f"提交 Spark 清洗：{' '.join(cmd)}")

            # 不设 timeout：真实清洗作业能跑很久，掐断它只会留下半张表。
            # 要限时应该在集群侧做（spark.task.maxFailures / k8s 的 activeDeadlineSeconds）。
            proc = subprocess.run(
                cmd, cwd=str(DATA_MODEL), env=env, capture_output=True, text=True
            )

            payload: dict = {}
            if out.exists():
                try:
                    payload = json.loads(out.read_text(encoding="utf-8"))
                except json.JSONDecodeError:
                    # 作业写出了坏 JSON —— 当作没结果处理，下面会退到读 stderr。
                    payload = {}

            if proc.returncode != 0 or not payload.get("ok"):
                raise Failure(
                    description=(
                        f"Spark 清洗失败（退出码 {proc.returncode}，阶段 {payload.get('stage', '未知')}）："
                        f"{payload.get('error') or (proc.stderr or '')[-1200:]}"
                    )
                )

        meta = {
            "table": payload.get("table", ""),
            "raw_rows": payload.get("raw_rows"),
            "cleaned_rows": payload.get("cleaned_rows"),
            "rows_written": payload.get("rows_written"),
            "elapsed_ms": payload.get("elapsed_ms"),
        }
        # 作业各自可能多报一项：去重作业报 `deduped`，join 作业报 `tickets`。
        # 这里是「有就带上」而不是写死字段 —— 写死会让加第三种作业时改这里，
        # 而改编排层是成本最高的一种改法。
        for optional in ("deduped", "tickets"):
            if payload.get(optional) is not None:
                meta[optional] = payload[optional]
        context.add_output_metadata(meta)
        # 日志不再写「去重」：这个词只对第一个作业成立，join 作业是「持平」。
        # 描述动作会随着作业种类越写越歪，描述数字不会。
        context.log.info(
            f"Spark 清洗完成：raw {meta['raw_rows']} 行 → {meta['table']} "
            f"{meta['rows_written']} 行，耗时 {meta['elapsed_ms']} ms"
        )
        # 返回 `rows_written` 而不只是 True：下游（如果真的接了下游）要靠它判断
        # 「这次到底有没有东西可读」，而没有这个字段时缺省会被当成 False —— 静默跳过。
        return {"skipped": False, "contract": contract, **meta}

    return _mig


# ------------------------------------------------------- flex 业务线（镜像 → 当前态）

# 业务库镜像在 sources/mirror/ 下，不在 sources/*.yaml 顶层，也不走契约门禁：
# 源表 DDL 就是结构契约。所以这里显式建两个镜像 asset + 一个 Spark 当前态 asset。
#
# 和 seed 源的区别：
#   · raw_mirror_* 是「增量镜像」，保留 modify_time 版本；
#   · mig_flex_order_current 是 Spark 取的当前态（每个 id 最新、is_delete=0）；
#   · 不参与 CONTRACTS/bronze，因为业务库表没有 doc_asset/ticket_event 契约。
def _make_flex_mirror_asset(source_id: str):
    @asset(name=f"raw_mirror_{source_id}", group_name="raw", compute_kind="python",
           retry_policy=RETRY_POLICY)
    def _mirror(context: AssetExecutionContext) -> dict:
        from ingest.credentials import CredentialError

        try:
            result = mirror_run.sync(source_id)
        except CredentialError as e:
            if os.environ.get("CONTEXTA_MIRROR_ALLOW_MISSING_CRED") == "1":
                context.log.warning(f"镜像凭据缺失，按配置跳过：{source_id}（{e}）")
                context.add_output_metadata({"skipped": True, "reason": "credential_missing"})
                return {"skipped": True, "rows": 0, "rows_landed": 0, "rows_duplicated": 0}
            raise Failure(description=f"镜像同步失败（{source_id}）：{type(e).__name__}: {e}") from e
        except Exception as e:  # noqa: BLE001 - 源库/湖仓/PG 任何失败都必须红
            raise Failure(description=f"镜像同步失败（{source_id}）：{type(e).__name__}: {e}") from e
        context.add_output_metadata(
            {
                "rows_read": result.get("rows", 0),
                "rows_landed": result.get("rows_landed", 0),
                "rows_duplicated": result.get("rows_duplicated", 0),
                "nessie_commit_hash": (result.get("commit") or "")[:16],
                "tag": result.get("tag") or "",
                "cursor": result.get("cursor") or "",
            }
        )
        context.log.info(
            f"镜像完成：{source_id} 读 {result.get('rows', 0)} 行，"
            f"落 {result.get('rows_landed', 0)} 行，重复 {result.get('rows_duplicated', 0)} 行"
        )
        return result

    return _mirror


FLEX_MIRROR_ASSETS = {
    sid: _make_flex_mirror_asset(sid) for sid in ("flex_order", "flex_order_renew")
}


@asset(
    name="mig_flex_order_current",
    group_name="mig",
    compute_kind="spark",
    deps=[AssetKey("raw_mirror_flex_order"), AssetKey("raw_mirror_flex_order_renew")],
    retry_policy=RETRY_POLICY,
)
def flex_order_current(context: AssetExecutionContext) -> dict:
    """SQLMesh Spark gateway：raw 镜像 → mig 当前态（两张表一次跑完）。

    flex 已从独立 Spark 作业迁到 SQLMesh 模型；这里只负责在 raw 镜像落完后
    触发 prod plan + restate，实际计算由 spark gateway 执行。
    """
    env = os.environ.copy()
    spark_cache = Path(
        env.get("CONTEXTA_SPARK_CACHE", str(Path.home() / ".cache" / "contexta-spark"))
    )
    hosts = spark_cache / "hosts"
    if hosts.exists() and not _in_container():
        # -Djdk.net.hosts.file 会**替换**整个解析表，JVM 自己的 getLocalHost() 也要查它。
        # /spark-cache 只读、且里面没有容器主机名，直接指过去会让 JVM 一启动就退出
        # （JAVA_GATEWAY_EXITED）。所以合并本机主机名后写到可写的临时文件再传。
        entries = hosts.read_text()
        me = socket.gethostname()
        if me and me not in entries.split():
            entries = f"127.0.0.1 {me}\n" + entries
        merged_hosts = Path(tempfile.gettempdir()) / "contexta-hosts"
        merged_hosts.write_text(entries)
        env["JAVA_TOOL_OPTIONS"] = (
            f"-Djdk.net.hosts.file={merged_hosts} " + env.get("JAVA_TOOL_OPTIONS", "")
        ).strip()
    project = ensure_project(DATA_MODEL)
    base = [
        sys.executable,
        str(PLATFORM / "runtime" / "sqlmesh" / "sqlmesh_patched.py"),
        "-p",
        str(project),
        "--log-file-dir",
        os.environ.get("CONTEXTA_SQLMESH_LOG_DIR", "/tmp/sqlmesh-logs"),
        "plan",
        "prod",
        "--auto-apply",
        "--no-prompts",
    ]
    commands = [
        base,
        base
        + [
            "--restate-model",
            "mig.flex_order_current",
            "--restate-model",
            "mig.flex_order_renew_current",
        ],
    ]
    for cmd in commands:
        context.log.info(f"触发 SQLMesh flex：{' '.join(cmd)}")
        proc = subprocess.run(
            cmd, cwd=str(project), capture_output=True, text=True, env=env
        )
        if proc.returncode != 0:
            raise Failure(
                description=(
                    f"SQLMesh flex 失败（退出码 {proc.returncode}）："
                    f"stdout={(proc.stdout or '')[-1200:]} "
                    f"stderr={(proc.stderr or '')[-1200:]}"
                )
            )
    context.add_output_metadata({"ok": True, "mode": "sqlmesh-spark"})
    return {"ok": True}


FLEX_ASSETS = [*FLEX_MIRROR_ASSETS.values(), flex_order_current]


# ------------------------------------------------------------------------ 装配

_SOURCES_BY_CONTRACT = _contract_sources()

RAW_ASSETS = {sid: _make_raw_asset(sid, registry.load(sid).contract_name) for sid in registry.list_sources()}
BRONZE_ASSETS = {
    contract: _make_bronze_asset(contract, sources, CONTRACTS[contract]["silver"])
    for contract, sources in _SOURCES_BY_CONTRACT.items()
}
SILVER_ASSETS = {
    contract: _make_silver_asset(contract, f"bronze_{contract}", CONTRACTS[contract]["silver"])
    for contract in _SOURCES_BY_CONTRACT
    if CONTRACTS[contract]["silver"]
}

# 解析与切片只给「有 chunks 的契约」（现在是 doc_asset）。工单是事件流，没有正文可切。
PARSE_ASSETS = {
    contract: _make_parse_asset(contract, f"bronze_{contract}")
    for contract in _SOURCES_BY_CONTRACT
    if CONTRACTS[contract].get("chunks")
}
CHUNK_ASSETS = {
    contract: _make_chunk_asset(contract, f"parse_{contract}", CONTRACTS[contract]["chunks"])
    for contract in PARSE_ASSETS
}

# Spark 清洗**不在** raw → bronze → silver 这条主链上，它是另一条分支：
# 同样从 raw 读，写 schema 上分开的 mig 层，再由 SQLMesh EXTERNAL 读走。
# 所以它的上游接 bronze —— 借的是「这一批 raw 已经收敛」这个信号，不是 bronze 的数据。
# （mig 作业自己从 raw 读，见 mig/clean_doc_asset.py。）
#
# 契约对不上就当场报错，**不静默过滤**：MIG_JOBS 里写了一个没有源的契约，
# 症状会是「作业从来没被调度过」，而它看起来和「这周没有新数据」一模一样。
_unknown_mig_contracts = set(MIG_JOBS) - set(_SOURCES_BY_CONTRACT)
if _unknown_mig_contracts:
    raise RuntimeError(
        f"MIG_JOBS 里的契约没有对应源：{sorted(_unknown_mig_contracts)}；"
        f"已知契约：{sorted(_SOURCES_BY_CONTRACT)}。"
        "加作业顺序见 MIG_JOBS 上方注释（三处都要改）。"
    )
MIG_ASSETS = {
    contract: _make_mig_asset(contract, job_module, f"bronze_{contract}")
    for contract, job_module in MIG_JOBS.items()
}


# --------------------------------------------------- 索引（全局一个，不按契约拆）

def _make_index_asset(chunk_asset_names: list[str], writer_asset_names: list[str] = ()):
    """silver.doc_chunk → idx.chunk_lexical + idx.chunk_embedding（PG）。**一个 asset 覆盖全库，不按契约拆。**

    为什么不拆：索引是「整个语料的一份快照」，不是「某个契约的索引」。
    `idx.index_release` 上那条「同时只有一个 ready」的唯一约束，写的就是全局语义 ——
    按契约拆成两个 asset，它们会互相顶替对方的 ready 批次，直接把索引打回退。

    ── 既然 `build()` 自己幂等，为什么还要挂在链上而不是手动跑 ──
    手动跑的问题不是麻烦，是**配对会静默过期**：`data_release_id` 钉的是构建时的
    Nessie commit，语料变了而没人重建索引时，服务照样答得好好的，只是答的是**旧版本**的
    内容 —— 不报错、不降级、无从发现。挂在链上不会有这个问题，因为它跟着 chunk 走。

    而 `build()` 空转的成本是「从 Trino 读一遍 chunk 行 + 算个哈希」，两秒级。
    在这里再猜一次「chunk 有没有变」既省不下这两秒，又会在猜错时静默漏建 ——
    和 parse asset 同一个判断：**把判断交给它自己，比在编排层猜更可靠。**

    ── 为什么名字从 build_lexical_index 改成 build_index ──
    它现在建两路（词法 + 向量），还叫 lexical 就是在名字上撒谎。
    asset 名是元数据里最容易被当成文档的部分 —— 一个人看到绿点上写着
    build_lexical_index，会合理地认为向量那一路没被覆盖。
    """

    @asset(
        name="build_index",
        group_name="serve",
        compute_kind="python",
        # 依赖所有会写 Nessie 的资产（含 mig/flex）：index_release 钉的是 Nessie main，
        # 若 Spark 清洗在索引构建之后才提交，索引的 data_release_id 立刻落后（配对过期）。
        deps=[AssetKey(n) for n in dict.fromkeys([*chunk_asset_names, *writer_asset_names])],
        retry_policy=RETRY_POLICY,
    )
    def _index(context: AssetExecutionContext) -> dict:
        try:
            result = lx.build()
        except Exception as e:  # noqa: BLE001 - 索引建不出来必须让人看见
            raise Failure(description=f"索引构建失败：{type(e).__name__}: {e}") from e

        context.add_output_metadata(
            {
                "state": result.state,
                "release_id": result.release_id,
                "data_release_id": result.data_release_id[:16] + "…" if result.data_release_id else "",
                "chunk_count": result.chunk_count,
                "embedding_model": result.embedding_model,
                "superseded": ",".join(result.superseded) if result.superseded else "",
                "reason": result.reason,
            }
        )
        if result.state == "failed":
            # build() 用返回值表达失败（它自己会 rollback），这里把它升级成 asset 失败：
            # 一个「跑完了但索引是坏的」的绿点，比红色难查得多。
            raise Failure(description=f"索引构建失败：{result.reason}")
        context.log.info(f"索引：{result.summary()}")
        return {
            "state": result.state,
            "release_id": result.release_id,
            "chunk_count": result.chunk_count,
            "embedding_model": result.embedding_model,
        }

    return _index


INDEX_ASSET = (
    _make_index_asset(
        [name for name in (c.replace(".", "_") for c in
                           (CONTRACTS[k]["chunks"] for k in CHUNK_ASSETS))],
        [a.key.to_user_string() for a in (*MIG_ASSETS.values(), *FLEX_ASSETS)],
    )
    if CHUNK_ASSETS
    else None
)


def chain_for(source_id: str) -> list:
    """某个源这一条链的 asset 列表：raw → bronze → (silver) → (parse) → (chunk)。

    给 run.py 和 DoD 用。**按源选，不按契约选** —— 一次运行只接一个源，
    所以链条上只需要那个源的 raw 和它契约的 bronze；同契约的其它源不在这次 run 里，
    bronze 的扇入会自己认出「只有这一条边有数据」。
    """
    if source_id not in RAW_ASSETS:
        raise KeyError(f"没有这个源的 asset：{source_id}；已知：{sorted(RAW_ASSETS)}")
    contract = registry.load(source_id).contract_name
    chain = [RAW_ASSETS[source_id], BRONZE_ASSETS[contract]]
    if contract in SILVER_ASSETS:
        chain.append(SILVER_ASSETS[contract])
    # 解析/切片挂在 silver 之后：它们消费的是「已落定的内容版本」，不是接入流水。
    if contract in PARSE_ASSETS:
        chain.append(PARSE_ASSETS[contract])
        chain.append(CHUNK_ASSETS[contract])
    return chain


def raw_asset_name(source_id: str) -> str:
    return f"raw_{source_id}"


def bronze_asset_name(contract: str) -> str:
    return f"bronze_{contract}"


def silver_asset_name(contract: str) -> str | None:
    model = CONTRACTS[contract]["silver"]
    return model.replace(".", "_") if model else None


_ALL = [
    *RAW_ASSETS.values(),
    *BRONZE_ASSETS.values(),
    *SILVER_ASSETS.values(),
    *PARSE_ASSETS.values(),
    *CHUNK_ASSETS.values(),
    *MIG_ASSETS.values(),
    *FLEX_ASSETS,
    *([INDEX_ASSET] if INDEX_ASSET else []),
]


# ------------------------------------------------------------------- 定时


# 定时任务**不接**的源。seed_verify 是探针源：m4/m5/m6 往它的 root 里写测试对象，
# 让定时任务每小时把测试数据当真数据接进来是错的 —— 控制面上也分不清人和机器。
EXCLUDED_FROM_SCHEDULE = ("seed_verify",)

# RAW_ASSETS 的键是**源 id**（seed_verify），不是 asset 名（raw_seed_verify）——
# 第一版就是在这里写成了 f"raw_{s}" in RAW_ASSETS，条件恒假、名单恒空、减法失效，
# 结果 daemon 把探针源也接进来了（日志里 raw_seed_verify 报 Failure 才发现）。
_excluded_keys = [f"raw_{s}" for s in EXCLUDED_FROM_SCHEDULE if s in RAW_ASSETS]

# 为什么是**一个** job 跑全部源，而不是每源一个 job：
#   ① bronze 是一次扇入（一张表、多个上游）。按源拆 job 的话，同一小时内 bronze 会被
#      restate N 次 —— bronze 是 FULL，每次都全量重算，纯浪费，还会在 Nessie 里堆一串
#      内容相同的 commit。这和「按源拆 raw asset」不矛盾：raw 是身份，bronze 是表。
#   ② 一个 job 一次 run = 一次 run 里所有 raw 都在场，bronze 的扇入能看见全部上游。
#
# 代价说清楚（不藏）：**任一源挂了，这次 run 的 bronze 与 silver 都不会跑**（Dagster 的
# 下游语义）。也就是一个源的真实故障会挡住另一个源的下游更新。接受它的理由是：
# 上游挂掉本来就该让人看见，而不是让 bronze 拿半份数据算出「看起来正常」的新表
# （那正是这个文件开头说的「比直接报错更坏」）。真到「源多到互相不该牵连」那天，
# 再拆成每源一个 job，那时代价换成 bronze 被算 N 次 —— 是个量的问题，不是对错问题。
ingest_all_job = define_asset_job(
    name="ingest_all",
    selection=(
        AssetSelection.all() - AssetSelection.keys(*_excluded_keys)
        if _excluded_keys
        else AssetSelection.all()
    ),
    description="全源接入 → 按契约扇入 bronze → silver。定时任务跑的就是这个 job。",
)

# 调度周期。**这是业务口径，不是技术参数**：文档源是外部资料库，小时级延迟可以接受；
# 工单事件流跟着一起跑（4 个源共用一次 run，单次约 40 秒，间隔 3600 秒不会堆叠）。
# 要改就改这里 —— 但先想清楚「多久必须看见上游的变化」，那才是这个数字的来源。
#
# 时区写死 Asia/Shanghai 而不是留默认的 UTC：整点调度下两者本来就是同一个时刻
# （UTC+8 是整小时偏移，不会把 tick 挪到半点），但**以后要是改成「每天 02:00」**，
# 不写时区就会在 UTC 02:00（北京时间上午十点）跑一次夜间批。写死是为了那天不出事。
SCHEDULE_CRON = "0 * * * *"
SCHEDULE_TIMEZONE = "Asia/Shanghai"

# 覆盖入口：只给 DoD 用（m10 要在一分钟内看见一次 tick，不可能等到整点）。
# 为什么敢留这个口子：不加它，唯一的替代是「让 DoD 断言 schedule 定义存在」——
# 那等于拿配置证明配置，而上一轮 m9 已经证明过那种证据一文不值（配置写着 PG、
# 实际退回 SQLite，照样是绿的）。
# 风险也写在这儿：**它能静默改掉调度周期**。所以只在被设时打一条 stderr 警告，
# 并且 m10 会另起一个不带的进程断言真实 cron 仍是整点 —— 默认值有独立证据。
_CRON_OVERRIDE = os.environ.get("CONTEXTA_SCHEDULE_CRON_OVERRIDE")
if _CRON_OVERRIDE:
    SCHEDULE_CRON = _CRON_OVERRIDE
    sys.stderr.write(
        f"[warn] 调度周期被 CONTEXTA_SCHEDULE_CRON_OVERRIDE 覆盖为 {SCHEDULE_CRON!r}"
        "（只该在 DoD 里出现）\n"
    )

# 默认 RUNNING：`dagster dev` / `dagster-daemon` 一起来就真的在跑，不用再记得去 UI 里按一下。
# 「记得去按」这件事本身就是漏的一端 —— 起了一个不跑的调度器，和没起区别只在心理上。
# 要停：`dagster schedule stop ingest_all_hourly`（或用 make schedule-off）。
ingest_all_hourly = ScheduleDefinition(
    name="ingest_all_hourly",
    job=ingest_all_job,
    cron_schedule=SCHEDULE_CRON,
    execution_timezone=SCHEDULE_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
    description="每小时整点：全源接入一次，然后按契约扇入 bronze 与 silver。",
)


defs = Definitions(
    assets=_ALL,
    schedules=[ingest_all_hourly],
    # 失败告警。它和 schedule 一样，是「定时跑」这件事的一部分：
    # 没人盯着的失败 = 数据悄悄停在昨天，所以两者一起上。
    sensors=[alert_on_run_failure],
    # 默认 IO manager 把上游的 dict 落盘再交给下游。显式写出来是为了让它落在 DAGSTER_HOME 下，
    # 而不是每次跑完就没的临时目录。
    resources={"io_manager": FilesystemIOManager()},
)
