"""Dagster 编排：把「接入」和「变换」串成一条依赖链。

存在理由只有一句：bronze 是 FULL 模型、raw 是 EXTERNAL 表，SQLMesh **看不见 raw 的内容变化**，
所以数据进来后没人触发，bronze 就停在旧口径（见 infra/README 第三节）。
在 Dagster 之前，这个触发是手工的 `make transform` —— 靠人记得，上量必漏。

链就这么长，不多不少：

    raw_doc_asset  ──▶  bronze_doc_asset  ──▶  silver_doc_object
    四段式接入            SQLMesh plan           SQLMesh DAG 传播
                          --restate-model        （不重复跑，只作证）

**silver 不额外算一遍**，这点是实测定的，不是省事：

    $ sqlmesh plan prod --restate-model bronze.doc_asset
    **Models needing backfill:**
    * `bronze.doc_asset`: [full refresh]
    * `silver.doc_object`: [2026-11-01 - 2026-12-02]      ← 自己就带上了
    [1/1] bronze.doc_asset   [full refresh (80 rows)]
    [1/1] silver.doc_object  [insert/update rows (78 rows)]

`--restate-model` 的语义是「重算这个模型**以及所有受影响的下游**」。所以一次 plan
就把 silver 算完了。编排层要是再单独 restate 一次 silver，是纯粹的二次计算。

那 silver_doc_object 这个 asset 有什么用？三件：
  ① 编排图里 silver 有位置 —— gold 将来要连它，不能在图里凭空长出一条边；
  ② 作证传播真的发生了（证据取自 bronze 那次 plan 的输出，不额外查库）；
  ③ 兜底 —— 若上游没报传播（SQLMesh 认为无需重算），自己跑一次普通 plan 让状态收敛。

换句话说：**触发是数据面的 DAG 传播，编排层负责「确认它发生了」。**
把它写成一个空壳 asset 才是错的 —— 空壳会让编排图说谎。所以它有真输出（传播行数）
和真失败路径（plan 退出码非 0）。

三个决定是刻意的：

① **Dagster 跑在宿主机，不进容器 —— 这是开发期取舍，不是架构决定。**
   早先这里写的理由是「代码全按 localhost 配，进容器要做两套 endpoint 解析」，**那条不成立**：
   catalog.py 早就留了 CONTEXTA_CATALOG_URI / S3_ENDPOINT 的环境变量口子，搬家改两个值就行。
   真实理由：改得勤（容器化把反馈从 2 秒变 2 分钟）、要吃两个仓的代码、没有要保护的运行时状态。
   （判断标准：写「为什么这么做」时说得清「真要做代价是什么」才算数，说不清多半是没查。）

② **Dagster 不碰 Iceberg，只触发。** 它读 PG 的证据表、调 SQLMesh，自己不写一行数据。
   写入权仍在 data-model 手里，两仓定界不变。

③ **下游靠「本批落了几行」决定跑不跑，不靠猜。** 这个数字不从 ingest 的返回值拿
   （`run()` 只回退出码），而是回查 `ops.run_evidence` —— 那张表本来就是「写给别的系统看的证据」，
   编排层当它的第一个读者正合适。好处是：raw 没新数据时 bronze 一行都不动，
   不是「跑了但没变化」。

放在 data-platform 而不是 data-model：它是编排能力，跟 infra/Makefile 同类，不定义任何数据。
"""

# 注意：这里**不能**写 `from __future__ import annotations`。
# 它会把所有注解变成字符串，Dagster 解析 Config 类时就拿不到真实类型，报
#   DagsterInvalidPythonicConfigDefinitionError: Unable to resolve config type 'IngestConfig'
# 而报错信息完全不提 future import，会让人以为是 Config 类写错了。
# Python 3.13 本来也不需要它（`dict` / `X | None` 都是原生支持的）。

import os
import re
import subprocess
import sys
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    Config,
    Definitions,
    Failure,
    FilesystemIOManager,
    asset,
)

HERE = Path(__file__).resolve()
PLATFORM = HERE.parents[1]          # data-platform
CTX = PLATFORM.parent               # 工作区根
DATA_MODEL = CTX / "data-model"
TRANSFORMS = DATA_MODEL / "transforms"

# Dagster 的 run history / IO manager 要一个落地目录。不设的话它每次用临时目录，
# UI 关掉再开就看不到历史 run —— 「编排层自己也没记忆」比没有编排更糟。
DAGSTER_HOME = PLATFORM / ".dagster"
DAGSTER_HOME.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("DAGSTER_HOME", str(DAGSTER_HOME))

# data-model 不是可安装的包（也没必要是）。把它的根塞进 sys.path 才能 import ingest。
# 路径从本文件推，不依赖 pwd —— 跟 Makefile 用 MAKEFILE_LIST 而不是 CURDIR 是同一个道理。
if str(DATA_MODEL) not in sys.path:
    sys.path.insert(0, str(DATA_MODEL))

from ingest import db, run as ingest_run  # noqa: E402

# SQLMesh 用同一个解释器启动，别去 PATH 里捞：Dagster 可能跑在别的 shell 环境里，
# PATH 里那个 sqlmesh 未必是 .venv 里这个（版本不同 = state 不兼容 = 全量重建）。
SQLMESH_BIN = Path(sys.executable).parent / "sqlmesh"


def _backfilled_rows(output: str, model: str) -> int | None:
    """从 SQLMesh plan 输出里提「某个模型这次实际处理了多少行」。提不到返回 None。

    为什么靠解析文本而不是查库：SQLMesh 没有给「这次 plan 里谁被重算了」的结构化出口
    （Python API 有 Plan 对象，但要在 Dagster 进程里长跑 SQLMesh 的全局状态，风险更大）。
    而 plan 自己会把每个模型的行数打在输出里：

        [1/1] silver.doc_object   [insert/update rows (78 rows)]   0.27s

    这行的好处是它**只能来自真跑过** —— 计划阶段打印的是 `* model: [区间]`，格式不同。
    所以「有这行」= 这个模型这次真的被算了，「行数」= 算了多少。

    脆弱性存在（SQLMesh 改输出格式就提不到），所以调用方必须把 None 当「不知道」
    而不是「没跑」，并且有兜底路径 —— 见 silver_doc_object。
    """
    pat = re.compile(
        rf"^\s*(?:\[\d+/\d+\]\s*)?{re.escape(model)}\s+\[[^\]]*?\((\d+)\s+rows?\)\]",
        re.MULTILINE,
    )
    m = pat.search(output)
    return int(m.group(1)) if m else None


def _run_plan(context: AssetExecutionContext, extra: list[str]) -> tuple[int, str]:
    """跑一次 SQLMesh plan，返回 (退出码, 完整输出)。失败由调用方决定要不要 raise。"""
    cmd = [str(SQLMESH_BIN), "plan", "prod", "--auto-apply", "--no-prompts", *extra]
    context.log.info("SQLMesh: " + " ".join(cmd))
    proc = subprocess.run(cmd, cwd=str(TRANSFORMS), capture_output=True, text=True)
    out = (proc.stdout or "") + (proc.stderr or "")
    # 只把尾部打进日志：数据量大时输出能到几百行，全打会把关键信息淹掉。
    # 但**解析要用完整 out** —— 这次的教训就是 tail 会截断掉后半段的模型行。
    for line in out[-1500:].splitlines():
        if line.strip():
            context.log.info(line)
    return proc.returncode, out


class IngestConfig(Config):
    """一次接入的入参。默认值就是本地能跑起来的那套（seed_s3_apac）。"""

    source: str = "seed_s3_apac"
    batch_id: str = ""          # 空 = 按当前分钟生成，格式由契约钉死
    ignore_cursor: bool = False  # True = 不看游标全量重扫（验证幂等时用）
    inject_failure: str = ""     # 只在验证里用：让某个阶段人为失败，检查下游不跑


@asset(group_name="raw", compute_kind="python")
def raw_doc_asset(context: AssetExecutionContext, config: IngestConfig) -> dict:
    """一次接入：fetch → gate → land → record。

    失败一律 raise Failure —— 这是「上游挂了下游不许跑」的实现方式。
    别改成记一条日志就返回：Dagster 看到的是 success，bronze 会照跑，
    结果是拿旧数据算出新表，比直接报错更坏。
    """
    # 先定批次号再传进去：run() 内部也会生成一次，两边不一致的话，
    # 下面回查证据就查不到本次的记录（这是个很容易犯的错，所以显式传）。
    bid = config.batch_id or ingest_run.default_batch_id()

    context.log.info(f"接入开始：源 {config.source}，批次 {bid}")
    try:
        code = ingest_run.run(
            config.source,
            batch_id=bid,
            ignore_cursor=config.ignore_cursor,
            inject_failure=config.inject_failure or None,
            quiet=True,  # 过程细节已在 ops.run_evidence 里，这里只要汇总
        )
    except Exception as e:  # noqa: BLE001 - 任何异常都必须是失败，不许静默
        raise Failure(description=f"接入抛异常（源 {config.source}）：{type(e).__name__}: {e}") from e

    if code != 0:
        raise Failure(
            description=f"接入失败（源 {config.source}，批次 {bid}），退出码 {code}。"
            f"退出码含义见 data-model/ingest/run.py 头部。"
        )

    # 回查证据 —— 这是本 asset 唯一的输出来源，也是下游判断依据。
    #
    # 别只查 land：**零新对象时作业会在 fetch 之后正常返回**，只留一条 fetch=skipped 证据
    # （见 ingest/run.py 的 `if not objects: return 0`）。只查 land 会把这个正常情况
    # 误判成「证据链断了」——第一次跑就是这么炸的。
    with db.connection() as conn:
        rows = conn.execute(
            """SELECT stage, status, rows_read, rows_landed, rows_rejected,
                      nessie_ref, nessie_commit_hash
                 FROM ops.run_evidence
                WHERE source_id = %s AND batch_id = %s
                ORDER BY started_at""",
            (config.source, bid),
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
            "source": config.source,
            "batch_id": bid,
            "rows_landed": landed,
            "rows_rejected": rejected,
            "nessie_ref": ref,
            "nessie_commit_hash": (commit[:16] + "…") if commit else "",
        }
    )
    context.log.info(f"接入完成：落 {landed} 行，拒 {rejected} 行，commit {commit[:12] or '(无)'}")

    return {"source": config.source, "batch_id": bid, "rows_landed": landed, "commit_hash": commit}


@asset(group_name="transform", compute_kind="sqlmesh")
def bronze_doc_asset(context: AssetExecutionContext, raw_doc_asset: dict) -> dict:
    """bronze 重算。**只在 raw 真落了新行时才跑。**

    参数名 `raw_doc_asset` 就是依赖声明（Dagster 靠形参名连边），别改成 `raw`。

    为什么要有「落 0 行就跳过」这个分支：重跑同一批是合法且常见的（重试、补跑、验证），
    此时指纹去重让 rows_landed = 0。没有这个判断的话，每重试一次就全量重算一遍 bronze ——
    数据量上来就是纯浪费，而且会让 Nessie 里堆一串内容完全相同的 commit。

    注意 `--restate-model` 会**连带重算下游**（silver），不是只算 bronze 自己。
    这不是副作用，是 SQLMesh 的语义：上游重建了，依赖它的下游必然失效。
    所以这里顺手把 silver 处理的行数解析出来，交给下游 asset 当证据用。
    """
    landed = raw_doc_asset.get("rows_landed", 0)
    if landed == 0:
        context.log.info(
            f"本批（{raw_doc_asset.get('batch_id')}）落 0 行 —— 全是重复对象或没有新对象，跳过重算。"
        )
        context.add_output_metadata({"skipped": True, "reason": "上游 rows_landed = 0"})
        # 跳过也要返回完整结构：下游靠 `skipped` 判断，缺字段会静默当成 False。
        return {"skipped": True, "silver_rows_updated": None, "batch_id": raw_doc_asset.get("batch_id", "")}

    code, out = _run_plan(context, ["--restate-model", "bronze.doc_asset"])
    silver_rows = _backfilled_rows(out, "silver.doc_object")

    if code != 0:
        raise Failure(description=f"SQLMesh plan 失败（退出码 {code}）：\n{out[-1500:]}")

    context.add_output_metadata(
        {
            "skipped": False,
            "upstream_rows_landed": landed,
            "upstream_batch": raw_doc_asset.get("batch_id", ""),
            # 元数据里 None 不好看也不好读，换成能自解释的字符串
            "downstream_silver_rows": silver_rows if silver_rows is not None else "未在输出中出现",
        }
    )
    if silver_rows is not None:
        context.log.info(f"传播已发生：silver.doc_object 本次处理 {silver_rows} 行（SQLMesh DAG 自动带下去的）")

    return {
        "skipped": False,
        "silver_rows_updated": silver_rows,
        "batch_id": raw_doc_asset.get("batch_id", ""),
    }


@asset(group_name="transform", compute_kind="sqlmesh")
def silver_doc_object(context: AssetExecutionContext, bronze_doc_asset: dict) -> dict:
    """silver 对齐：确认 bronze 的变更真的传下来了。

    这个 asset 的定位是**作证 + 兜底**，不是「再算一遍」。理由见文件头：restate bronze
    时 SQLMesh 已经把 silver 一起重算了，再单独 restate 一次是纯二次计算。

    所以分两路：

    · 上游报了传播行数 → 证据已到手，不跑任何命令。这是常路径（几千次里几千次）。
    · 上游没报（SQLMesh 改格式了，或它认为无需重算）→ 跑一次**普通 plan** 兜底。
      普通 plan 不带 --restate-model，幂等：已经对齐就输出 `No changes to plan`，
      确实有漂移才会补算。**不会**因为「怕它没跑」就无条件全表重建 —— 那会把
      「silver 本来就已经对了」和「silver 真错了」混成同一件事，让真正的问题显不出来。

    什么时候该让它 Failure：plan 退出码非 0（说明 state 或引擎出问题了）。
    数据对不对不归这里管 —— 那是 m5_silver.py 的活，编排层不重复做数据质量断言。
    """
    if bronze_doc_asset.get("skipped"):
        context.log.info("上游 bronze 被跳过（raw 落 0 行），silver 无需对齐。")
        context.add_output_metadata({"skipped": True, "reason": "上游 bronze skipped"})
        return {"skipped": True, "evidence": "none", "propagated_rows": None}

    propagated = bronze_doc_asset.get("silver_rows_updated")
    if propagated is not None:
        context.add_output_metadata(
            {
                "skipped": False,
                "evidence": "upstream_plan_output",
                "propagated_rows": propagated,
                "upstream_batch": bronze_doc_asset.get("batch_id", ""),
            }
        )
        return {"skipped": False, "evidence": "upstream_plan_output", "propagated_rows": propagated}

    # 兜底路径：上游没给出可解析的证据，自己跑一次普通 plan 让状态收敛。
    context.log.warning(
        "上游 bronze 的 plan 输出里没提到 silver.doc_object（可能是 SQLMesh 改了输出格式）"
        "—— 跑一次普通 plan 兜底核对，幂等。"
    )
    code, out = _run_plan(context, [])
    if code != 0:
        raise Failure(description=f"silver 兜底 plan 失败（退出码 {code}）：\n{out[-1500:]}")

    rows = _backfilled_rows(out, "silver.doc_object")
    up_to_date = "No changes to plan" in out or "No differences" in out
    context.add_output_metadata(
        {
            "skipped": False,
            "evidence": "fallback_plan_up_to_date" if rows is None else "fallback_plan_backfilled",
            "propagated_rows": rows if rows is not None else "无需重算",
            "note": "上游未报传播行数，走兜底；结果若是 No changes 说明 M5 那次已经把 silver 算到位了"
            if up_to_date
            else "",
        }
    )
    return {"skipped": False, "evidence": "fallback_plan", "propagated_rows": rows}



defs = Definitions(
    assets=[raw_doc_asset, bronze_doc_asset, silver_doc_object],
    # 默认 IO manager 把上游的 dict 落盘再交给下游。显式写出来是为了让它落在 DAGSTER_HOME 下，
    # 而不是每次跑完就没的临时目录。
    resources={"io_manager": FilesystemIOManager()},
)
