"""M4 DoD：Dagster 编排。

要证的不是「Dagster 能跑起来」——那只能证明 import 没错。真正要证的是七件事：

  ① 依赖真的成立：raw → bronze →（silver）是一条链，不是几个并列 job；
     并且**每个源有自己的一条起点**（不是一个 raw asset 加一个 source 配置项）；
  ② 上游落了新行 → bronze **自动**重算（这是引入编排的全部理由）；
  ③ 上游失败 → 下游**压根没进**（不是"跑了但报错"）；
  ④ raw 没新数据 → 全链跳过，且 Nessie 不新增 commit（不空转）；
  ⑤ bronze 的重算把 silver 带下去了，且**没有第二次计算**（不重复跑）；
  ⑥ 上游没给证据时的兜底分支：能收敛、且**不会**变成无条件重算；
  ⑦ 扇入只认「本 run 跑过的源」—— 别的源上一次跑剩下的行数不许混进来。

第 ⑦ 条是这次「按源拆 asset」新增的、也是最容易错的一条。多个 raw asset 扇入到同一个
bronze 之后，bronze 得去 instance 里查每个上游的 metadata。`get_latest_materialization_event()`
给的是**全局最近一次**：不按 run_id 过滤，就会读到别的源上一次的 rows_landed。
表现是「这次明明没新数据，bronze 却全量重算了一遍」—— 不报错、结果也不一定错，
只是每次都白算，而且 Nessie 里堆一串内容相同的 commit。所以这里要显式钉住它。

第 ⑤ 条是加 silver 时最要紧的一条。`--restate-model bronze.doc_asset` 会连带重算
所有下游，所以 silver 的处理行数应该出现在 **bronze 那一次** plan 的输出里。
如果哪天有人给 silver 也加一次 restate，断言会红 —— 那正是要拦的「两份活干一件事」。

一个坑先说在前面：**跳过的 asset 也会产生 materialization**（函数正常 return 了）。
所以「跑没跑」不能数 materialization 条数，只能看写进 metadata 的 `skipped` 字段。
第一版就是这么判断错的 —— 跳过被当成跑了，断言永远是绿的，等于没测。

另一个坑：上游落 0 行有两种成因，必须分开判：
  · fetch 读到 0 个对象 → 作业在 fetch 后正常返回，只有一条 fetch 证据；
  · fetch 读到对象但全部幂等键重复 → 有 land 证据，rows_landed = 0。
两者对下游都是「别重算」，但对排障是完全不同的事，所以断言时分开测。
"""

from __future__ import annotations

import atexit
import functools
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]

# 顺序有讲究：orchestration 目录在前，才能 import definitions；
# 平台根随后，供 definitions 内部的 ingest / lakehouse / seeds 解析。
sys.path.insert(0, str(PLATFORM / "orchestration"))
sys.path.insert(0, str(PLATFORM))

logging.getLogger("dagster").setLevel(logging.WARNING)

import definitions as orc  # noqa: E402
from dagster import FilesystemIOManager, build_asset_context, materialize  # noqa: E402
from ingest import db, registry  # noqa: E402
from ingest.registry import load as load_spec  # noqa: E402
from lakehouse.catalog import current_commit  # noqa: E402
from seeds import make_seed  # noqa: E402

SOURCE = "seed_verify"
RAW_NODE = f"raw_{SOURCE}"
BRONZE_NODE = "bronze_doc_asset"
SILVER_NODE = "silver_doc_object"
results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def run_graph(source: str, **cfg):
    """跑一遍该源自己的链（raw → bronze → silver）。返回 Dagster 的 result。

    注意选的是 `chain_for(source)`，不是「三个写死的 asset」——链的长短现在由契约决定
    （record_event 目前没有 silver，链就短一节）。DoD 跟着链走，不跟着假设走。

    `raise_on_error=False` 是必须的：默认 True 会在 step 失败时直接抛异常，
    拿不到 result，也就没法断言「失败了」和「下游没进」——而这两条正是本 DoD 的核心。
    """
    return materialize(
        orc.chain_for(source),
        resources={"io_manager": FilesystemIOManager()},
        run_config={"ops": {orc.raw_asset_name(source): {"config": cfg}}},
        raise_on_error=False,
    )


def meta(result, node: str) -> dict | None:
    """取某个 asset 最近一次 materialization 的 metadata。None = 压根没 materialize。"""
    mats = result.asset_materializations_for_node(node)
    if not mats:
        return None
    return {k: v.value for k, v in mats[-1].metadata.items()}


def main() -> int:
    stamp = datetime.now(timezone.utc).strftime("%H%M%S")

    # 批号**必须合规**：契约把 ingest_batch_id 钉成 `batch_YYYYMMDDTHHMMZ`，
    # 自造一个 `batch_orch_xxx` 会被门禁当违规拒掉——好对象一起被拒，看起来很吓人。
    now = datetime.now(timezone.utc)

    def bid(offset_min: int = 0) -> str:
        return f"batch_{now + timedelta(minutes=offset_min):%Y%m%dT%H%MZ}"

    batch_ok = bid(0)       # ② 和 ④ 共用：先正常落一批，再用同批号重跑测幂等
    batch_fail = bid(1)     # ③ 单独一个，别和上面搅在一起

    # ---------- ① 结构与依赖 ----------
    print("① 结构：每个源一个 raw asset，每个契约一个 bronze asset，源 → bronze → silver 成链")
    keys = sorted(k.to_user_string() for k in orc.defs.resolve_all_asset_keys())
    sources = registry.list_sources()
    want_raw = sorted(f"raw_{s}" for s in sources)
    raw_contract_keys = sorted(
        k for k in keys
        if k.startswith("raw_") and not k.startswith(("raw_mirror_", "raw_cdc_"))
    )
    check(
        "raw asset 数 == 源数，且每个源一个（不是共用一个 raw_doc_asset）",
        raw_contract_keys == want_raw,
        f"实际 {raw_contract_keys} / 期望 {want_raw}",
    )
    check(
        "老的 raw_doc_asset 已经不存在（源不再是配置项）",
        "raw_doc_asset" not in keys,
        f"实际 {keys}",
    )

    bronze_up = {k.to_user_string() for k in orc.BRONZE_ASSETS["doc_asset"].dependency_keys}
    # 扇入集合要比的是「本契约下的源」，不是「全部源」—— record_event 的源不该出现在这里，
    # 它属于另一个 bronze。（第一版比的就是全部源，于是这条永远红。）
    doc_sources = {f"raw_{s}" for s in orc._SOURCES_BY_CONTRACT["doc_asset"]}
    check(
        "bronze_doc_asset 扇入了本契约的**所有**源（少一个源就会漏触发）",
        bronze_up == doc_sources,
        f"bronze 上游 = {sorted(bronze_up)} / 期望 = {sorted(doc_sources)}",
    )
    check(
        "bronze 的上游里没有别的契约的源（record 的源不许挂到 doc 的 bronze 上）",
        not (bronze_up & {f"raw_{s}" for s in orc._SOURCES_BY_CONTRACT["record_event"]}),
        f"实际 {sorted(bronze_up)}",
    )
    silver_up = {k.to_user_string() for k in orc.SILVER_ASSETS["doc_asset"].dependency_keys}
    check("依赖边 bronze → silver 存在", silver_up == {BRONZE_NODE}, f"silver 上游 = {silver_up}")
    check("raw 没有上游（它是链头）", not orc.RAW_ASSETS[SOURCE].dependency_keys,
          f"raw 上游 = {orc.RAW_ASSETS[SOURCE].dependency_keys}")

    # 链长由契约决定：契约登记了 silver 就是三节，登记了 chunks 再加两节（解析 + 切片）。
    # 2026-12-03 起两个契约都有 silver 了（补的是 silver.record_current），所以两边都是三节 ——
    # 这条以前断言「record 是两节」，它红过一次，红得对：契约变了，链就该变。
    # 2026-12-04 加了解析与切片（只有 doc_asset 有），这里跟着契约走，不写死链长。
    for src, contract in (("seed_s3_apac", "doc_asset"), ("seed_record_apac", "record_event")):
        want = [orc.raw_asset_name(src), orc.bronze_asset_name(contract)]
        if orc.CONTRACTS[contract]["silver"]:
            want.append(orc.silver_asset_name(contract))
        # 记录是事件流，没有正文可切 —— 所以这一段只有文档契约才有。
        if orc.CONTRACTS[contract].get("chunks"):
            want.append(f"parse_{contract}")
            want.append(orc.CONTRACTS[contract]["chunks"].replace(".", "_"))
        got = [a.key.to_user_string() for a in orc.chain_for(src)]
        check(f"{src} 的链组成对（raw → bronze → silver → 解析 → 切片，跟着契约走）",
              got == want, f"实际 {got} / 期望 {want}")

    # ---------- ② 有数据 → 自动重算 ----------
    print("\n② 上游落了新行 → bronze 自动重算")
    spec = load_spec(SOURCE)
    keys_uploaded = make_seed.upload(spec, good=2, tag=stamp)
    print(f"        造了 {len(keys_uploaded)} 个新对象（2 好 + 2 坏，tag={stamp}）")

    # 造完立刻把清理挂到 atexit：这个脚本中途抛一次异常，残留对象就会留在 landing 桶里，
    # 然后**别的** DoD 因为「目录里多了几个不认识的 key」而红 —— 排查时会怀疑到别的模块头上。
    _cleanup = functools.partial(make_seed.delete, spec, keys_uploaded)
    atexit.register(_cleanup)

    commit_before = current_commit()
    r = run_graph(SOURCE, batch_id=batch_ok, ignore_cursor=True)

    if not check("整条链跑成功", r.success, "见下方各条"):
        print("        [FATAL] 链路失败，后续断言失去意义")
        make_seed.delete(spec, keys_uploaded)
        return 5

    raw_md, bronze_md = meta(r, RAW_NODE), meta(r, BRONZE_NODE)
    silver_md = meta(r, SILVER_NODE)
    check("raw 产出了 materialization 且带 metadata", raw_md is not None, str(raw_md))
    check("raw 落了 2 行（2 个好对象）", (raw_md or {}).get("rows_landed") == 2, f"实际 {raw_md}")
    check(
        "raw 的 metadata 里带着源和契约（UI 上能看出是哪个源、走的哪套契约）",
        (raw_md or {}).get("source_id") == SOURCE and (raw_md or {}).get("contract") == "doc_asset",
        f"实际 {raw_md}",
    )

    # 别断言 rows_rejected == 2：这里用的是 ignore_cursor=True，历史留下的坏对象会一起被重扫，
    # 计数是累计值（第一次写就是这样翻的车）。要精确，就查违规表里的 asset_ref ——
    # 那才是「本次这两个坏对象被拦住了」的直接证据。
    bad_refs = [f"s3://{k}" for k in keys_uploaded if "bad_" in k]
    with db.connection() as conn:
        got_bad = conn.execute(
            "SELECT count(DISTINCT asset_ref) FROM gov.contract_violation WHERE asset_ref = ANY(%s)",
            (bad_refs,),
        ).fetchone()[0]
    check(
        "本次 2 个坏对象都留了违规记录（按 asset_ref 精确核对）",
        got_bad == len(bad_refs) == 2,
        f"实际 {got_bad} 条 / 期望 {len(bad_refs)} 条；{bad_refs}",
    )

    check("bronze 真的跑了（skipped=False）", (bronze_md or {}).get("skipped") is False, f"实际 {bronze_md}")
    check(
        "bronze 记住了是哪一批喂的",
        (bronze_md or {}).get("upstream_batch") == raw_md.get("batch_id"),
        f"bronze={bronze_md.get('upstream_batch') if bronze_md else None} / raw={raw_md.get('batch_id')}",
    )
    commit_after_success = current_commit()
    check("这次确实写了 Nessie（commit 变了）", commit_after_success != commit_before,
          f"{commit_before[:10]}… → {commit_after_success[:10]}…")

    # ---------- ③ 上游失败 → 下游不跑 ----------
    print("\n③ 上游失败 → bronze / silver 压根没进")
    # 必须 ignore_cursor：② 的 record 即使落 0 行也会推水位，不忽略游标就 fetch 不到对象，
    # 作业会在 fetch 后正常返回 —— 那样测的是「没数据」，不是「失败了」。
    r_fail = run_graph(SOURCE, batch_id=batch_fail, ignore_cursor=True, inject_failure="record")
    check("整条链失败（success=False）", r_fail.success is False, f"实际 {r_fail.success}")
    check(
        "bronze 完全没有 materialization（不是跑了才报错，是没进）",
        meta(r_fail, BRONZE_NODE) is None,
        "如果这里有 materialization，说明失败没被拦住 —— 下游会拿旧数据算出新表",
    )
    check(
        "silver 也没有 materialization（三级链上不许漏传失败）",
        meta(r_fail, SILVER_NODE) is None,
        "silver 是链尾，它要是跑了，就会拿旧 bronze 算出「看起来新」的当前态",
    )

    # ---------- ④ 没新数据 → 跳过且不空转 ----------
    print("\n④ 同一批重跑（全部幂等键重复）→ 全链跳过、Nessie 不新增 commit")
    commit_before_retry = current_commit()
    r_retry = run_graph(SOURCE, batch_id=batch_ok, ignore_cursor=True)

    raw_retry = meta(r_retry, RAW_NODE)
    bronze_retry = meta(r_retry, BRONZE_NODE)
    silver_retry = meta(r_retry, SILVER_NODE)
    check("重跑成功", r_retry.success, "")
    check("raw 落 0 行（幂等键去重生效）", (raw_retry or {}).get("rows_landed") == 0, f"实际 {raw_retry}")
    check(
        "bronze 被跳过（skipped=True）",
        (bronze_retry or {}).get("skipped") is True,
        f"实际 {bronze_retry}",
    )
    check(
        "silver 跟着跳过（没因为上游「跑过一次」就自己动）",
        (silver_retry or {}).get("skipped") is True,
        f"实际 {silver_retry}",
    )
    check(
        "Nessie main 没有新增 commit —— 没白跑",
        current_commit() == commit_before_retry,
        f"{commit_before_retry[:10]}… 保持不变",
    )

    # ---------- ⑦ 扇入只认本 run 的源（这次的回归重点） ----------
    print("\n⑦ 扇入只认本 run 跑过的源（别的源的历史行数不许混进来）")
    by_source = (bronze_retry or {}).get("by_source")
    check(
        "bronze 的 by_source 里**只有**本源一条",
        isinstance(by_source, dict) and set(by_source) == {RAW_NODE},
        f"实际 {by_source}。若出现别的源，说明 run_id 过滤失效 —— "
        f"bronze 会读到上一次 apac 跑剩的 rows_landed，于是每次重跑都白算全量。",
    )
    check(
        "别的源的 raw asset 在这次 run 里没有被物化",
        all(meta(r_retry, f"raw_{s}") is None for s in sources if s != SOURCE),
        f"被物化的 raw：{[k for k in keys if k.startswith('raw_') and meta(r_retry, k)]}",
    )

    # ---------- ⑤ 传播：一次计算，两级产出 ----------
    print("\n⑤ silver 由 bronze 那次 plan 传播完成（没有第二次计算）")
    bronze_reported = (bronze_md or {}).get("downstream_silver_rows")
    check(
        "bronze 的 plan 输出里报了 silver 的处理行数",
        isinstance(bronze_reported, int) and bronze_reported > 0,
        f"downstream_silver_rows = {bronze_reported!r}（非 int 表示没解析到，见 silver 的 evidence）",
    )
    check(
        "silver asset 跑到了（skipped=False）",
        (silver_md or {}).get("skipped") is False,
        f"实际 {silver_md}",
    )
    # 证据必须来自上游那次 plan。若哪天有人给 silver 也加一次 restate，
    # evidence 会变成 fallback_plan_*，这条立刻红 —— 要拦的就是「两份活干一件事」。
    check(
        "silver 的证据来自「上游 plan 输出」，不是自己另跑一遍",
        (silver_md or {}).get("evidence") == "upstream_plan_output",
        f"evidence = {(silver_md or {}).get('evidence')!r}",
    )
    check(
        "两边报的是同一次计算（行数相等）",
        (silver_md or {}).get("propagated_rows") == bronze_reported,
        f"silver={silver_md.get('propagated_rows') if silver_md else None} / bronze={bronze_reported!r}",
    )

    # ---------- ⑥ 兜底分支 ----------
    print("\n⑥ 兜底：上游没给传播证据时，silver 自己收敛且幂等")
    # 这条分支平时不触发（正常路径上游一定报行数），正因如此才必须单独测 ——
    # 没测过的防御代码等于没有：真到 SQLMesh 改输出格式那天，它可能是错的。
    # 判定逻辑已经抽成纯函数 _silver_decide()，所以这里直接喂一个「没证据的上游」，
    # 不用伪造整个 run 的 metadata。
    fallback, fallback_md = orc._silver_decide(
        build_asset_context(),
        {"skipped": False, "downstream_silver_rows": None, "upstream_batch": "n/a"},
        "silver.doc_object",
    )
    check(
        "兜底路径被识别成 fallback_plan",
        fallback.get("evidence") == "fallback_plan",
        f"实际 {fallback}",
    )
    # 关键：兜底**不能**变成无条件重算。此时 silver 本来就对，plan 应该报 No changes。
    # 若这里返回了行数，说明兜底在偷偷全表重建 —— 那会把「已经对了」和「真错了」混成一件。
    check(
        "兜底跑完没有重算任何数据（幂等，No changes）",
        fallback.get("propagated_rows") is None,
        f"实际 {fallback}（metadata: {fallback_md}）",
    )

    # ---------- 清理与结论 ----------
    make_seed.delete(spec, keys_uploaded)
    atexit.unregister(_cleanup)
    print(f"\n已删除造数对象 {len(keys_uploaded)} 个（raw 里的行不动 —— 数据侧只增）")

    failed = [r for r in results if not r[1]]
    print("=" * 62)
    if failed:
        print(f"未通过 {len(failed)} 项：{[r[0] for r in failed]}")
        return 4
    print("编排成立：按源拆、依赖真、落库即触发、失败不下传、空转被拦住、传播一次不重算。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
