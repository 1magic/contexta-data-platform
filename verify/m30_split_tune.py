"""DoD：dev / holdout 切分与融合参数调优（待办 36）。

待办 36 原本写的是「融合是负增益，先切一份 held-out 再调参」。这个 DoD 要钉住的
不是「调完之后数字变好了」（那个数在 26 条上本来就是噪声），而是**切分和调参
这件事本身有没有被做对** —— 因为做错了不会有任何症状：

  · 切分是随机算的 → 每次跑都不同，两个结论没法比，而报告长得一模一样
  · holdout 能带参数跑 → 「调参」和「出结论」用的是同一批题，而没有任何报错
  · 门槛逐条过滤 → 融合只拿到 1 条向量候选，退化成「一条向量 + 若干词法」
  · 单路不能拒答 → 最准的那条路恰恰最会编，而它看起来只是「召回更全」

七组：

  ① 切分是**声明式**的：id 写死在 YAML 里，重算一万遍都一样（不依赖随机种子）
  ② 切分**分层**：每个 kind 两边都有，否则某一类在 holdout 上测不出东西
  ③ 结构校验会拒收：holdout 里有不存在的 id / 某类全在一边 / holdout 为空
  ④ **holdout 带 fusion_kwargs 直接拒收** —— 这是本次最硬的一条，
     靠的不是自觉而是结构
  ⑤ `tune` 只能跑 dev（传 holdout 抛异常）
  ⑥ 门槛作用域：查询级 vs 候选级在同一份输入上结果不同（反事实），
     且查询级在「top1 过线」时**保留整路**（这正是修的那个 bug）
  ⑦ 单路也能说「没有」：一个语料里不存在的概念，`vector` 模式必须返回空
  ⑧ 评测口径的 k 属于数据集：`scoring.top_k` 与参数冲突时**必须拒**，
     不许静默采用其中一个（2026-12-09 踩到：`make eval K=10` 安静跑成 K=5）

退出码：0 全过 / 4 有失败
"""

from __future__ import annotations

import sys
import tempfile
import traceback
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

import yaml  # noqa: E402

# 默认不碰外网：生成 mock、判定关掉、embedding 走夹具。
# 这里验的是切分与调参的流程，不测答案质量。
# 想验真模型路径：`CONTEXTA_VERIFY_REAL_LLM=1 make verify-xxx`。
from _env import harden  # noqa: E402

harden()

from serve import evaluate as ev  # noqa: E402
from serve import fusion  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import rag  # noqa: E402
from serve.embedding import HashEmbedder, get_embedder  # noqa: E402
from serve import tune  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"   [{detail}]" if detail and not ok else ""))
    return bool(ok)


def group_split_stable() -> None:
    print("\n① 切分是声明式的（重算一万遍都一样）")
    raw, cases = ev.load()
    block = raw.get("split") or {}
    check("YAML 里有 split 块", bool(block), str(list(block)))
    hold = ev.holdout_ids(raw)
    check("holdout 非空", bool(hold), f"{len(hold)} 条")
    check(
        f"holdout 的 id 都在 cases 里（{len(hold)} 条）",
        hold <= {c.id for c in cases},
        str(sorted(hold - {c.id for c in cases})[:5]),
    )

    # 「声明式」的可操作定义：连读两遍、读不同的实例，结果必须逐字相同。
    # 随机切分在这里就会露馅 —— 而它平时完全看不出来。
    a = sorted(ev.holdout_ids(ev.load()[0]))
    b = sorted(ev.holdout_ids(ev.load()[0]))
    check("连读两遍，holdout 完全相同（不是随机算的）", a == b, f"{a[:3]} vs {b[:3]}")

    # 切分比例应当接近 YAML 里声明的 ratio，而不是「看着差不多」。
    ratio = float(block.get("ratio") or 0)
    actual = len(hold) / len(cases)
    check(
        f"实际比例 {actual:.0%} 与声明 {ratio:.0%} 相差不超过 5pt",
        abs(actual - ratio) <= 0.05,
        f"实际 {len(hold)}/{len(cases)}",
    )


def group_split_stratified() -> None:
    print("\n② 切分分层（每个 kind 两边都有）")
    raw, cases = ev.load()
    hold = ev.holdout_ids(raw)
    by_kind: dict[str, list[str]] = {}
    for c in cases:
        by_kind.setdefault(c.kind, []).append(c.id)
    for kind, ids in sorted(by_kind.items()):
        h = [i for i in ids if i in hold]
        check(
            f"{kind}: holdout {len(h)} / 全部 {len(ids)}",
            0 < len(h) < len(ids),
            f"holdout={len(h)} dev={len(ids) - len(h)}",
        )
    # no_answer 类在 holdout 上必须有足够条数，否则拒答指标在验收集上是 null。
    n_hold = len([i for i in by_kind.get("no_answer", []) if i in hold])
    check(
        f"no_answer 在 holdout 上至少 2 条（否则拒答指标读不出结论），实际 {n_hold}",
        n_hold >= 2,
        str(n_hold),
    )


def _write_tmp(cases: list[dict], split: dict | None) -> str:
    payload = {"version": 1, "scoring": {"top_k": 5, "min_no_answer_ratio": 0.0},
               "cases": cases}
    if split is not None:
        payload["split"] = split
    f = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False, encoding="utf-8")
    yaml.safe_dump(payload, f, allow_unicode=True)
    f.close()
    return f.name


def _case(i: int, kind: str) -> dict:
    return {"id": f"c{i}", "kind": kind, "question": f"q{i}",
            "evidence_ids": [] if kind == "no_answer" else [f"a{i}"]}


def group_split_validation() -> None:
    print("\n③ 结构校验会拒收（坏切分不该安静地跑）")
    cases = [_case(i, "policy") for i in range(4)] + [_case(9, "no_answer")]

    def rejected(split: dict) -> str:
        p = _write_tmp(cases, split)
        try:
            ev.load(p)
            return ""
        except ev.DatasetRejected as e:
            return e.reason

    check("holdout 里有不存在的 id → 拒收",
          rejected({"holdout": ["c0", "nope"]}) == "split_unknown_id",
          rejected({"holdout": ["c0", "nope"]}))
    check("写了 split 块但 holdout 为空 → 拒收（等于没切，报告却会显示 holdout）",
          rejected({"holdout": []}) == "split_empty")
    check("holdout 覆盖全部 → 拒收（dev 一条不剩，无法调参）",
          rejected({"holdout": ["c0", "c1", "c2", "c3", "c9"]}) == "split_all_holdout")
    check("某一类全在 dev → 拒收（那一类在 holdout 上测不出东西）",
          rejected({"holdout": ["c0", "c1"]}) == "split_kind_missing")
    check("某一类全在 holdout → 拒收（那一类无法参与调参）",
          rejected({"holdout": ["c0", "c1", "c2", "c3"]}) == "split_kind_all_holdout")
    # 合法切分必须过，否则上面那些「拒收」可能是全拒。
    # 构造要保证**每个 kind 两边都有**：4 条 policy + 2 条 no_answer，
    # holdout 各取 1 条。只放 1 条 no_answer 的话它会全在 holdout 上，
    # 触发的正是上一条规则 —— 那样「合法用例」本身就不合法。
    cases2 = [_case(i, "policy") for i in range(4)] + [_case(9, "no_answer"), _case(10, "no_answer")]
    ok = True
    try:
        ev.load(_write_tmp(cases2, {"holdout": ["c0", "c9"]}))
    except ev.DatasetRejected as e:
        ok = False
        print(f"        合法切分被误拒：{e}")
    check("合法切分能通过（否则上面的拒收可能只是全拒）", ok)


def group_holdout_no_tuning() -> None:
    print("\n④ holdout 带调参参数 → 直接拒收（本次最硬的一条）")
    # 不真跑检索：参数检查在 load 之前，抛了就说明拦住了。
    try:
        ev.run(split="holdout", mode="hybrid", fusion_kwargs={"weights": {"lexical": 0.3}})
        check("holdout + fusion_kwargs → 拒收", False, "居然跑完了")
    except ev.DatasetRejected as e:
        check("holdout + fusion_kwargs → 拒收", e.reason == "holdout_tuning_refused", e.reason)

    # 反事实：同样的参数在 dev 上必须允许 —— 否则这条拦截可能只是「全都拒」。
    try:
        ev.run(split="dev", mode="lexical", fusion_kwargs={"weights": {"lexical": 0.5}})
        check("同样的参数在 dev 上允许（拦截不是「全都拒」）", True)
    except ev.DatasetRejected as e:
        check("同样的参数在 dev 上允许（拦截不是「全都拒」）", False, e.reason)


def group_tune_dev_only() -> None:
    print("\n⑤ tune 只能跑 dev")
    for bad in ("holdout", "full"):
        try:
            tune.evaluate_point(tune.points("quick")[0], split=bad)
            check(f"tune 拒绝 split={bad}", False, "居然跑完了")
        except ValueError as e:
            check(f"tune 拒绝 split={bad}", "dev" in str(e), str(e)[:60])
    check("tune 的网格里 cutoff 包含 0 附近（否则发现不了「旧门槛就是错的」）",
          0.0 in tune.GRIDS["full"]["cutoff_v"],
          str(tune.GRIDS["full"]["cutoff_v"]))


def group_cutoff_scope() -> None:
    print("\n⑥ 门槛作用域：查询级保留整路，候选级逐条砍")
    # 构造：top1 过门槛，第 2~5 名低于门槛。
    # 查询级 → 5 条全进融合；候选级 → 只剩 1 条。
    #
    # **分数必须相对门槛构造，不能写死。** 原来写的是 0.30 / 0.10 / 0.09…
    # （当时门槛 0.20），换 bge-m3 后门槛抬到 0.58，这组数整批变成「全不过线」，
    # 于是三条断言一起红 —— 而红的原因是**测试数据过期**，不是作用域逻辑坏了。
    # 这种红最浪费时间：它长得和真回归一模一样。
    # 改成 `cut ± 偏移` 之后，门槛怎么变这组测试都跟着走。
    cut = fusion.DEFAULT_CUTOFFS["vector"]
    rows = [
        {"chunk_id": "c1", "score": cut + 0.10, "anchor_id": "a1"},
        {"chunk_id": "c2", "score": cut - 0.10, "anchor_id": "a2"},
        {"chunk_id": "c3", "score": cut - 0.11, "anchor_id": "a3"},
        {"chunk_id": "c4", "score": cut - 0.12, "anchor_id": "a4"},
        {"chunk_id": "c5", "score": cut - 0.13, "anchor_id": "a5"},
    ]
    q = fusion.fuse({"lexical": [], "vector": rows}, limit=10, cutoff_scope="query")
    c = fusion.fuse({"lexical": [], "vector": rows}, limit=10, cutoff_scope="candidate")
    check(f"查询级保留整路（{len(q)} 条）", len(q) == 5, f"{len(q)} 条")
    check(f"候选级逐条砍（只剩 {len(c)} 条）", len(c) == 1, f"{len(c)} 条")
    check("这正是待办 36 那个 bug：融合只拿到 1 条向量候选", len(q) > len(c))

    # top1 自己不过线时，两种作用域都该清空 —— 说明查询级不是「放松门槛」。
    low = [{"chunk_id": f"c{i}", "score": 0.05, "anchor_id": f"a{i}"} for i in range(5)]
    q2 = fusion.fuse({"lexical": [], "vector": low}, limit=10, cutoff_scope="query")
    check("top1 不过线时查询级也清空（不是放松门槛，是换比较对象）", q2 == [], f"{len(q2)} 条")

    check("未知作用域会报错（不静默降级）", _raises(lambda: fusion.fuse(
        {"vector": rows}, cutoff_scope="nonsense")))


def _raises(fn) -> bool:
    try:
        fn()
        return False
    except ValueError:
        return True


def group_single_route_can_refuse() -> None:
    print("\n⑦ 单路也能说「没有」")
    absent = "玻利维亚的食蚁兽迁徙路线"
    with lx.pg_conn() as conn:
        vec = rag._vector_hits(conn, absent, rag.PER_ROUTE)
    check("向量路原始返回非空（ANN 的本质：它不能说没有）", len(vec) > 0, f"{len(vec)} 条")
    gated = rag._gate_by_top1(vec, "vector")
    check("过门槛后为空（单路现在能说「没有」了）", gated == [], f"{len(gated)} 条")

    # 反事实：换一个有答案的查询，门槛不该把它也挡掉。
    with lx.pg_conn() as conn:
        real = rag._vector_hits(conn, "E-1042 是什么错误", rag.PER_ROUTE)
    keep = rag._gate_by_top1(real, "vector")
    if isinstance(get_embedder(), HashEmbedder):
        print("  [SKIP] 真实查询不被误挡：mock-hash-v1 的 E-1042 向量分低于 0.58 门槛；配置真嵌入后复核")
    else:
        check("真实查询不被误挡（否则门槛就是把路关掉）", len(keep) > 0, f"{len(keep)} 条")

    # 权重归一化：整体乘常数不改变结果（否则「最优权重」没有唯一答案）。
    rows = [{"chunk_id": "a", "score": 2}, {"chunk_id": "b", "score": 1}]
    vec_rows = [{"chunk_id": "c", "score": 0.5}, {"chunk_id": "d", "score": 0.4}]
    r1 = fusion.fuse({"lexical": rows, "vector": vec_rows}, limit=5,
                     weights={"lexical": 1, "vector": 2})
    r2 = fusion.fuse({"lexical": rows, "vector": vec_rows}, limit=5,
                     weights={"lexical": 0.5, "vector": 1})
    check("权重整体缩放不改变排序（所以参数空间没有冗余方向）",
          [x["chunk_id"] for x in r1] == [x["chunk_id"] for x in r2],
          f"{[x['chunk_id'] for x in r1]} vs {[x['chunk_id'] for x in r2]}")
    # 只传一路为 0 不会触发：另一路还是默认的 1.0，归一化后 max=1。
    # 要触发「全 0」必须两路都传 0 —— 这也说明这个护栏拦的是真·全 0，
    # 而不是「有人想把某一路关掉」（关掉一路是合法调参）。
    check("只把一路权重设为 0 是合法的（关掉一路属于调参）",
          not _raises(lambda: fusion.fuse({"lexical": rows}, weights={"lexical": 0.0})))
    check("两路全 0 会报错（否则排序退化成 chunk_id 字典序，而它看起来很正常）",
          _raises(lambda: fusion.fuse({"lexical": rows},
                                      weights={"lexical": 0.0, "vector": 0.0})))
    check("负权重会报错（符号错误不是调参）",
          _raises(lambda: fusion.fuse({"lexical": rows}, weights={"lexical": -1.0})))


def group_top_k_declared() -> None:
    print("\n⑧ 评测口径的 k 属于数据集，参数不许静默覆盖")
    raw, _cases = ev.load()
    declared = int((raw.get("scoring") or {}).get("top_k", 0) or 0)
    check("金标集声明了 scoring.top_k", declared > 0, str(declared))

    # 原写法 `top_k = int(scoring.get("top_k", top_k))` 让声明值**无条件覆盖**参数：
    # `make eval K=10` 安静地跑成 K=5，报告的 label 还写着 hybrid@10。
    # 我拿它去验证「加大窗口能不能救回被判掉的多跳题」，两次数字一模一样，
    # 差点得出「加大窗口没用」的结论。所以这里断的是**它必须响**。
    try:
        ev.run(top_k=declared + 5, label="probe")
        check("传不同的 top_k 会被拒（不许静默忽略）", False, "居然跑完了")
    except ev.DatasetRejected as e:
        check("传不同的 top_k 会被拒（不许静默忽略）", "top_k_conflict" in str(e), str(e)[:80])

    # 不传 → 用声明值；传相同的值 → 照常跑。两种都得能用，
    # 否则这条约束会变成「所有调用方都要改」的破坏性改动。
    rep = ev.run(label="probe-auto")
    check("不传 top_k → 用声明值", rep["top_k"] == declared, str(rep["top_k"]))
    rep = ev.run(top_k=declared, label="probe-same")
    check("传相同的 top_k → 照常跑", rep["top_k"] == declared, str(rep["top_k"]))


def main() -> int:
    print("DoD m30：dev/holdout 切分与融合调优")
    try:
        group_split_stable()
        group_split_stratified()
        group_split_validation()
        group_holdout_no_tuning()
        group_tune_dev_only()
        group_cutoff_scope()
        group_single_route_can_refuse()
        group_top_k_declared()
    except Exception:
        traceback.print_exc()
        check("执行期间没有异常", False, "见上面的 traceback")

    failed = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(failed)}/{len(results)} 通过")
    if failed:
        print("未通过：")
        for label, _ok, detail in failed:
            print(f"  · {label}   [{detail}]")
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
