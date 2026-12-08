"""融合参数调优：**只在 dev 上搜，搜完只报分布不报冠军**（待办 36）。


────────────────────────────────────────────────────────────────────────
为什么需要一个单独的模块，而不是「评测时传个参数」
────────────────────────────────────────────────────────────────────────
待办 36 的实测是 hybrid 0.697 < vector 0.849，差 15.2pt。一个很自然的反应是
「调调权重就好了」，然后在 41 条上试二十组，挑最好的那组写进报告。

那条路的问题不在调参本身，在**挑**：41 条上试 20 组，最好那组几乎必然
比真实水平高几个点，而高出来的部分是噪声。它不会表现为「报告难看」，
它会表现为「报告好看但线上没变化」—— 后者更难查，因为它有一个成功的外表。

所以这个模块做的不是「找到最好的参数」，是三件事：

  ① 把搜索**限制在 dev**。holdout 在代码层面拒绝带参数运行（见
     `evaluate.run` 的 `_assert_holdout_no_tuning`）—— 不是靠自觉，
     是「拿 holdout 调参」这个动作在结构上做不到。
  ② 报**整个分布**，不只报冠军。26 条 dev，1 条 = 3.8pt。如果 40 组参数
     里只有 1 组能到 76%、其余都在 60% 上下，那 76% 是噪声不是最优解。
     判据是「邻域是否稳定」：好参数周围应该也是好的。
  ③ 报**和单路的差**，因为这是唯一有意义的参照。hybrid 调到 76% 而 vector
     单路就是 76%，那调的功夫全是白费 —— 融合没有贡献任何东西。
     这个数字必须在结论里，否则「从 67% 调到 76%」看起来像进步。


────────────────────────────────────────────────────────────────────────
搜索空间为什么只有这几维
────────────────────────────────────────────────────────────────────────
不做无脑网格。每一维都对应一个**已经知道有问题的假设**：

  w_lexical  等权的前提是「两路质量相当」，而实测 33% vs 85% —— 不成立。
             所以第一维就是「词法该占多少」。vector 固定 1.0 做基准：
             权重只有比值有意义（`fusion._normalized_weights` 会归一化），
             两个都搜等于把同一组搜两遍。

  k          RRF 的平滑常数，控制「两路都中」相对「一路第一」的优势。
             k 越小，头部优势越大 —— 也就是让 vector 的强项更突出。
             默认 60 是原论文值，但那是在「两路质量相当」的场合取的。

  cutoff_v   向量相关度门槛。它决定了进融合的候选池有多大：
             门槛高 → 词法路的候选更容易在「只有它命中」的情况下排上来。
             这一维和 w_lexical 有交互，所以要一起搜而不是分别调。

**不搜的**：`cutoff_lexical`（词法门槛 1 = 至少命中一档，往下调到 0
等于放行「两条 LIKE 都没中」的行，那不是调参是关掉词法路）、
`limit`（它只影响截断，不改变 top-5 里有什么 —— 除非 limit<5）。


────────────────────────────────────────────────────────────────────────
结论怎么读（写在这里，因为搜完人就容易忘）
────────────────────────────────────────────────────────────────────────
如果最优是 `w_lexical ≈ 0`，**结论不是「调好了」**，是
「这套编码器下融合不该开」。两者在报告上的长相一样（都是 hybrid 命中率上升），
但一个说「融合有用，之前配错了」，另一个说「融合没用，别开它」。
区分它们只需要问一句：**调完之后 hybrid 比 vector 单路高多少？**
答不出正数，就是后者。

用法：

    python -m serve.tune                 # 默认网格，只跑 dev
    python -m serve.tune --grid quick    # 少几组，快速看形状
"""

from __future__ import annotations

import itertools
import json
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import evaluate as ev  # noqa: E402

# 每一维的取值。**粗网格而不是细网格**：26 条数据上，细网格搜出来的
# 「最优」几乎全是噪声 —— 分辨率比样本噪声还细，那 0.04 的差别没有意义。
#
# **`cutoff_v` 必须包含 0 附近，哪怕直觉上「0 等于没有门槛」**。
# 第一版网格写的是 [0.15, 0.20, 0.25] —— 围着当时的默认值 0.20 排的，
# 结果 54 组全在 62%~71% 之间，而 vector 单路是 76%。
# 是「最优解不在网格里」这件事本身在提示：**旧参数可能就是错的**，
# 而不是「还没调到位」。搜索空间只围着旧值转，就永远发现不了旧值错。
GRIDS = {
    "full": {
        "w_lexical": [0.0, 0.15, 0.3, 0.5, 0.75, 1.0],
        "k": [10, 30, 60],
        "cutoff_v": [0.0, 0.05, 0.10, 0.15, 0.20],
    },
    "quick": {
        "w_lexical": [0.0, 0.3, 0.6, 1.0],
        "k": [60],
        "cutoff_v": [0.10, 0.20],
    },
}


def points(grid: str = "full") -> list[dict]:
    """把网格摊平成参数点列表。"""
    g = GRIDS[grid]
    out = []
    for w, k, cv in itertools.product(g["w_lexical"], g["k"], g["cutoff_v"]):
        out.append({
            "w_lexical": w,
            "k": k,
            "cutoff_v": cv,
            "fusion_kwargs": {
                "weights": {"lexical": w, "vector": 1.0},
                "k": k,
                "cutoffs": {"vector": cv},
            },
        })
    return out


def evaluate_point(pt: dict, split: str = "dev") -> dict:
    """在指定切分上跑一组参数。**split 只能是 dev** —— 见 `_assert_dev`。"""
    _assert_dev(split)
    rep = ev.run(split=split, mode="hybrid", label="tune",
                 fusion_kwargs=pt["fusion_kwargs"])
    return {
        **{k: pt[k] for k in ("w_lexical", "k", "cutoff_v")},
        "top_k_hit_rate": rep["metrics"]["top_k_hit_rate"],
        "refusal_accuracy": rep["metrics"]["refusal_accuracy"],
        "n": rep["n_cases"],
    }


def _assert_dev(split: str) -> None:
    """tune 只准碰 dev。

    这个检查看起来多余（调用方自己传 dev 不就行了），但它拦的是一种
    **不会报错、只会悄悄毁掉结论**的行为：有人想「既然 dev 上搜完了，
    顺手在 holdout 上确认一下最优参数」—— 那一刻 holdout 就变成了验收集，
    而报告里什么都看不出来。
    """
    if split != "dev":
        raise ValueError(
            f"tune 只能在 dev 上搜（收到 {split!r}）。"
            "拿 holdout 调参会让它变成验收集，而这件事在报告里看不出来 —— "
            "所以在这里拒绝，而不是靠记住。"
        )


def summarize(results: list[dict], baseline: dict) -> dict:
    """把一组结果压成「分布 + 参照」两件事，不挑冠军。"""
    rates = sorted(r["top_k_hit_rate"] for r in results if r["top_k_hit_rate"] is not None)
    if not rates:
        return {"n_points": len(results), "dist": None, "verdict": "全都没有命中率"}
    best = max(results, key=lambda r: (r["top_k_hit_rate"] or -1, -r["w_lexical"]))
    # 中位数而不是平均数：一组参数突然崩到 0（比如权重配得让某一路全被门槛挡掉）
    # 会把均值拉下来，而那种点是「坏点」不是「典型情况」。
    mid = rates[len(rates) // 2]
    # 邻域稳定性：和最优同 w_lexical 的其他点表现如何。
    # 只有 1 组能到最好、同一档的其他 k/cutoff 都掉下来，说明那个 76% 是运气。
    same_w = [r["top_k_hit_rate"] for r in results
              if r["w_lexical"] == best["w_lexical"] and r["top_k_hit_rate"] is not None]
    spread = (max(same_w) - min(same_w)) if same_w else None
    return {
        "n_points": len(results),
        "dist": {
            "best": rates[-1],
            "median": mid,
            "worst": rates[0],
        },
        "best_point": {k: best[k] for k in ("w_lexical", "k", "cutoff_v")},
        "neighborhood_spread": spread,
        "vs_vector": round((rates[-1] - baseline["vector"]) * 100, 1),
        "vs_hybrid_default": round((rates[-1] - baseline["hybrid"]) * 100, 1),
    }


def main() -> int:  # pragma: no cover - CLI
    import argparse

    ap = argparse.ArgumentParser(description="融合参数调优（只在 dev 上）")
    ap.add_argument("--grid", default="full", choices=sorted(GRIDS))
    ap.add_argument("--out", default=None, help="把完整结果写到这个 JSON")
    args = ap.parse_args()

    print("跑基线（三路，默认参数，dev）…")
    base = {}
    for m in ("lexical", "vector", "hybrid"):
        base[m] = ev.run(split="dev", mode=m, label=m)["metrics"]["top_k_hit_rate"]
    print(f"  lexical {base['lexical']:.0%}   vector {base['vector']:.0%}"
          f"   hybrid {base['hybrid']:.0%}")

    pts = points(args.grid)
    print(f"\n搜 {len(pts)} 组（dev 26 条，1 条 = 3.8pt）…")
    results = []
    for i, pt in enumerate(pts, 1):
        r = evaluate_point(pt)
        results.append(r)
        print(f"  [{i:2d}/{len(pts)}] w_lex={pt['w_lexical']:.2f} k={pt['k']:2d} "
              f"cut_v={pt['cutoff_v']:.2f} → {r['top_k_hit_rate']:.0%}")

    s = summarize(results, base)
    print("\n" + "=" * 62)
    print(f"分布：最好 {s['dist']['best']:.0%} / 中位 {s['dist']['median']:.0%}"
          f" / 最差 {s['dist']['worst']:.0%}（{s['n_points']} 组）")
    print(f"最优：w_lexical={s['best_point']['w_lexical']} k={s['best_point']['k']}"
          f" cutoff_v={s['best_point']['cutoff_v']}")
    print(f"邻域跨度：{s['neighborhood_spread']:.0%}"
          "（同 w_lexical 下 k/cutoff 变化带来的极差）" if s["neighborhood_spread"] is not None
          else "邻域跨度：—")
    print(f"vs vector 单路：{s['vs_vector']:+.1f}pt")
    print(f"vs hybrid 默认：{s['vs_hybrid_default']:+.1f}pt")
    print("=" * 62)

    if s["vs_vector"] <= 0:
        print("\n结论：调完之后 hybrid **仍然不如 vector 单路**。")
        print("这不是「还没调够」，是这套编码器（mock-hash-v1，字面相似）下")
        print("两路的信息高度重叠 —— 融合没有可融合的东西。")
        print("要真解决得换真嵌入；在那之前**别开 hybrid**，也别把这条记成「已优化」。")
    elif s["best_point"]["w_lexical"] == 0:
        print("\n结论：最优权重把词法压到了 0 —— 也就是「融合退化成向量单路」。")
        print("命中率上升是真的，但它说明的是「词法路在这里是负担」，不是「融合有效」。")
    else:
        print(f"\n结论：hybrid 比 vector 单路高 {s['vs_vector']:+.1f}pt，且最优权重"
              f" {s['best_point']['w_lexical']} 不是 0 —— 融合确实有贡献。")
        print("但这个数字是在 26 条 dev 上搜出来的，**必须**在 holdout 上验一次再写进报告。")

    if args.out:
        Path(args.out).write_text(json.dumps(
            {"baseline": base, "results": results, "summary": s},
            ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n完整结果已写入 {args.out}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
