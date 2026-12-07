"""标注辅助（计划 C3 / C4 里「只能人做」的那一半）：把「捞锚点」这件事降到点几下。

## 它不做什么

**它不产出标注。** 锚点必须是「人看过原文之后认定的答案位置」，
而不是「检索碰巧返回了什么」。用检索结果去标注「检索应该返回什么」，
等于让被考的人自己出题 —— 它会稳定地考满分，而那个满分说明不了任何事。
这条边界写死在这里：`suggest` 只把候选**摆出来**，选哪个仍然是人。

## 它做什么

三件事，每件都对着一个具体的、已经实测到的出错方式：

| 子命令 | 解决什么 |
|---|---|
| `suggest` | 对着 `silver.evidence_anchor` 手抄 anchor_id，抄错一位就永远 miss 且看不出原因 |
| `check` | 标完之后没人复核：锚点还在不在索引里、同文副本填全了没有 |
| `fill` | 直接改 YAML 会丢注释（`yaml.safe_dump` 不保留），而这份文件的注释是主要信息 |

## 为什么「同文副本」要自动展开

实测过的一条：当前语料里查 `E-1042` 会拿到**四条**命中，正文逐字相同、
只是分属四份文档（见 `evals/README.md`）。

判分是 `set(top_ids) & set(evidence_ids)` —— **交集**。
只填其中一个副本的话，检索返回另一个副本时交集为空，判成 `miss`。
于是命中率虚低，人去优化检索，而检索根本没毛病。这个错**不会报错**，
它只让一个数字变小 —— 而变小的数字没人追。

所以 `suggest` 会把同文副本一起列出来，`fill` 默认把它们**整组写进去**。
`--no-expand` 可以在「我就要只标一块」时关掉它（有这种场景，但要自己说出口）。

## 退出码

`check` 有问题是 **2**（不是 1）：1 留给「脚本自己坏了」，
而「标注有问题」是它的**正常输出**，像 `make gate` 的 3 一样。
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from serve import evaluate  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve import rag  # noqa: E402

DEFAULT_GOLDEN = evaluate.DEFAULT_GOLDEN

# anchor_id 的形状：`anc_` + 16 位大写 hex。写死是因为**拼错的 id 不会报错**，
# 它只是永远匹配不上 —— 而那种失败长得和「检索没召回」一模一样。
ANCHOR_RE = re.compile(r"^anc_[0-9A-F]{16}$")

_EVIDENCE_LINE = re.compile(r"^(\s*)evidence_ids\s*:")


# ------------------------------------------------------------------ 读索引


def _same_text_anchors(conn, release_id: str, text: str) -> list[str]:
    """和这块**正文逐字相同**的所有锚点（含自己）。判分是交集，所以这一组要整组填。"""
    rows = conn.execute(
        "SELECT anchor_id FROM idx.chunk_lexical "
        "WHERE index_release_id = %s AND text = %s ORDER BY anchor_id",
        (release_id, text),
    ).fetchall()
    return [r[0] for r in rows]


def _ready_release(conn) -> str:
    row = conn.execute(
        "SELECT index_release_id FROM idx.index_release WHERE state = 'ready' LIMIT 1"
    ).fetchone()
    return row[0] if row else ""


def _anchor_in_index(conn, release_id: str, anchor_id: str) -> bool:
    if not release_id:
        return False
    row = conn.execute(
        "SELECT 1 FROM idx.chunk_lexical WHERE index_release_id = %s AND anchor_id = %s LIMIT 1",
        (release_id, anchor_id),
    ).fetchone()
    return row is not None


# ------------------------------------------------------------------ suggest


def suggest(golden=None, k: int = 5, mode: str = "hybrid",
            only: list[str] | None = None) -> list[dict]:
    """给每条**未标注**的有答案类 case 跑一次检索，把候选摆出来（不写文件）。"""
    _, cases = evaluate.load(golden)
    todo = [c for c in cases if c.kind != "no_answer" and not c.evidence_ids]
    if only:
        keep = set(only)
        todo = [c for c in todo if c.id in keep]

    out: list[dict] = []
    with lx.pg_conn() as conn:
        for c in todo:
            # 只跑 retrieve，不跑生成：标注要的是「候选在哪」，答案由人写。
            # 顺带省掉一次生成，跑 60 条时这个差别不小。
            hits, rel, strategy = rag.retrieve(c.question, k, mode)
            release_id = rel.get("index_release_id", "")
            cands = []
            for rank, h in enumerate(hits, 1):
                same = _same_text_anchors(conn, release_id, h.get("text", ""))
                cands.append({
                    "rank": rank,
                    "anchor_id": h.get("anchor_id", ""),
                    "chunk_id": h.get("chunk_id", ""),
                    "score": h.get("score"),
                    "rrf_score": round(float(h.get("rrf_score") or 0), 6),
                    "sources": h.get("sources", []),
                    "preview": (h.get("text") or "").strip().replace("\n", " ")[:60],
                    "copies": len(same),
                    "copy_anchors": same,
                })
            # 人只要挑一个候选，工具把这一组同文副本展开成完整的 id 列表。
            picks = {c["rank"]: c["copy_anchors"] for c in cands}
            out.append({
                "case_id": c.id,
                "kind": c.kind,
                "question": c.question,
                "gold_answer": c.gold_answer,
                "strategy": strategy,
                "release_id": release_id,
                "candidates": cands,
                "picks": picks,
            })
    return out


def render_suggest(rows: list[dict]) -> str:
    if not rows:
        return "没有待标注的有答案类 case（都标完了，或者金标集里只有无答案类）。"
    lines: list[str] = []
    for r in rows:
        lines.append("=" * 78)
        lines.append(f"{r['case_id']}  [{r['kind']}]  {r['question']}")
        if r["gold_answer"]:
            lines.append(f"  期望答案：{r['gold_answer']}")
        lines.append(f"  检索方式：{r['strategy']}  批次：{r['release_id'] or '<没有 ready 批次>'}")
        if not r["candidates"]:
            lines.append("  **一条候选都没有** —— 先别标这条，去查语料里到底有没有这段。")
            lines.append("")
            continue
        for c in r["candidates"]:
            tag = f"同文 {c['copies']} 份" if c["copies"] > 1 else ""
            lines.append(f"  [{c['rank']}] {c['anchor_id']}  score={c['score']}  "
                         f"rrf={c['rrf_score']}  {'+'.join(c['sources'])}  {tag}")
            lines.append(f"      {c['preview']}")
        best = r["candidates"][0]
        # 提示里给**完整 id 列表**而不是序号：序号会随语料变，id 不会。
        lines.append("")
        lines.append(f"  若第 1 条就是答案（同文 {best['copies']} 份会一起写进去）：")
        lines.append(f"    make label-pick CASE={r['case_id']} "
                     f"ANCHORS={','.join(best['copy_anchors'])}")
        lines.append("  若不对，换一个候选，把它的 anchor_id 换成上面那一行里的值即可。")
        lines.append("")
    return "\n".join(lines)


# ------------------------------------------------------------------ check


def check(golden=None) -> dict:
    """标注体检。**只看当前 ready 批次** —— 索引里没有的锚点，永远不可能命中。"""
    problems: list[dict] = []
    stats: dict = {}
    try:
        _, cases = evaluate.load(golden)
    except evaluate.DatasetRejected as e:
        return {"ok": False, "stats": {}, "problems": [{"kind": e.reason, "detail": e.detail}]}

    with lx.pg_conn() as conn:
        release_id = _ready_release(conn)
        labeled = 0
        for c in cases:
            if c.kind == "no_answer":
                continue
            if not c.evidence_ids:
                problems.append({"kind": "unlabeled", "case_id": c.id,
                                 "detail": "有答案类但没标 evidence_ids → 这条不进任何分母"})
                continue
            labeled += 1
            bad = [a for a in c.evidence_ids if not ANCHOR_RE.match(a)]
            for a in bad:
                problems.append({"kind": "bad_format", "case_id": c.id,
                                 "detail": f"{a!r} 不像 anchor_id（anc_ + 16 位大写 hex）"})

            present = [a for a in c.evidence_ids if _anchor_in_index(conn, release_id, a)]
            for a in c.evidence_ids:
                if a not in present:
                    problems.append({"kind": "missing_anchor", "case_id": c.id,
                                     "detail": f"{a} 不在当前 ready 批次里（索引重建过 / 抄错了）"})

            # 同文副本有没有填全：只填一个的后果是假的 miss，而它不报错。
            if present and release_id:
                rows = conn.execute(
                    "SELECT text FROM idx.chunk_lexical "
                    "WHERE index_release_id = %s AND anchor_id = ANY(%s)",
                    (release_id, present),
                ).fetchall()
                texts = {r[0] for r in rows}
                want: set[str] = set()
                for t in texts:
                    want.update(_same_text_anchors(conn, release_id, t))
                missing = sorted(want - set(c.evidence_ids))
                if missing:
                    problems.append({
                        "kind": "partial_copy", "case_id": c.id,
                        "detail": f"同文还有 {len(missing)} 个副本没填：{', '.join(missing[:6])}"
                                  + (" …" if len(missing) > 6 else ""),
                    })

        stats = {
            "case_count": len(cases),
            "labeled": labeled,
            "unlabeled": sum(1 for p in problems if p["kind"] == "unlabeled"),
            "no_answer": sum(1 for c in cases if c.kind == "no_answer"),
            "release_id": release_id,
            "by_kind": _count_kinds(cases),
            "max_copies": _max_copies(conn, release_id),
        }
        # 语料里同一段正文的最大副本数。**它是标注成本的乘数** ——
        # 21 份就是每条 case 要填 21 个 id，而且下次 verify 之后可能变成 22。
        # 这不是标注工具能修的，它说明语料本身在长（见 README 待办 29）。
        if stats["max_copies"] > 3:
            problems.append({
                "kind": "corpus_dup", "case_id": "-",
                "detail": f"语料里同一段正文最多有 {stats['max_copies']} 份副本。"
                          f"每多一份，标一条 case 就要多填一个 id —— "
                          f"先看 `make corpus-check` 是谁贡献的，"
                          f"再决定 `make retire` 退役还是补文档",
            })
    by_kind_problems: dict[str, int] = {}
    for p in problems:
        by_kind_problems[p["kind"]] = by_kind_problems.get(p["kind"], 0) + 1
    stats["problems"] = by_kind_problems
    # 同一类问题几十条时，全打出来没人看；按类折叠，留前几条做样本。
    return {"ok": not problems, "stats": stats, "problems": problems}


def _count_kinds(cases) -> dict[str, int]:
    out: dict[str, int] = {}
    for c in cases:
        out[c.kind] = out.get(c.kind, 0) + 1
    return out


def _max_copies(conn, release_id: str) -> int:
    """同一段正文最多出现在几块里。1 是健康值；3 以上说明语料在重复。"""
    if not release_id:
        return 0
    row = conn.execute(
        "SELECT coalesce(max(n), 0) FROM ("
        "  SELECT count(*) AS n FROM idx.chunk_lexical"
        "   WHERE index_release_id = %s GROUP BY text) x",
        (release_id,),
    ).fetchone()
    return int(row[0] or 0)


def render_check(res: dict) -> str:
    s = res["stats"]
    lines: list[str] = []
    if s:
        lines.append(f"批次 {s.get('release_id') or '<没有 ready 批次>'}")
        lines.append(f"共 {s.get('case_count')} 条：已标注 {s.get('labeled')}，"
                     f"未标注 {s.get('unlabeled')}，无答案类 {s.get('no_answer')}  "
                     f"（{s.get('by_kind')}）")
        lines.append(f"语料最大同文副本：{s.get('max_copies')} 份（1 是健康值）")
    groups: dict[str, list[dict]] = {}
    for p in res["problems"]:
        groups.setdefault(p["kind"], []).append(p)
    labels = {
        "unlabeled": "还没标（这条不进分母）",
        "bad_format": "id 形状不对（拼错不会报错，只会永远不命中）",
        "missing_anchor": "锚点不在当前批次（索引重建过 / 抄错了）",
        "partial_copy": "同文副本没填全（会造成假的 miss）",
        "corpus_dup": "语料有重复副本（标注成本按副本数翻倍）",
    }
    if not groups:
        lines.append("没有发现问题。")
    for kind, items in groups.items():
        lines.append("")
        lines.append(f"── {labels.get(kind, kind)}：{len(items)} 条")
        for p in items[:5]:
            cid = p.get("case_id", "-")
            lines.append(f"   {cid}: {p['detail']}")
        if len(items) > 5:
            lines.append(f"   … 还有 {len(items) - 5} 条同类")
    return "\n".join(lines)


# ------------------------------------------------------------------ fill


def fill(case_id: str, anchors: list[str], golden=None, expand: bool = True,
         dry_run: bool = False) -> dict:
    """把锚点写回 YAML。**文本级替换，不是 dump** —— 这份文件的注释是主要信息。

    只动那一条 case 的 `evidence_ids:` 行，其余字节不变。理由：
    `yaml.safe_dump` 会把所有注释和空行规格化掉，而 `golden_v0.yaml` 里的注释
    解释了「为什么这条留着」「为什么无答案类必须有」—— 那些是这份文件最贵的部分。
    """
    p = Path(golden or DEFAULT_GOLDEN)
    lines = p.read_text(encoding="utf-8").splitlines()

    picked: list[str] = []
    for a in anchors:
        if not ANCHOR_RE.match(a):
            raise ValueError(f"{a!r} 不像 anchor_id（anc_ + 16 位大写 hex）")
        if a not in picked:
            picked.append(a)

    with lx.pg_conn() as conn:
        release_id = _ready_release(conn)
        unknown = [a for a in picked if not _anchor_in_index(conn, release_id, a)]
        if unknown:
            # 写进去也不会报错，只会让这条永远 miss —— 所以宁可在写之前拦下来。
            raise ValueError(f"这些锚点不在当前批次（{release_id}）里：{', '.join(unknown)}")
        if expand:
            rows = conn.execute(
                "SELECT text FROM idx.chunk_lexical WHERE index_release_id = %s AND anchor_id = ANY(%s)",
                (release_id, picked),
            ).fetchall()
            for t in {r[0] for r in rows}:
                for a in _same_text_anchors(conn, release_id, t):
                    if a not in picked:
                        picked.append(a)

    # 定位那条 case 的 evidence_ids 行：从 `- id: xxx` 往下找，直到下一个 `- id:`。
    start = None
    for i, ln in enumerate(lines):
        if ln.strip() == f"- id: {case_id}":
            start = i
            break
    if start is None:
        raise ValueError(f"golden 里没有 case {case_id}")
    end = len(lines)
    for j in range(start + 1, len(lines)):
        if lines[j].lstrip().startswith("- id:"):
            end = j
            break
    hit = None
    for j in range(start, end):
        if _EVIDENCE_LINE.match(lines[j]):
            hit = j
            break
    if hit is None:
        raise ValueError(f"case {case_id} 里没有 evidence_ids 这一行（格式变了？）")

    indent = _EVIDENCE_LINE.match(lines[hit]).group(1)
    body = ", ".join(json.dumps(a, ensure_ascii=False) for a in picked)
    new_line = f"{indent}evidence_ids: [{body}]"
    old_line = lines[hit]
    lines[hit] = new_line

    if not dry_run:
        p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"case_id": case_id, "path": str(p), "before": old_line.strip(),
            "after": new_line.strip(), "written": not dry_run,
            "expanded_from": len(anchors), "total": len(picked)}


# ------------------------------------------------------------------ CLI


def main() -> int:  # pragma: no cover - CLI
    import argparse

    ap = argparse.ArgumentParser(description="标注辅助（C3 / C4）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_s = sub.add_parser("suggest", help="给未标注的 case 列候选（不改文件）")
    p_s.add_argument("--golden", default=None)
    p_s.add_argument("--k", type=int, default=5)
    p_s.add_argument("--mode", default="hybrid")
    p_s.add_argument("--case", default=None, help="只看某一条")

    p_c = sub.add_parser("check", help="标注体检（锚点在不在、副本填全没）")
    p_c.add_argument("--golden", default=None)
    p_c.add_argument("--json", action="store_true")

    p_f = sub.add_parser("fill", help="把锚点写回 YAML（保留注释）")
    p_f.add_argument("--case", required=True)
    p_f.add_argument("--anchors", required=True, help="逗号分隔的 anchor_id")
    p_f.add_argument("--golden", default=None)
    p_f.add_argument("--no-expand", action="store_true", help="不自动补同文副本")
    p_f.add_argument("--dry-run", action="store_true")

    args = ap.parse_args()

    if args.cmd == "suggest":
        rows = suggest(args.golden, k=args.k, mode=args.mode,
                       only=[args.case] if args.case else None)
        print(render_suggest(rows))
        return 0

    if args.cmd == "check":
        res = check(args.golden)
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            print(render_check(res))
        return 0 if res["ok"] else 2

    anchors = [a.strip() for a in args.anchors.split(",") if a.strip()]
    try:
        out = fill(args.case, anchors, golden=args.golden,
                   expand=not args.no_expand, dry_run=args.dry_run)
    except ValueError as e:
        print(f"没写：{e}", file=sys.stderr)
        return 2
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
