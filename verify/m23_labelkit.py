"""DoD：标注辅助（服务于计划 C3 / C4 的人工那半）。

`serve/labelkit.py` 会**改真文件**（`data-model/evals/golden_v1.yaml`），
而改坏它的方式是安静的：少一个引号、缩进变了、注释被吞掉 ——
`yaml.safe_load` 照样读得出来，人也不会重读整份文件，直到某天发现
「这份评测集的说明怎么没了」。

所以这一组全部在一份**临时副本**上做，验完删掉。三件事：

  ① `fill` 是**文本手术**，不是 dump —— 注释、空行、顺序必须原样留着，
     只有那一条 case 的 `evidence_ids:` 行变。
  ② `fill` 不许写进「当前批次里不存在的锚点」—— 写进去不会报错，
     只会让这条 case 永远 miss，而那种 miss 长得像「检索没召回」。
  ③ `check` 的四种判定各自能触发，尤其 `partial_copy`：
     只填一个副本时判分是**交集**，返回另一个副本就变成假 miss。
     这个错不报错，只让命中率变小 —— 而变小的数字没人追。

退出码：
  0  全过
  3  环境没起来（PG / 没有 ready 批次）
  4  有条目没通过
"""

from __future__ import annotations

import shutil
import sys
import tempfile
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import evaluate as ev  # noqa: E402
from serve import labelkit as lk  # noqa: E402
from serve import lexical_index as lx  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


GOLDEN = Path(lk.DEFAULT_GOLDEN)

# 临时金标集：一条有答案类（待填）+ 一条无答案类。
# 无答案类不是凑数 —— `evaluate.load()` 会因为无答案类占比 < 10% 直接拒收，
# 少了它，下面所有调用都会在「读文件」这一步就抛错。
TMP_YAML = """\
# 这是 DoD 用的临时金标集，验完就删。
# 这行注释必须活下来 —— fill 要是用 yaml.safe_dump，它第一个没。
version: 1
scoring:
  top_k: 5
  min_no_answer_ratio: 0.10
cases:
  # ── 有答案类 ──────────────────────────────────────
  - id: t-001
    kind: error_code
    question: "E-1042 是什么错误"
    gold_answer: "重复扣款"
    # 下面这行会被 fill 改写，其他行一个字节都不该动
    evidence_ids: []
    note: 临时用例

  - id: t-002
    kind: no_answer
    question: "玻利维亚的食蚁兽迁徙路线是什么"
    gold_answer: null
    evidence_ids: []
    note: 无答案类（占比门槛要它）
"""


def main() -> int:
    tmpdir = Path(tempfile.mkdtemp(prefix="ctx_labelkit_"))
    tmp = tmpdir / "golden_tmp.yaml"
    tmp.write_text(TMP_YAML, encoding="utf-8")

    try:
        with lx.pg_conn() as conn:
            release_id = lk._ready_release(conn)
            row = conn.execute(
                "SELECT anchor_id, text FROM idx.chunk_lexical "
                "WHERE index_release_id = %s AND text LIKE %s ORDER BY anchor_id LIMIT 1",
                (release_id, "%E-1042%"),
            ).fetchone()
            if not row or not release_id:
                print("环境没起来：没有 ready 批次或找不到探针锚点")
                return 3
            anchor, text = row

        # ── 前置：自己造同文副本 ──────────────────────────────────────
        # 第一版是「直接拿真实语料里的副本」—— 那时候语料里满地都是（22 份，
        # 是 DoD 探针自己堆出来的，坑 62）。等那批副本被退役掉，这几条断言就一起红了，
        # 而**它们红得毫无信息量**：语料变干净不是回归。
        #
        # 所以改成自己造。判据是：一条 DoD 断言该依赖「被测代码的行为」，
        # 不该依赖「环境恰好脏」。靠脏环境才绿的断言，在环境干净的那天会骗人一整轮。
        planted: list[str] = []
        with lx.pg_conn() as conn:
            for i in range(3):
                cid, aid = f"chk_LKPROBE{i}", f"anc_LKPROBE{i}"
                conn.execute(
                    """
                    INSERT INTO idx.chunk_lexical
                           (index_release_id, chunk_id, asset_id, object_uri, anchor_id,
                            chunk_no, char_start, char_end, text, normalized_idents, source_id)
                    SELECT %s, %s, %s, %s, %s, 0, 0, 1, text, '', 'seed_verify'
                      FROM idx.chunk_lexical
                     WHERE index_release_id = %s AND anchor_id = %s
                    """,
                    (release_id, cid, f"doc_LKPROBE{i}", f"s3://probe/lkprobe_{i}.md",
                     aid, release_id, anchor),
                )
                planted.append(cid)
            conn.commit()
            copies = lk._same_text_anchors(conn, release_id, text)

        # ── ① fill 是文本手术 ─────────────────────────────────────────
        print("\n① fill 保留原文件的一切，只改 evidence_ids 那一行")
        before_lines = tmp.read_text(encoding="utf-8").splitlines()
        out = lk.fill("t-001", [anchor], golden=tmp, expand=False)
        after_lines = tmp.read_text(encoding="utf-8").splitlines()

        check("行数不变（没有插入 / 删除空行）", len(before_lines) == len(after_lines),
              f"{len(before_lines)} → {len(after_lines)}")
        check("注释还在（safe_dump 会把它吞掉）",
              any("这行注释必须活下来" in ln for ln in after_lines))
        changed = [i for i, (a, b) in enumerate(zip(before_lines, after_lines)) if a != b]
        check("全文只改了一行（注释 / 空行 / 别的 case 一个字节没动）",
              len(changed) == 1, f"{len(changed)} 处差异：{[before_lines[i] for i in changed][:3]}")
        check("目标行真的被改写了", out["before"] != out["after"],
              f"{out['before']!r} → {out['after']!r}")
        check("写进去的 id 与传入的一致", out["after"].count(anchor) == 1, out["after"])

        # 结构上还能被 runner 读回来（这才是「没改坏」的终局判据）
        _, cases = ev.load(tmp)
        c1 = next(c for c in cases if c.id == "t-001")
        check("改完之后 runner 读得出来，且 evidence_ids 变成传入的那个",
              c1.evidence_ids == [anchor], str(c1.evidence_ids))
        check("无答案类那条没被顺手改掉（fill 只碰点名的那条）",
              next(c for c in cases if c.id == "t-002").evidence_ids == [])

        # ── ② 不存在的锚点必须拒写 ────────────────────────────────────
        print("\n② 不存在的锚点：拒写，而不是写进去让它永远 miss")
        snapshot = tmp.read_text(encoding="utf-8")
        refused = False
        try:
            lk.fill("t-001", ["anc_DEADBEEFDEADBEEF"], golden=tmp, expand=False)
        except ValueError as e:
            refused = "不在当前批次" in str(e)
        check("拒写并说明原因", refused)
        check("文件一个字节没变（拒绝要发生在写之前）",
              tmp.read_text(encoding="utf-8") == snapshot)

        bad_fmt = False
        try:
            lk.fill("t-001", ["not-an-anchor"], golden=tmp, expand=False)
        except ValueError as e:
            bad_fmt = "不像 anchor_id" in str(e)
        check("形状不对也拒（拼错不会报错，只会永不命中）", bad_fmt)

        # ── ③ 同文副本：默认整组写进去 ────────────────────────────────
        print("\n③ 同文副本整组写入（判分是交集，漏填 = 假 miss）")
        check("同文副本能被找出来（本次造了 4 份，含原来那份）",
              len(copies) > 1, f"{len(copies)} 份：{copies[:3]}…")
        out2 = lk.fill("t-001", [anchor], golden=tmp, expand=True)
        _, cases2 = ev.load(tmp)
        got = next(c for c in cases2 if c.id == "t-001").evidence_ids
        check("整组都写进去了", set(got) == set(copies),
              f"写了 {len(got)} 个，同文组 {len(copies)} 个")
        check("结果可复现（再写一次不会翻倍）", out2["total"] == len(copies),
              str(out2))

        # ── ④ check 的四种判定 ───────────────────────────────────────
        print("\n④ check：四种问题各自能触发")
        tmp.write_text(TMP_YAML.replace(
            "    evidence_ids: []\n    note: 临时用例",
            f'    evidence_ids: ["{anchor}"]\n    note: 临时用例'), encoding="utf-8")
        res = lk.check(tmp)
        kinds = {p["kind"] for p in res["problems"]}
        check("只填一个副本 → 报 partial_copy", "partial_copy" in kinds, str(sorted(kinds)))
        check("partial_copy 不是「猜的」：它把没填的副本列出来了",
              any("同文还有" in p["detail"] for p in res["problems"] if p["kind"] == "partial_copy"))

        tmp.write_text(TMP_YAML.replace(
            "    evidence_ids: []\n    note: 临时用例",
            '    evidence_ids: ["anc_DEADBEEFDEADBEEF"]\n    note: 临时用例'), encoding="utf-8")
        kinds = {p["kind"] for p in lk.check(tmp)["problems"]}
        check("写了个不存在的锚点 → 报 missing_anchor", "missing_anchor" in kinds, str(sorted(kinds)))

        tmp.write_text(TMP_YAML.replace(
            "    evidence_ids: []\n    note: 临时用例",
            '    evidence_ids: ["anc_123"]\n    note: 临时用例'), encoding="utf-8")
        kinds = {p["kind"] for p in lk.check(tmp)["problems"]}
        check("形状不对 → 报 bad_format", "bad_format" in kinds, str(sorted(kinds)))

        tmp.write_text(TMP_YAML, encoding="utf-8")
        res0 = lk.check(tmp)
        check("一条没标时：报 unlabeled，且把它算作「不进分母」",
              any(p["kind"] == "unlabeled" for p in res0["problems"])
              and res0["stats"]["labeled"] == 0)
        check("语料里同文副本超过 3 份会被点出来（本次造了 4 份）",
              any(p["kind"] == "corpus_dup" for p in res0["problems"]),
              f"max_copies={res0['stats'].get('max_copies')}")

        # ── ⑤ suggest 只列未标注，且带副本数 ─────────────────────────
        print("\n⑤ suggest：只列还没标的，且把同文副本数标出来")
        rows = lk.suggest(tmp, k=3)
        ids = [r["case_id"] for r in rows]
        check("只列有答案类且未标注的那条（无答案类不受理）", ids == ["t-001"], str(ids))
        check("候选带 copies 与完整副本 id 列表",
              bool(rows) and all("copies" in c and c["copy_anchors"]
                                 for c in rows[0]["candidates"]),
              str(rows[0]["candidates"][0]["copies"]) if rows and rows[0]["candidates"] else "")
        check("没写文件（suggest 是只读的）",
              tmp.read_text(encoding="utf-8") == TMP_YAML)

        print(f"\n（临时文件：{tmp}）")
    finally:
        # 造出来的副本必须自己收走。理由和 m2 清 `_verify/` 一样：
        # **测试自己负责准备干净的前置状态**，别指望下一个断言善后。
        # m13 里有一条「索引行数 = 服务视图块数」，这些残留会让它红，
        # 而报告只会说「索引多了 3 行」。
        if planted:
            with lx.pg_conn() as conn:
                conn.execute(
                    "DELETE FROM idx.chunk_lexical WHERE chunk_id = ANY(%s)", (planted,)
                )
                conn.commit()
        shutil.rmtree(tmpdir, ignore_errors=True)

    total = len(results)
    passed = sum(1 for _, ok, _ in results if ok)
    print("\n" + "=" * 78)
    print(f"{passed}/{total} 通过")
    if passed != total:
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  ✗ {label}")
                if detail:
                    print(f"    {detail}")
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
