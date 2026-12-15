"""DoD：解析层（平台）+ 端到端新文档（ADR 0014）。

切片口径 / 锚点回指 / chunk_id 稳定断言已迁到 `data-model/tests/model/chunk.py`；
本脚本保留解析失败可见、解析幂等、归一化与「新文档走完整条链」。

这条链是 P1 的最后一截（计划：raw → chunk → 索引 → answer 全通）。它以前不存在的原因
不是漏了，是**整条链上没有任何一层存过正文**：raw/bronze/silver 只搬元数据
（uri / sha256 / title…），正文一直在 S3 躺着。所以这里要证的不是「跑通了」，
而是三件容易假装做到、实际做不到的事：

  ① **失败可见**：解不出来（pdf/docx）和对象没了（历史版本被清理）必须各自留痕，
     不能静默丢。一份解不出的文档如果连一行都没有，「解析成功率」就是个谜。
  ② **切分口径只有一处**：解析层算 block_count、SQLMesh 算 chunk 行数，
     两个实现对同一份文档必须给同一个答案。这是全链路里最容易悄悄分叉的地方 ——
     分叉了不会报错，只是「这份文档应该有 5 块，实际 3 块」，没人会主动去查。
  ③ **锚点能回指**：拿 (uri, char_start, char_count) 去原文截，必须逐字等于 chunk 正文。
     这是 P2「锚点可解析率 100%」的前置条件：此刻不对，后面接索引、接答案引用全是错的放大。

另外证两条工程性质：
  ④ 幂等：解析按内容指纹去重，重跑不产新行；切片是全量重算，但 chunk_id 集合必须不变
     （变了说明 id 里没有绑定内容，历史引用会静默指错）。
  ⑤ 新文档进来自动出切片：造一份已知三段结构的 markdown，走完整条链看结果。

退出码：
  0  全过
  3  环境没起来（SQLMesh 缺 / Trino 不通 / 表读不到）
  4  DoD 有条目没通过
  5  执行链路失败（接入 / plan 报错）
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

PLATFORM = Path(__file__).resolve().parents[2]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"  # 仅用于尚未迁移的 SQLMesh 工程（sqlmesh/）
sys.path.insert(0, str(PLATFORM))

from ingest import fetch, registry, run as runner  # noqa: E402
from parse.run import parse_all  # noqa: E402

COMPOSE = PLATFORM / "infra" / "docker-compose.yml"
from runtime.sqlmesh.compose import ensure_project  # noqa: E402
TRANSFORMS = ensure_project(DATA_MODEL)
SQLMESH = Path(sys.executable).parent / "sqlmesh"

TEXT = "iceberg.bronze.doc_text"
CHUNK = "iceberg.silver.doc_chunk"
PROBE_SOURCE = "seed_verify"

# 允许出现的状态。加新状态时这里必须同步加 —— 否则「一个新的失败类型悄悄出现」
# 会被当成正常分布，而 DoD 依然全绿。
KNOWN_STATUS = {
    "ok",
    "unsupported_format",
    "empty",
    "object_missing",
    "content_mismatch",
    "error",
}

results: list[tuple[str, bool, str]] = []


def check(label: str, ok: bool, detail: str = "") -> bool:
    results.append((label, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"\n        {detail}" if detail else ""))
    return ok


def trino(sql: str) -> tuple[int, str]:
    p = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "trino",
         "trino", "--execute", sql, "--output-format", "TSV"],
        capture_output=True,
        text=True,
        timeout=180,
    )
    return p.returncode, (p.stdout.strip() if p.returncode == 0 else (p.stderr or p.stdout).strip())


def rows(sql: str) -> list[tuple[str, ...]]:
    rc, out = trino(sql)
    if rc != 0:
        return []
    return [tuple(line.split("\t")) for line in out.splitlines() if line.strip()]


def scalar(sql: str) -> str | None:
    got = rows(sql)
    return got[0][0] if got else None


def apply_sqlmesh(*args: str) -> tuple[int, str]:
    p = subprocess.run(
        [str(SQLMESH), "plan", "prod", "--auto-apply", "--no-prompts", *args],
        cwd=str(TRANSFORMS),
        capture_output=True,
        text=True,
        timeout=900,
    )
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def put_object(key: str, body: bytes, title: str) -> None:
    fetch.client().pipe(
        key,
        body,
        ContentType="text/markdown",
        # 中文元数据必须百分号编码：S3 自定义元数据只收 ASCII
        Metadata={"owner": "data-platform@contexta", "title": quote(title, safe="")},
    )


def main() -> int:
    print("=" * 62)
    print("解析 + 切片 DoD：字节 → 正文 → 可回指的块")

    # ---------- ⓪ 预检 ----------
    print("\n⓪ 预检")
    if not SQLMESH.exists():
        print(f"  [FATAL] 找不到 {SQLMESH}，先 make env")
        return 3
    if scalar("SELECT 1") != "1":
        print("  [FATAL] Trino 连不上，先 make up")
        return 3
    if scalar(f"SELECT count(*) FROM {TEXT}") is None:
        print(f"  [FATAL] {TEXT} 读不到 —— 先跑 python -m parse.run")
        return 3
    if scalar(f"SELECT count(*) FROM {CHUNK}") is None:
        print(f"  [FATAL] {CHUNK} 读不到 —— 先 make plan / make transform")
        return 3
    total = int(scalar(f"SELECT count(*) FROM {TEXT}") or 0)
    check("SQLMesh 在、Trino 通、两张表都读得到", total > 0, f"doc_text {total} 行")

    # ---------- ① 失败可见：每个非 ok 行都得说清为什么 ----------
    print("\n① 失败可见：没解出正文的行都有原因")
    statuses = {r[0]: int(r[1]) for r in rows(f"SELECT parse_status, count(*) FROM {TEXT} GROUP BY 1")}
    unknown = set(statuses) - KNOWN_STATUS
    check("状态值都在已知集合里", not unknown, f"出现了没登记的状态：{unknown}" if unknown else f"{statuses}")

    no_reason = scalar(
        f"SELECT count(*) FROM {TEXT} WHERE parse_status <> 'ok' AND (parse_error IS NULL OR parse_error = '')"
    )
    check(
        "非 ok 的行都带 parse_error（不是空白一条）",
        no_reason == "0",
        f"{no_reason} 行没有原因 —— 「解不出来」但不说为什么，等于让人去翻日志",
    )

    ok_but_empty = scalar(
        f"SELECT count(*) FROM {TEXT} WHERE parse_status = 'ok' AND (text IS NULL OR char_count = 0)"
    )
    check(
        "ok 的行一定有正文（空文档不会被算成成功）",
        ok_but_empty == "0",
        f"{ok_but_empty} 行标了 ok 却没有正文 —— 那会让解析成功率虚高",
    )

    # ---------- ② 幂等：按内容指纹去重，重跑不产新行 ----------
    print("\n② 幂等：再跑一次解析，不产生任何新行")
    # **先自行收敛**：全量套件里，前面几条 verify（m2/m5/m6）会往 _verify/ 里造对象，
    # 那些对象被接进了 raw/bronze，但没人解析过。不先把这批消化掉，
    # 「第二次解析」拿到的就不是真空转 —— 而断言会以「幂等坏了」的面目失败，指向完全错误的方向。
    # 这条教训和 m10 那次（sensor 的 tick 混进 job_ticks）是同一类：**断言没把起始状态圈定清楚**。
    first = parse_all()
    if first.parsed:
        print(f"        先收敛：补解析了前序 verify 造的 {first.parsed} 份对象")
    before = scalar(f"SELECT count(*) FROM {TEXT}")
    again = parse_all()
    after = scalar(f"SELECT count(*) FROM {TEXT}")
    check(
        "第二次解析 parsed=0、行数不变",
        again.parsed == 0 and before == after,
        f"parsed={again.parsed} 行数 {before} → {after}（跳过 {again.skipped} 个已解析内容版本）",
    )

    # ---------- ③ 归一化：切片依赖的三个前提 ----------
    print("\n③ 归一化：CRLF / 连续空行 / 行尾空白都清掉了")
    crlf = scalar(f"SELECT count(*) FROM {TEXT} WHERE text LIKE '%' || CHR(13) || '%'")
    check("没有 CR（只留 LF）", crlf == "0", f"{crlf} 行还带回车 —— 会让同一份文档切出不同的块数")

    blanks = scalar(f"SELECT count(*) FROM {TEXT} WHERE text LIKE '%' || CHR(10) || CHR(10) || CHR(10) || '%'")
    check("没有连续三个换行", blanks == "0", f"{blanks} 行有空空行 —— 会切出一堆空块")

    trail = scalar(f"SELECT count(*) FROM {TEXT} WHERE REGEXP_LIKE(text, '[ \\t]' || CHR(10))")
    check("没有行尾空白", trail == "0", f"{trail} 行有行尾空格 —— 会让锚点偏移")

    # ---------- ⑧ 新文档进来自动出切片 ----------
    print("\n⑧ 新文档：造一份已知三段结构的 markdown，走完整条链")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    batch = datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%MZ")
    spec = registry.load(PROBE_SOURCE)
    key = f"{spec.root}{stamp}/chunkprobe.md"
    # 时间戳必须落进**每一段正文**，不能只写在标题里 —— 和 m13 的 lexprobe 同一个坑。
    # 标题是单独一块，正文两块逐字节相同，于是每跑一次回归就往语料里加一份同文副本，
    # 而标注判分是交集：副本数就是「标一条要填几个锚点」。基准会自己动（坑 62）。
    # 这几条断言看的是结构（3 块 / 偏移 / heading_level），不比对正文，
    # 所以往正文里拌 stamp 不影响它们。
    blocked = (
        f"# 切片探针 {stamp}\n\n"
        f"第二段：这是正文的第一句话。（探针 {stamp}）\n\n"
        f"第三段：结束。（探针 {stamp}）\n"
    )
    put_object(key, blocked.encode(), f"切片探针 {stamp}")
    if runner.run(spec.source_id, batch_id=batch, ignore_cursor=True) != 0:
        print("  [FATAL] 接入探针文档失败")
        return 5
    rc, out = apply_sqlmesh("--restate-model", "bronze.doc_asset")
    if rc != 0:
        print(f"  [FATAL] restate bronze 失败：\n{out[-800:]}")
        return 5
    parsed = parse_all()
    check("新文档被解析出来（parsed > 0）", parsed.parsed > 0, f"本次解析 {parsed.parsed} 行，状态 {parsed.by_status}")

    # ── 先让 silver.doc_object 收敛，再切 ────────────────────────────────
    # doc_chunk 现在 JOIN silver.doc_object 只切「当前版本」（一份文档改过一次内容
    # 就有两个 asset_id，不这么切的话新旧两版会一起变成 chunk，答案可能过时）。
    # 代价是这条链上多了一个**必须先跑到的上游**：新对象进了 bronze.doc_text，
    # 但 doc_object 还是 upsert 的旧态，JOIN 一行都匹配不上 —— 切片 silently 变成 0 块。
    # 这不是「多此一举的 refresh」：独立跑 doc_chunk 的 restate 会拿到一个空交集，
    # 而空交集的表现是「文档没被切」，看起来像切分算法的 bug。
    # 两张表放进**同一个 plan**：SQLMesh 按 DAG 自己定顺序（doc_chunk 依赖 doc_object），
    # 分成两次 plan 只是多付一次全环境 diff 的钱（实测每次 20–30 秒），并不更安全。
    # 判据：「谁先谁后」能交给工具算的，就不要用两次调用去表达。
    rc, out = apply_sqlmesh(
        "--restate-model", "silver.doc_object",
        "--restate-model", "silver.doc_chunk",
    )
    if rc != 0:
        print(f"  [FATAL] restate silver.doc_object + doc_chunk 失败：\n{out[-800:]}")
        return 5

    got = rows(
        f"SELECT chunk_no, char_start, char_count, text FROM {CHUNK} "
        f"WHERE object_uri LIKE '%{stamp}/chunkprobe.md' ORDER BY chunk_no"
    )
    check("探针文档恰好切出 3 块", len(got) == 3, f"实际 {len(got)} 块：{[g[-1][:24] for g in got]}")
    if len(got) == 3:
        expect_first = f"# 切片探针 {stamp}"
        check(
            "第一块是标题行、锚点从 0 开始",
            got[0][1] == "0" and got[0][3] == expect_first,
            f"char_start={got[0][1]} 文本={got[0][3][:30]!r}",
        )
        gap_ok = all(
            int(got[i + 1][1]) == int(got[i][1]) + int(got[i][2]) + 2 for i in range(len(got) - 1)
        )
        check(
            "块之间正好隔两个换行（偏移没有漂）",
            gap_ok,
            f"偏移序列 {[(g[1], g[2]) for g in got]}",
        )
        check(
            "标题块被识别成 heading_level=1",
            scalar(
                f"SELECT heading_level FROM {CHUNK} WHERE object_uri LIKE '%{stamp}/chunkprobe.md' ORDER BY chunk_no LIMIT 1"
            ) == "1",
        )

    # ---------- 汇总 ----------
    print("\n" + "=" * 62)
    passed = sum(1 for _, ok, _ in results if ok)
    print(f"{passed}/{len(results)} 通过")
    if passed != len(results):
        print("\n未通过：")
        for label, ok, detail in results:
            if not ok:
                print(f"  · {label}　{detail}")
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main())
