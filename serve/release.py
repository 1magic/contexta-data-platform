"""发布控制面骨架（计划 B15）：manifest 生成 + 指针切换。

这一层的作用不是「记录发了什么」，是**让「不能发布」成为一件机器能说出口的事**。

计划里那条规矩写在 PR 阶段（§6.11）：

    跨仓不变量的唯一检查点：发布前的 manifest 校验。
    两个仓各自绿了，不代表「数据版 + 索引版」是配对的。

也就是说：`make verify` 全绿、两个仓都干净，仍然可能发出去一个
「索引钉的是昨天的数据」的版本。因为没有任何单仓的测试能同时看到两边。
所以配对校验**只能**放在发布口。


────────────────────────────────────────────────────────────────────────
为什么「没有评测证据就拒绝生成」要写成代码，不能写成流程
────────────────────────────────────────────────────────────────────────
今晚做 B12 时发现：这个项目**没有真实语料，也没有标注评测集**。
于是「融合有没有让召回变好」这件事无法验证（见 ADR 0005 末尾）。

这种情况下最自然的走向是：先发出去，评测以后再补。

而它一定会变成「永远不补」——因为发布之后没有任何东西会提醒你。
所以这条校验放在**生成 manifest 的那一刻**，而不是放在发布后的检查清单里：

    没有评测报告 → make_manifest() 抛 MissingEvidence → 没有 release_id → 指针切不过去
                → 服务读到的还是上一版。

代价是：**在你补出评测集之前，这个项目发不出去新版本。** 这是刻意的。
一个「能发但没证据」的通道，迟早会被用来发没证据的东西。


────────────────────────────────────────────────────────────────────────
指针为什么必须每请求读一次
────────────────────────────────────────────────────────────────────────
「改指针即生效，不重启服务」——这句话如果实现成「进程启动时读一次放进全局变量」，
那它就不成立，而且**看起来成立**：回滚脚本跑完、指针确实改了、然后你去重启服务，
一切正常。直到某天有人回滚完忘了重启，服务带着旧版本跑了一整天，
而这期间所有人都以为已经回滚了。

所以 `current_pointer()` 每次都查库，并且**千万不要给它加 lru_cache**。
一次 PG 主键查询是亚毫秒级的事，而「以为回滚了其实没有」是事故级的事。
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for p in (str(PLATFORM), str(CTX / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import fixture  # noqa: E402
from serve import llm  # noqa: E402
from serve import lexical_index as lx  # noqa: E402
from serve.embedding import get_embedder  # noqa: E402

# 六个组件。**这份元组就是契约本身** —— 组件存在 jsonb 里，
# 数据库管不住「有没有这六个键」，只能靠这里和 `check_components()`。
#
# 为什么是这六个（每一个都回答「这次发布用了什么」的一个维度）：
#   catalog           元数据目录的实现（换掉它，快照 id 的含义就变了）
#   data_snapshot     数据版本（Nessie commit）—— 跨仓配对的锚点
#   data_fingerprint  SQLMesh 模型指纹（模型没改但数据被 restate 过，commit 会变、指纹不变）
#   index_release     索引批次（它的 data_release_id 必须等于 data_snapshot）
#   embedding_model   编码器（换了它就是一次完整重建，不能新旧混用）
#   llm_provider      生成模型（换了它，同样的证据会产出不同的话）
COMPONENTS = (
    "catalog",
    "data_snapshot",
    "data_fingerprint",
    "index_release",
    "embedding_model",
    "llm_provider",
)

# 红线必须包含的阈值。发布时就把「什么情况下自动回滚」写死，
# 而不是出事了再商量 —— 事后定阈值的组织，最后都会定成「再观察观察」。
REDLINE_KEYS = ("error_rate", "p95_latency_ms", "refusal_rate")

DEFAULT_ENV = os.environ.get("CONTEXTA_RELEASE_ENV", "prod")


class ManifestRefused(Exception):
    """manifest 拒绝生成。**这是这个模块最重要的返回值**，不是错误处理。

    调用方拿到的不是「出错了」，是「按规矩这次不该发」，两者要分开：
    前者该重试，后者该去补证据。
    """

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


def pg_conn():
    return lx.pg_conn()


# ------------------------------------------------------------------ 六组件


def collect_components(index_release_id: str | None = None) -> dict:
    """把六个组件各自当前的值收集起来。

    `data_snapshot` **必须取自 Nessie main（此刻的数据），不能取自索引批次记录的那个值。**
    这一点我第一版写反了，写成了「两边用同一个来源取，校验才可靠」—— 那是错的：

        用同一个来源取两边，等于自己跟自己比，永远相等，校验恒真。

    配对校验要抓的是「索引落后于数据」：文档改了、数据版本往前走了、而索引还是旧的。
    这种情况下 Nessie main 与索引批次里钉的 commit **不同** —— 只有从两个不同来源取，
    这个差异才可能出现。从索引批次里取，等于让索引自己证明自己是最新的。
    """
    emb = get_embedder()
    live_snapshot = lx.data_release()  # ← 数据此刻的版本（唯一权威来源）

    with pg_conn() as conn:
        if index_release_id:
            row = conn.execute(
                "SELECT index_release_id, data_release_id FROM idx.index_release "
                "WHERE index_release_id = %s",
                (index_release_id,),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT index_release_id, data_release_id FROM idx.index_release "
                "WHERE state = 'ready'"
            ).fetchone()
        if row is None:
            raise ManifestRefused("no_index_release", "没有 ready 批次，先 make index")
        index_rid, index_data_release = row

        # 语料指纹。第一版这里取的是 SQLMesh 的模型指纹，结果恒为 "unknown" ——
        # 这个 PG 实例里根本没有 `sqlmesh` schema 的表（SQLMesh 的 state 不在我们这个库里）。
        # 一个恒为占位值的组件等于没有这个组件，而它会静默地让「六组件齐」这道校验形同虚设。
        #
        # 改用 `corpus_fingerprint`：它是「这批 chunk 的内容指纹」，由
        # (chunk_id, anchor_id, text 哈希) 的有序集合算出来 —— 正是「这次发布覆盖的是哪版数据」
        # 这个问题的答案，而且和批次号用的是同一个函数，不会两处算法不一致。
        #
        # 代价是发布时要读一遍 silver（约 200ms）。可以接受：发布不是高频操作，
        # 而发布时读不到数据本来就该失败 —— 不允许「数据读不到，但先发出去」。
        fingerprint = lx.corpus_fingerprint(lx.read_chunks())

    return {
        "catalog": f"nessie@main/{live_snapshot[:12]}",
        # 数据此刻的版本。与索引批次里钉的那个值可能不同 —— 那正是配对校验要抓的东西。
        "data_snapshot": live_snapshot,
        "data_fingerprint": fingerprint,
        "index_release": index_rid,
        "embedding_model": emb.name,
        "llm_provider": llm.provider_name(),
    }


# 占位值。一个组件的值是这些的时候，等于没有这个组件 —— 但它能让
# 「六组件齐」这道校验绿。第一版就踩过：`data_fingerprint` 恒为 "unknown"，
# 校验放行，manifest 里写着「指纹 unknown」，看起来一切正常。
_PLACEHOLDERS = {"", "-", "unknown", "none", "null", "n/a", "tbd"}


def check_components(components: dict) -> None:
    """六个别缺、别空、别是占位值。**一次把所有缺的都说出来**，不要一个个报。"""
    missing = [
        k for k in COMPONENTS
        if str(components.get(k, "")).strip().lower() in _PLACEHOLDERS
    ]
    extra = [k for k in components if k not in COMPONENTS]
    if missing:
        raise ManifestRefused("components_incomplete", "缺 " + ", ".join(missing))
    if extra:
        # 多出来的键不拒绝，只提醒：它可能是 P3 要加的新组件（比如 canary 配置）。
        # 拒绝会让「先加字段后改常量」变成不可能，而那个顺序恰恰是正常的演进顺序。
        print(f"[warn] components 里有未知键：{', '.join(extra)}", file=sys.stderr)


# ------------------------------------------------------------------ 证据与红线


def check_eval_evidence(conn, eval_report_id: str | None, index_release: str | None = None) -> dict:
    """评测证据必须**存在、通过、真的评过东西、而且评的是这一批**。

    前三个条件缺一不可：
      · 不存在      → 没评过；
      · passed=false → 评了没过；
      · golden_set_size=0 → 有一张写着「通过」的空报告。这一条最像形式主义，
        而它恰恰是最常见的糊弄方式：建一条记录，指标写 0，passed 写 true。

    后两个条件是 2026-12-09 补的（迁移 0022），它们回答的是前三个回答不了的问题：
    **这份证据为谁作证。** 前三个都过了，报告也可能完全不能用来发布 ——
    见下面两段。

    返回报告本身，好让 manifest 的调用方把它记进日志。
    """
    if not eval_report_id:
        raise ManifestRefused(
            "no_eval_evidence",
            "没有 eval_report_id。这个项目当前没有标注评测集（见 ADR 0005 末尾），"
            "所以这条校验会一直拒 —— 那是它的职责，不是 bug",
        )
    row = conn.execute(
        "SELECT eval_report_id, golden_set_size, passed, metrics, llm_name, judge_name, index_release "
        "FROM ops.eval_report WHERE eval_report_id = %s",
        (eval_report_id,),
    ).fetchone()
    if row is None:
        raise ManifestRefused("eval_report_missing", f"{eval_report_id} 在库里不存在")
    if not row[2]:
        raise ManifestRefused("eval_report_failed", f"{eval_report_id} 的 passed=false")
    if row[1] <= 0:
        raise ManifestRefused(
            "eval_report_empty", f"{eval_report_id} 的 golden_set_size=0（空报告不算证据）"
        )

    # ── ① 只有 live 报告能当发布证据（2026-12-09，17:05 收紧）──────────────
    #
    # 三个旧条件（存在 / passed / 规模>0）回答的是「评过吗、过了吗、真评了东西吗」。
    # 发布需要的是另一个问题：「这份数是不是此刻的系统量出来的」。
    #
    # `:replay` 显然不是 —— 它一次网络调用都没发，读的是夹具文件。
    #
    # ── 为什么 `:record` 也不行（当天上午我判错了，这里纠正）──────────────
    #
    # 上午的理由是「它真调用了模型，只是同时把结果写进了夹具」。这句话对
    # **空夹具目录下的第一次录制**成立，对**增量补缺**不成立：
    # `record` 模式下已有的键直接读盘（`embedding.py` 的
    # `elif not self._refresh and fixture.exists(...)`），只有缺的键才真调。
    #
    # 于是第二次 `RECORD=1` 跑出来的报告，数字是**混合来源**：一部分来自夹具、
    # 一部分来自此刻的模型，而报告里没有任何一列看得出哪条是哪种。
    # 它带着 `:record` 后缀，看上去像「真跑过」，实际可能九成是复读。
    #
    # 「可第一次录制全是真跑啊」—— 对，但「这是不是第一次录制」取决于
    # **跑之前夹具目录是不是空的**，那是环境状态，不是报告属性。
    # 用环境状态给报告背书，等于说「这台机器上跑过，所以这份报告可信」。
    #
    # 判据收成一句话：**只有 `live` 产出的报告能当证据。** 它不是「更严」，
    # 是终于问对了问题 —— 名字里有没有后缀，是报告自己带的信息。
    # 逃生路是现成的：`make eval REAL=1 PUB=1`，一分四十五秒，它不读也不写夹具。
    llm_name, judge_name = row[4], row[5]
    modes = {
        f"{field}={name!r}（{fixture.mode_of(name)}）"
        for field, name in (("llm_name", llm_name), ("judge_name", judge_name))
        if fixture.mode_of(name)
    }
    if modes:
        raise ManifestRefused(
            "eval_report_not_live",
            f"{eval_report_id} 不是在 live 模式下产出的：{' / '.join(sorted(modes))}。"
            f"`replay` 读的是夹具；`record` 是增量补缺 —— 已有的键读盘、只有缺的才真调，"
            f"所以它的数字是混合来源，名字上看不出哪条是哪种。"
            f"发布前用 `make eval REAL=1 PUB=1` 重跑一份（不读也不写夹具）",
        )

    # ── ② 证据必须钉在要发布的那个批次上（迁移 0022）────────────────────
    #
    # 这一条防的失效方向跟前一条相反：尺子没变，**对象变了**。
    # 2026-12-09 实际撞上的：手上唯一一份干净报告是在数据 `d4d4dacd` 上跑出来的，
    # 当天回归让数据前进到 `f8a5b425`，索引重建出新批次，而发布要对齐的是新批次。
    # 报告里当时没有任何一列能看出这件事，`checklist` 也照样判「评测证据 ✓」。
    #
    # `NULL` 一律拒，不给「老报告放行」的例外：
    # 那一列的值是 `NULL` 时，语义是「不知道它评的是哪一批」，不是「评的是当前这批」。
    # 把「不知道」当「没问题」，是这个项目里反复出现过的那类错误
    # （`checklist` 的「待定」不是通过、`gate` 的「没法比」不降级成 pass）。
    # 逃生路是现成的：重跑一份带值的新报告，`make eval REAL=1 PUB=1` 一分四十五秒。
    if index_release is not None:
        evaluated = row[6]
        if evaluated is None:
            raise ManifestRefused(
                "eval_report_unversioned",
                f"{eval_report_id} 不知道自己评的是哪个索引批次（`index_release` 为 NULL）。"
                f"「不知道」不能当「没问题」—— 重跑一份即可，`make eval REAL=1 PUB=1`",
            )
        if evaluated != index_release:
            raise ManifestRefused(
                "eval_report_stale",
                f"{eval_report_id} 评的是索引批次 {evaluated}，"
                f"而这次要发布的是 {index_release} —— 证据和对象不是同一个东西。"
                f"数据前进后请重跑：`make eval REAL=1 PUB=1`",
            )

    return {
        "eval_report_id": row[0],
        "golden_set_size": row[1],
        "metrics": row[3],
        "index_release": row[6],
    }


def check_redlines(redlines: dict | None) -> dict:
    """红线必须定义，且每一项都是正数。

    为什么要求正数：`error_rate: 0` 是个看起来严格、实际永远不触发的值
    （误差率恰好等于 0 的概率极低），`p95_latency_ms: 0` 同理。
    这类「安全但无效」的红线比没定义更糟：它让人以为有保护。
    """
    redlines = redlines or {}
    missing = [k for k in REDLINE_KEYS if k not in redlines]
    if missing:
        raise ManifestRefused("redlines_incomplete", "缺 " + ", ".join(missing))
    bad = [k for k in REDLINE_KEYS if not isinstance(redlines[k], (int, float)) or redlines[k] <= 0]
    if bad:
        raise ManifestRefused(
            "redlines_invalid", "阈值必须是正数：" + ", ".join(f"{k}={redlines.get(k)!r}" for k in bad)
        )
    return {k: redlines[k] for k in REDLINE_KEYS}


# ------------------------------------------------------------------ manifest


def components_digest(components: dict) -> str:
    """组件集合的短标识。键排序、值转字符串，保证同一份组件必然同一个 digest。"""
    payload = json.dumps(
        {k: str(components[k]) for k in sorted(components)}, ensure_ascii=False, sort_keys=True
    )
    return hashlib.sha256(payload.encode()).hexdigest()[:16]


def make_manifest(
    eval_report_id: str | None = None,
    redlines: dict | None = None,
    release_id: str | None = None,
    index_release_id: str | None = None,
) -> dict:
    """生成并落库一份 manifest。**任何一项校验不过就抛 ManifestRefused，一行都不写。**

    「一行都不写」是刻意的：拒绝生成之后库里留一条半成品 manifest，
    下一个人看到它只会困惑「这条算不算发过」。
    """
    components = collect_components(index_release_id)
    check_components(components)

    with pg_conn() as conn:
        # 传目标批次，让证据被钉在**要发布的那个**上（迁移 0022）。
        # 不传的话这个函数只能回答「评过吗」，回答不了「评的是它吗」——
        # 而 2026-12-09 那次发布需要答案的正是后一个问题：
        # 手上唯一一份干净报告是在 `d4d4dacd` 上跑的，要发的是 `f8a5b425` 建出来的批次。
        evidence = check_eval_evidence(conn, eval_report_id, components["index_release"])
        red = check_redlines(redlines)

        # ── 跨仓配对（计划 §4.4）──────────────────────────────────────
        # 这是全项目**唯一**需要同时看两边的地方，也是这个函数存在的主要理由。
        # manifest 的数据版本必须与索引批次记的数据版本互指 ——
        # 否则会出现「数据退回了、索引没退」：
        # 系统不报错、引用还能点开、评测还能过，但答案建立在已撤回的内容上。
        idx_row = conn.execute(
            "SELECT data_release_id FROM idx.index_release WHERE index_release_id = %s",
            (components["index_release"],),
        ).fetchone()
        if idx_row is None:
            raise ManifestRefused("index_release_missing", components["index_release"])
        if idx_row[0] != components["data_snapshot"]:
            raise ManifestRefused(
                "data_index_mismatch",
                f"索引钉的是 {idx_row[0][:12]}，而数据是 {components['data_snapshot'][:12]}",
            )

        digest = components_digest(components)
        rid = release_id or f"rel_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{digest[:6]}"

        conn.execute(
            """
            INSERT INTO ops.release_manifest
                   (release_id, digest, components, data_snapshot_id, eval_report_id, redlines)
            VALUES (%s, %s, %s::jsonb, %s, %s, %s::jsonb)
            """,
            (
                rid,
                digest,
                json.dumps(components, ensure_ascii=False),
                components["data_snapshot"],
                evidence["eval_report_id"],
                json.dumps(red, ensure_ascii=False),
            ),
        )
        conn.commit()
    return {
        "release_id": rid,
        "digest": digest,
        "components": components,
        "data_snapshot_id": components["data_snapshot"],
        "eval_report_id": evidence["eval_report_id"],
        "redlines": red,
    }


# ------------------------------------------------------------------ 指针


def current_pointer(env: str | None = None) -> dict | None:
    """服务此刻应该用哪一版。**每次调用都查库。**

    不要加缓存、不要放模块级变量、不要在应用启动时读一次存起来。
    理由写在模块 docstring 里：一个「改了指针但服务还在用旧版」的状态，
    看起来和正常一模一样，只有等到有人核对版本时才会暴露。
    """
    env = env or DEFAULT_ENV
    with pg_conn() as conn:
        row = conn.execute(
            """
            SELECT p.env, p.release_id, p.updated_by, p.updated_at,
                   m.digest, m.data_snapshot_id, m.eval_report_id
              FROM ops.release_pointer p
              JOIN ops.release_manifest m ON m.release_id = p.release_id
             WHERE p.env = %s
            """,
            (env,),
        ).fetchone()
    if row is None:
        return None
    return {
        "env": row[0],
        "release_id": row[1],
        "updated_by": row[2],
        "updated_at": row[3].isoformat() if row[3] else None,
        "digest": row[4],
        "data_snapshot_id": row[5],
        "eval_report_id": row[6],
    }


def switch_pointer(release_id: str, updated_by: str, env: str | None = None) -> dict:
    """切换（或回滚）到某一版。upsert —— 一行，原子。

    回滚和发布走**同一个函数**，因为它们做的是同一件事：改指针。
    分成两个函数会让「回滚」长出自己的分支，而分支里迟早会出现
    「回滚时跳过某某校验」这种特例。
    """
    env = env or DEFAULT_ENV
    with pg_conn() as conn:
        exists = conn.execute(
            "SELECT 1 FROM ops.release_manifest WHERE release_id = %s", (release_id,)
        ).fetchone()
        if exists is None:
            raise ManifestRefused("release_not_found", release_id)
        conn.execute(
            """
            INSERT INTO ops.release_pointer (env, release_id, updated_by, updated_at)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (env) DO UPDATE
               SET release_id = EXCLUDED.release_id,
                   updated_by = EXCLUDED.updated_by,
                   updated_at = EXCLUDED.updated_at
            """,
            (env, release_id, updated_by, datetime.now(timezone.utc)),
        )
        conn.commit()
    return current_pointer(env)


def main() -> int:  # pragma: no cover - 手工操作用
    import argparse

    ap = argparse.ArgumentParser(description="发布控制面：生成 manifest / 切指针 / 看当前")
    sub = ap.add_subparsers(dest="cmd", required=True)

    mk = sub.add_parser("make-manifest", help="生成 manifest（任一校验不过就拒绝）")
    mk.add_argument("--eval-report", default=None)
    mk.add_argument("--error-rate", type=float, default=None)
    mk.add_argument("--p95", type=float, default=None)
    mk.add_argument("--refusal-rate", type=float, default=None)

    sw = sub.add_parser("switch", help="切换（或回滚）到某一版")
    sw.add_argument("release_id")
    sw.add_argument("--by", default=os.environ.get("USER", "unknown"))

    sub.add_parser("current", help="看当前生效的版本")

    args = ap.parse_args()

    if args.cmd == "make-manifest":
        redlines = {}
        if args.error_rate is not None:
            redlines["error_rate"] = args.error_rate
        if args.p95 is not None:
            redlines["p95_latency_ms"] = args.p95
        if args.refusal_rate is not None:
            redlines["refusal_rate"] = args.refusal_rate
        try:
            m = make_manifest(args.eval_report, redlines)
        except ManifestRefused as e:
            print(f"[拒绝] {e.reason}：{e.detail}")
            return 4
        print(json.dumps(m, ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "switch":
        try:
            p = switch_pointer(args.release_id, args.by)
        except ManifestRefused as e:
            print(f"[拒绝] {e.reason}：{e.detail}")
            return 4
        print(json.dumps(p, ensure_ascii=False, indent=2))
        return 0

    cur = current_pointer()
    print(json.dumps(cur, ensure_ascii=False, indent=2) if cur else "（没有指针，还没发布过）")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
