"""RAG 编排：一次问答的完整链路，不含 HTTP。

    question ──▶ 检索（PG 词法索引）──▶ 引用校验（Iceberg 锚点）──▶ 生成（provider）──▶ 五字段

## 为什么把「拒绝」和「降级」分成两件事

这两件事在症状上都是「没给出正常答案」，但它们该触发完全不同的运维动作：

  · **拒答**（refused）—— 证据这一侧出了问题：没命中、锚点找不到、锚点表查不了。
    正确的处置是**修数据或修索引**，重试通常没用。
  · **降级**（degraded）—— 证据齐了，生成这一侧挂了。
    正确的处置是**看 provider**，而且用户现在就该拿到证据（把命中原文摆出来，引用照给）。

混成一个 500 的后果是：日志里两件事长一个样，值班的人分不清该翻哪个系统的日志。
计划 B7 要的「断网返回结构化 fallback，不抛 500」，落点就是这个区分。

## 为什么 release_id 取「命中行自己的批次」

不是另查一次 `idx.index_release`。两次查询之间如果正好发生批次切换，
答案会挂在 A 批的引用上、却声称自己属于 B 批 —— 这种错配不会报错，
只会在回滚对账时对不上。**能从同一份数据里读出来的东西，不要分两次读。**
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from serve import citations as ct
from serve import fusion
from serve import judge as jg
from serve import lexical_index as lx
from serve import metrics
from serve import tracing
from serve import vector_index as vx
from serve.embedding import get_embedder
from serve import llm

TRACE_LOG = os.environ.get("CONTEXTA_TRACE_LOG", "")


@dataclass
class AnswerResult:
    # ── 计划 B7 点名的五字段 ───────────────────────────────────────────
    answer: str
    citations: list[ct.Citation]
    evidence_ids: list[str]
    release_id: str
    trace_id: str
    # ── 五字段之外：这五个是给运维和 DoD 看的，缺了它们「为什么拒答」就只能猜 ──
    refused: bool = False
    refusal_reason: str | None = None
    degraded: bool = False
    degraded_reason: str | None = None
    dropped: list[dict] = field(default_factory=list)
    data_release_id: str = ""
    # 这条问句是靠什么命中的（ident / whole / term / none）。
    # 放响应里而不是只放日志：客户端能据此判断「这次答案是不是靠一个宽泛的词捞出来的」。
    query_strategy: str = ""
    # 当次检索的快照（chunk_id + 分数 + 来源）。**不回给客户端** ——
    # 客户端要的是「原文在哪」（citations），不是「检索器当时怎么想的」。
    # 它唯一的去处是 ops.chat_log，供事后逐条比对（见 badcase.replay）。
    retrieved: list[dict] = field(default_factory=list)
    provider: str = ""
    unknown_citation_numbers: list[int] = field(default_factory=list)
    elapsed_ms: int = 0
    # ── 生成侧判定（serve/judge.py）────────────────────────────────────
    # `judge` 为空 = 没判（关着 / 灰区之外 / 服务不可用 / 预算用完）。
    # **不要用 `judge_answerable` 判断「判定有没有工作」**：没判的时候它也是 True，
    # 因为「没判」的默认动作是放行。要看 `judge` 是否为空。
    judge: str = ""
    judge_answerable: bool | None = None
    judge_reason: str = ""

    def as_dict(self) -> dict:
        d = asdict(self)
        d["citations"] = [c.as_dict() for c in self.citations]
        # 检索快照不出门：它是**内部证据**，出现在响应里会诱使客户端拿它当分数用，
        # 而它既不是概率也不是可比的数（融合分是 1/(k+rank) 的和）。
        d.pop("retrieved", None)
        return d


def new_trace_id() -> str:
    """16 位十六进制。不用完整 uuid：日志里一眼能跟住一行就够了，
    而短 id 在 `grep` 和口头沟通里都省事。碰撞概率对单机服务的单次请求而言无关紧要。"""
    return uuid.uuid4().hex[:16]


# ── 问句 → 检索词 ─────────────────────────────────────────────────────────
# 词法索引只做子串匹配，而接口收到的是**问句**。这两者之间的落差必须在这里补上，
# 否则「重启网关的步骤是什么」会一条都查不到 —— 因为正文里不会出现「是什么」这三个字。
#
# 为什么不把这件事推给 P2 的向量检索：那是召回率的战场，不是可用性的战场。
# P1 的目标是「链带电」，一条问句查不出东西的接口不叫带电，叫空转。
#
# 但也不能退化成「随便切个词去查」：那样随便什么问句都会命中一堆无关块，
# 接口看起来很灵，实际在撒谎。所以顺序是**从具体到宽泛**，一命中就停：
#   ① 标识符（E-1042 这种，词法层有专门一条精确路）
#   ② 整句（短查询 / 直接贴错误码时最准）
#   ③ 切片（按疑问词和助词切开，长词优先 —— 长词更具体）
STOPWORDS = re.compile(
    r"(是什么|为什么|怎么样|怎么办|怎么|如何|哪些|哪个|多少|是否|请问|告诉我|一下|"
    r"的话|的|了|吗|呢|吧|呀|啊|以及|和|与)"
)
PUNCT = re.compile(r"[？?。，,、；;：:！!（）()\[\]【】\"'“”‘’\s]+")


def query_terms(question: str) -> list[tuple[str, str]]:
    """从问句里抽出「值得拿去检索」的片段。返回 [(来源标签, 检索词)]，按具体程度排序。

    标签（ident / whole / term）会原样进响应和日志：它是「这条问句靠什么命中的」。
    **空列表 = 这条问句没救了**，调用方据此走 no_hits，而不是随便切个字去查。
    """
    q = (question or "").strip()
    if not q:
        return []

    terms: list[tuple[str, str]] = []
    seen: set[str] = set()

    def add(label: str, text: str) -> None:
        if text and text not in seen:
            seen.add(text)
            terms.append((label, text))

    # ① 标识符优先：E-1042 这种，词法层有一条专门的精确路（normalized_idents）。
    #    放在整句前面，是因为「E1042 是什么错误」这种问句里，整句必然查不到，
    #    而错误码本身是**唯一必须精确**的检索 —— 语义检索在「一模一样的字符串」上是弱项。
    for tok in lx.normalize_idents(q).strip().split()[:2]:
        add("ident", tok)

    # ② 整句（去掉标点，保留中间原样）：短查询和直接贴错误码时最准。
    whole = PUNCT.sub("", q)
    add("whole", whole)

    # ③ 切片：按疑问词和助词切开，长的在前 —— 长词更具体。
    parts: list[str] = []
    for chunk in STOPWORDS.split(whole):
        piece = PUNCT.sub("", chunk or "")
        if len(piece) >= 2:
            parts.append(piece)
    parts.sort(key=len, reverse=True)
    for p in parts[:3]:
        add("term", p)

    return terms


# 检索模式。**单路模式不是调试残留，是必需品**：
#   · `lexical` —— 有些性质只能在不融合时验证。典型例子：m14 往词法表塞一条坏锚点行，
#     期望「检索能拿到它、因此拒答」。开了融合之后向量路会带回一堆正常块，
#     那条坏行被冲淡，断言就测不到原本要测的东西了。
#   · `vector` —— B12 的验收要求 `hybrid ≥ vector + 5pt`，没有单路向量就没有对照组。
# `hybrid` 是运行时默认值。
RETRIEVAL_MODES = ("hybrid", "lexical", "vector")
DEFAULT_MODE = os.environ.get("CONTEXTA_RETRIEVAL_MODE", "hybrid")

# 每路各召回多少条再融合。计划 §B12 写的是「向量召回 50 条 + 词法召回 50 条 → 融合留 20 条」。
# 之所以要 50 而不是直接取 top-5：RRF 的价值在于「两路的前 50 名里有多少重叠」，
# 一路只给 5 条时，重叠的机会太少，融合退化成「把两路的短列表拼起来」。
PER_ROUTE = 50


def _lexical_hits(conn, question: str, limit: int) -> tuple[list[dict], str]:
    """词法路：**两段式** —— 精确档一命中就停，宽档才用词袋。

    ── 精确档（ident / whole）：一命中就停 ─────────────────────────────────
    停的理由没变：继续往下试只会把更宽的匹配混进来，让「精确命中」和「碰巧含有」并列 ——
    而并列之后排序分不出它们，用户也就分不出。
    这条对**标识符**（E-1042）和**整句照抄**（用户直接贴一段原文）是必须的。

    ── 宽档（term）：多词命中数 ────────────────────────────────────────────
    原来的写法是「把问句按疑问词切开，长的先试，一命中就停」。它在合成语料上是通的，
    因为那些文档的正文就是照提问写的。真实手册不行：

        问「重启网关的步骤」，手册的标题是「API 网关重启标准操作步骤」
        —— 四个字都在，顺序不同，LIKE 一个都不中。

    所以宽档改成 `search_terms`：把所有切出来的词**一起**丢进去，按命中几个排序。
    词袋不看顺序，于是「重启网关」和「网关重启」能对上。

    ── 为什么不是「干脆全用宽档」──────────────────────────────────────────
    因为宽档会**吃掉精确性**。`search_terms` 对「命中几个词」一视同仁，
    而精确检索的全部价值在于「不数命中了几个，只看是不是同一个标识符」。
    把 E-1042 的问句交给宽档，E10420 那块会因为含子串而排在前面 ——
    而这正是 m13⑦ 花了 30 条断言在防的事。**两档的顺序本身就是产品决定。**
    """
    terms = query_terms(question)

    for label, term in terms:
        if label not in ("ident", "whole"):
            continue
        hits = lx.search(conn, term, limit)
        if hits:
            return hits, label

    loose = [t for lb, t in terms if lb == "term"]
    if loose:
        hits = lx.search_terms(conn, loose, limit)
        if hits:
            return hits, "term"

    return [], "none"


def _vector_hits(conn, question: str, limit: int) -> list[dict]:
    """向量路。注意它**永远有话说** —— 详见 fusion 模块 docstring 里
    「向量路没有『没有』这个答案」那一节。相关度门槛在融合层，不在这里：
    这条路上返回的是「前 k 近」，是不是「命中」由融合层判断。"""
    emb = get_embedder()
    return vx.search(conn, vx.encode_query(emb, question), limit)


def _gate_by_top1(rows: list[dict], source: str,
                  cutoffs: dict[str, float] | None = None) -> list[dict]:
    """按 top1 判断这一路对「这个问句在语料里有没有答案」的表态。

    **为什么这一层必须做，而不是留给融合层**（2026-12-08 实测）：
    门槛原来只写在 `fusion.fuse()` 里，于是「能不能说没有」变成了融合模式的
    专有能力 —— `mode='vector'` 永远返回 k 条，永远不拒答。实测 holdout 上
    `vector` 的 `refusal_accuracy` 是 **0.0**，而它同时是命中率最高的模式（92%）。
    两者合起来的意思是：**最准的那条路，恰恰最会编。**

    更关键的对照：把这道门加在 vector 单路上之后，
    `vector` 的结果与 `hybrid` **逐条相同**（dev 67%/67%，holdout 75%/75%）。
    也就是说 hybrid 能拒答，靠的不是融合，是这道门；
    融合本身在这套编码器下的贡献是零（甚至为负：它让词法路的
    33% 去稀释向量路的 85%）。见 infra/README 待办 36 的结案记录。

    门槛是**查询级**的：只看 top1，低于门槛整路清空。
    逐条筛会把「第 2 名 0.193」也当成噪声丢掉（噪声上界 0.1326），
    于是融合只拿到 1 条候选，退化成「一条向量结果 + 若干词法结果」。
    """
    if not rows:
        return rows
    # 门槛可以从外面覆盖。**必须能覆盖**，否则「关掉门槛会怎样」这个反事实
    # 实验做不了 —— 而 m19 正是靠它证明「拒答能力来自门槛」。
    # 第一版这里写死了 DEFAULT_CUTOFFS，于是 `ev.run(mode='vector',
    # fusion_kwargs={'cutoffs': {'vector': -1}})` 这个调用**静默无效**：
    # 参数被收下了、没人用、也不报错，实验结论反着读。
    cuts = {**fusion.DEFAULT_CUTOFFS, **(cutoffs or {})}
    cutoff = cuts.get(source)
    if cutoff is None:
        return rows
    top = rows[0].get("score")
    if top is None:
        # 缺分数 = 这一路的契约坏了。放行会静默地全部通过门槛，
        # 挡掉会让「这一路没召回」—— 两种都不报错，所以在这里炸。
        raise ValueError(f"来源 {source!r} 的行缺 score 列，无法判断相关度")
    return rows if top >= cutoff else []


# 词法档位里，哪些算「足以单独证明语料里有答案」。
#
# `_lexical_hits` 有两档：精确档（`ident` 标识符 / `whole` 整句照抄）和宽档（`term` 词袋）。
# 两档的**证据强度完全不同**，而这一点在拒答判断上是决定性的：
#
#   · 精确档 = 「这个词在语料里出现过，而且是作为标识符/整句」→ 强证据。
#     `E-1042` 命中就是命中了，没有「碰巧」这回事。
#   · 宽档 = 「切出来的词里有一个撞上了」→ 弱证据。
#     「退款多久能到账」命中「退款失败的处置」，两段文本共享一个词，
#     但它们回答的不是同一个问题。
#
# 2026-12-08 实测（41 条金标，bge-m3-siliconflow）：**宽档单独命中在 33 条有答案题里
# 一条都没有**（13 条 term 档有答案题，向量路全部同时过线）。也就是说
# 「不认宽档」这个决定，代价是零误伤；而它挡掉的是 n-102 / n-103 / n-105 / n-106 / n-107
# 这五条无答案题里的词法兜底。
STRONG_LEXICAL_LABELS = ("ident", "whole")


def _hybrid_verdict(
    lex_label: str, vec_rows: list[dict], cutoffs: dict[str, float] | None = None
) -> tuple[bool, str]:
    """融合模式下的统一表态：这个问句在语料里**有没有答案**。

    ── 为什么需要这一层（2026-12-08，m19 的那条红）──────────────────────
    `fusion.fuse()` 的查询级门槛是 **OR 语义**：任一路过线就保留。
    而它的 `continue` 是「这一路不参与融合」，不是「这次查询没答案」。
    于是拒答变成「两路同时不表态」才发生 —— 门槛再准也没用，
    只要有一路愿意说话，系统就答。

    实测后果：8 条无答案题里 **7 条仍被作答**（只有 n-104「平台支持哪些语言的 SDK」
    两路都没表态）。融合的拒答准确率 12.5%，**低于词法单路的 37.5%**。

    这个数低于词法不是「融合更差」，是融合**把词法的拒绝能力弄丢了**：
    词法单路对「退款多久能到账」返回空（查不到就是查不到），
    而融合里向量路总有话说（0.7359），于是答了。

    ── 判据：向量过线 OR 词法精确档 ──────────────────────────────────
    两者都代表「这一路真的认为语料里有答案」，取并集。实测代价：

        判据                        无答案仍作答   有答案被误拒
        任一路过线（现状）                7/8          0/33
        两路都过线（AND）                3/8         14/33   ← 不可行
        只认向量过线                      5/8          2/33
        向量过线 OR 词法精确档            5/8          0/33   ← 选它

    **AND 不可行**：12 条政策类（o-101「退款超过 500 元要谁审批」这类）词法档是 none
    —— 它们的问法和手册措辞没有共同词。AND 会把它们全部误拒，命中率直接崩。

    **只认向量不行**：误拒的 2 条正是 `e-102`（E10420，0.5757）和 `e-106`
    （E-1042 vs E-1043 的对比，0.4994）。标识符是向量的已知弱项（ADR 0012），
    这也正是「词法不是补充，是另一半」的原因。

    ── 5/8 是这套机制的天花板，不是没调好 ────────────────────────────
    剩下 5 条无答案题的向量分是 0.6063~0.7359，而真实有答案题最低是 0.4994
    （e-106，靠词法精确档救回）/ 0.6305（m-105）。**两段区间重叠**，
    不存在任何门槛能同时满足两边。根因是「语义相关 ≠ 有答案」：
    「退款多久能到账」和「退款失败的处置」在语义空间里确实很近，
    但前者问的是到账时间，后者讲的是失败后怎么办。
    要再往下压只能靠生成侧判定（B 组待办），不是调参数。

    ── 为什么这道判据不放在 `fusion.fuse()` 里 ───────────────────────
    它需要**词法档位**这个信息，而 `fuse()` 只看得到「行 + 分数」——
    从行里反推档位要么改行结构，要么重新切一次词。放在 `retrieve` 里
    是「在唯一知道档位的地方做唯一需要档位的判断」。
    """
    cuts = {**fusion.DEFAULT_CUTOFFS, **(cutoffs or {})}
    cutoff = cuts.get("vector", float("-inf"))

    lex_ok = lex_label in STRONG_LEXICAL_LABELS
    if not vec_rows:
        return lex_ok, f"向量路无候选；词法 {lex_label}" + ("" if lex_ok else "（宽档不算证据）")

    top = vec_rows[0].get("score")
    if top is None:
        # 和 `_gate_by_top1` 同一条：缺分数是契约坏了，放行/挡掉都不报错，所以炸。
        raise ValueError("向量路 top1 缺 score 列，无法判断相关度")
    vec_ok = top >= cutoff

    if vec_ok and lex_ok:
        return True, f"向量 {top:.4f}≥{cutoff} 且词法 {lex_label}"
    if vec_ok:
        return True, f"向量 {top:.4f}≥{cutoff}"
    if lex_ok:
        return True, f"词法精确档 {lex_label}（向量 {top:.4f} 未过 {cutoff}）"
    return False, f"向量 {top:.4f}<{cutoff} 且词法是 {lex_label}（宽档/未命中不算有答案的证据）"


def retrieve(
    question: str, limit: int, mode: str | None = None,
    fusion_kwargs: dict | None = None,
) -> tuple[list[dict], dict, str]:
    """检索 + 取批次信息。返回 (hits, release, strategy)。

    `strategy` 是**必须返回**的，不是调试信息：它让「为什么这条问句查得到 / 查不到」
    变成可观测的事实。没有它，空结果只能靠猜是「语料里没有」还是「查询词切坏了」。
    融合之后它变成 `hybrid:<词法档位>`，例如 `hybrid:ident` ——
    「词法靠标识符命中的，并且还融合了向量路」。

    连接在这里开、在这里关：P1 是单机低频服务，连接池是 P3 的事。
    但**先写清楚它为什么可以没有池** —— 没有池的前提是「一个请求一次连接」，
    将来加了池，这个函数就是唯一要改的地方。

    两路**共用一个连接**（也是一次事务）。分开两个连接读的话，中间可能发生批次切换，
    于是词法命中的是 A 批、向量命中的是 B 批，融合出来的顺序既不属于 A 也不属于 B，
    而两份结果各自都「正确」。
    """
    mode = (mode or DEFAULT_MODE).strip().lower()
    if mode not in RETRIEVAL_MODES:
        raise ValueError(f"未知检索模式 {mode!r}（可选：{', '.join(RETRIEVAL_MODES)}）")

    hits: list[dict] = []
    strategy = "none"

    with lx.pg_conn() as conn:
        lex_hits: list[dict] = []
        vec_hits: list[dict] = []

        if mode in ("hybrid", "lexical"):
            lex_hits, label = _lexical_hits(conn, question, PER_ROUTE if mode == "hybrid" else limit)
            strategy = label

        if mode == "vector":
            vec_hits = _vector_hits(conn, question, limit)
            # 单路也必须能说「没有」。见 `_gate_by_top1`。
            vec_hits = _gate_by_top1(vec_hits, "vector",
                                     (fusion_kwargs or {}).get("cutoffs"))
            strategy = "vector"
        elif mode == "hybrid":
            vec_hits = _vector_hits(conn, question, PER_ROUTE)
            # 两路都表态之后才能答。见 `_hybrid_verdict`：
            # 单靠 `fusion.fuse()` 的 OR 语义，只要一路愿意说话就答，
            # 于是「向量路永远有话说」把词法路的拒绝能力整个吃掉了。
            can_answer, why = _hybrid_verdict(
                label, vec_hits, (fusion_kwargs or {}).get("cutoffs")
            )
            strategy = f"hybrid:{label}" + ("" if can_answer else ":gated")
            if not can_answer:
                # **两路都清空**，不是只清一路。只清一路的话另一路照样进 fuse、
                # 照样拿到 rrf_score，等于什么都没做（而日志上看起来「门槛生效了」）。
                lex_hits = vec_hits = []
                print(f"      [retrieve] 融合拒答：{why}", file=sys.stderr)

        # 三个分支各自赋值，然后在这里统一挑一个 —— 而不是在每个分支里直接写 `hits`。
        # 这么写的理由是刚踩过：`mode == "vector"` 那个分支最初只顾着设 strategy，
        # 忘了给 hits 赋值，于是「向量单路永远返回 0 条」——
        # 接口不报错、不降级，看起来像「这个查询没有结果」。
        # 把「算出各路」和「挑出结果」分成两步，漏写就会变成 `NameError`（当场炸），
        # 而不是一个安静的空列表。
        if mode == "lexical":
            hits = lex_hits
        elif mode == "vector":
            hits = vec_hits
        else:
            hits = fusion.fuse({"lexical": lex_hits, "vector": vec_hits}, limit=limit,
                               **(fusion_kwargs or {}))

        # 邻居扩展放在**融合之后**，三路共用。
        #
        # 第一版接在词法路里，结果只有 lexical 模式涨了（27%→33%），hybrid 反而掉
        # （42%→30%）—— 因为 hybrid 里向量路占主导，它返回的标题块从来没被扩展过，
        # 而词法路多出来的几条邻居只是挤掉了别的候选。**改了一半的那条路，
        # 在融合里是净负担。**
        #
        # 扩展完要截回 limit：不截的话邻居排在第 6 位之后，融合分是 1/(60+6)，
        # 拿不到任何名次 —— 带进来等于没带，却让人觉得这件事做了。
        hits = lx.neighbors(conn, hits)[:limit]

    release = {}
    # 向量 top1 单独带出去：生成侧判定用它划灰区（见 serve/judge.py）。
    # **不放进 hits，也不放进 AnswerResult** —— 检索快照里的分数是融合分，
    # 两套分数混在一处会诱使人当概率用，而它们都不是概率。
    # 词法单路时没有向量分 → None，判定按「没有置信信号」处理（照判）。
    vec_top1 = max((float(h.get("score", 0.0)) for h in vec_hits), default=None)
    if hits:
        # 命中行自带批次号，直接用（理由见模块 docstring）。
        rid = hits[0]["index_release_id"]
        release = {"index_release_id": rid}
        with lx.pg_conn() as conn:
            row = conn.execute(
                "SELECT data_release_id, chunk_count FROM idx.index_release WHERE index_release_id = %s",
                (rid,),
            ).fetchone()
        if row:
            release["data_release_id"] = row[0]
            release["chunk_count"] = row[1]
    else:
        # 没命中时仍然要报「查的是哪一批」：拒答的日志里如果没有批次号，
        # 「是不是索引还没建」这件事就得去翻 PG 才能回答。
        release = current_release()
    release["vector_top1"] = vec_top1
    return hits, release, strategy


def _log(record: dict) -> None:
    """结构化一行 JSON。**故意不做花哨格式化** —— 它的消费者是 grep 和以后的日志采集，
    不是人。`CONTEXTA_TRACE_LOG` 指了文件就同时落盘（DoD 靠它断言「trace 真的贯穿」）。"""
    if record.get("event") == "answer":
        metrics.record_rag_answer(
            mode=record.get("mode", ""),
            strategy=record.get("strategy", ""),
            refused=bool(record.get("refused")),
            degraded=bool(record.get("degraded")),
            elapsed_ms=record.get("elapsed_ms") or 0,
            citations=int(record.get("citations") or 0),
            dropped=int(record.get("dropped") or 0),
            unknown=len(record.get("unknown_citation_numbers") or []),
            top_score=record.get("top_score"),
        )
    try:
        otel_tid = tracing.current_otel_trace_id()
        if otel_tid and "otel_trace_id" not in record:
            record = {**record, "otel_trace_id": otel_tid}
    except Exception:  # noqa: BLE001
        pass
    line = json.dumps(record, ensure_ascii=False)
    print(line, file=sys.stdout, flush=True)
    if TRACE_LOG:
        p = Path(TRACE_LOG)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as f:
            f.write(line + "\n")


def current_release() -> dict:
    """当前 ready 批次。没有批次时返回空 dict，**不抛** —— 服务要能回答「还没建索引」。"""
    with lx.pg_conn() as conn:
        row = conn.execute(
            "SELECT index_release_id, data_release_id, chunk_count "
            "FROM idx.index_release WHERE state = 'ready'"
        ).fetchone()
    if not row:
        return {}
    return {"index_release_id": row[0], "data_release_id": row[1], "chunk_count": row[2]}



def _snapshot(hits: list[dict]) -> list[dict]:
    """把检索结果压成**可比的**快照。

    只留六个键，不留 `text`：正文几百字一条，存下来会让台账的体积由语料大小决定，
    而台账该由请求数决定。要正文的地方用 chunk_id 回索引表查 —— 那也是同一批数据，
    查得到就说明它还在，查不到本身就是信息（「这块被重建掉了」）。

    `score` 与 `rrf_score` 都留：前者是单路的相关度（有阈值含义），
    后者是融合分（**没有**阈值含义，只用于排序）。只留一个的话，
    复现时看不出「顺序变了」是因为门槛抬了还是因为另一路的排名变了。
    """
    out = []
    for h in hits:
        out.append({
            "chunk_id": h.get("chunk_id"),
            "anchor_id": h.get("anchor_id"),
            "object_uri": h.get("object_uri"),
            "chunk_no": h.get("chunk_no"),
            "score": h.get("score"),
            "rrf_score": h.get("rrf_score"),
            "sources": h.get("sources"),
        })
    return out


def _refuse(trace_id: str, reason: str, release: dict, strategy: str = "none", **extra) -> AnswerResult:
    """拒答。`answer` 里放的是**给用户看的理由**，不是空串 ——
    「为什么没有答案」本身就是信息，空串会让人以为是 bug。"""
    messages = {
        "no_hits": "没有检索到与该问题相关的资料。",
        "unanchorable": "检索到了候选资料，但无法定位到原文，因此不作答。",
        "anchor_check_unavailable": "暂时无法校验引用来源，为避免给出无法核实的答案，本次不作答。",
        # 和上面三条的理由不同：证据齐了、引用也能定位，**是材料里没有答案**。
        # 这一条只有生成侧判定能给，检索层的分数给不了（区间重叠，见 serve/judge.py）。
        "judge_unanswerable": "检索到的资料没有涵盖该问题的答案，因此不作答。",
    }
    return AnswerResult(
        answer=messages.get(reason, "本次不作答。"),
        citations=[],
        evidence_ids=[],
        release_id=release.get("index_release_id", ""),
        trace_id=trace_id,
        refused=True,
        refusal_reason=reason,
        data_release_id=release.get("data_release_id", ""),
        query_strategy=strategy,
        **extra,
    )


def answer(
    question: str,
    top_k: int = 10,
    provider_name: str | None = None,
    trace_id: str | None = None,
    mode: str | None = None,
    fusion_kwargs: dict | None = None,
) -> AnswerResult:
    t0 = time.perf_counter()
    tid = trace_id or new_trace_id()
    result: AnswerResult

    # 根 span 开在 `answer` 上，不开在 HTTP 层：CLI / 评测 / DoD 也会调这个函数，
    # 挂 HTTP 层的话那三条路径的三段 span 会各自散成独立的 trace，关联不起来。
    # HTTP 那边再包一层 http.request 就自然成为父 span（OTel 按当前 context 嵌套）。
    with tracing.span("rag.answer", **{
        tracing.TRACE_ID_ATTR: tid,
        "rag.mode": mode or DEFAULT_MODE,
        "rag.top_k": top_k,
    }) as root:
        _t_retrieve = time.perf_counter()
        with tracing.span("retrieve") as sp_ret:
            hits, release, strategy = retrieve(question, top_k, mode=mode,
                                               fusion_kwargs=fusion_kwargs)
            tracing.annotate(sp_ret, **{
                "retrieval.strategy": strategy,
                "retrieval.hits": len(hits),
                "index.release_id": release.get("index_release_id") or "none",
            })
        metrics.record_rag_stage("retrieve", time.perf_counter() - _t_retrieve)
        # 快照**在这里就拍**，不是等到最后。理由：拒答那三条分支也要有快照 ——
        # 「这个问句当时一条都没召回」正是最该被复现的一类坏例，
        # 而如果只在成功路径上拍，它恰恰是唯一拍不到的。
        snap = _snapshot(hits)
        mode_used = mode or DEFAULT_MODE
        top_score = (
            max(float(h.get("score") or 0.0) for h in hits) if hits else None
        )
        q_hash = hashlib.sha256(question.encode("utf-8")).hexdigest()[:16]

        # ① 没命中：拒答。这里**先于** provider 判断 —— 没证据的时候连模型都不该调，
        #    否则会拿到一段像模像样的、完全无据的回答，而那正是 B8 要消灭的东西。
        if not hits:
            result = _refuse(tid, "no_hits", release, strategy, retrieved=snap)
            result.elapsed_ms = int((time.perf_counter() - t0) * 1000)
            tracing.annotate(root, **{"answer.refused": True, "answer.refusal_reason": "no_hits",
                                      "answer.elapsed_ms": result.elapsed_ms})
            _log({"trace_id": tid, "event": "answer", "refused": True, "reason": "no_hits",
                  "mode": mode_used, "strategy": strategy, "top_score": top_score,
                  "q_len": len(question), "q_hash": q_hash, "elapsed_ms": result.elapsed_ms})
            return result

        # ② 引用校验。抛 = 校验本身做不了 → 拒答（fail-closed，理由见 citations.py）。
        _t_validate = time.perf_counter()
        with tracing.span("validate") as sp_val:
            try:
                validated = ct.validate(hits)
            except ct.AnchorUnavailable as e:
                metrics.record_rag_stage("validate", time.perf_counter() - _t_validate)
                # 校验做不了要标成 error（它真的是故障），但**拒答不是错误** ——
                # 拒答是这套系统按设计给出的结果，标成 ERROR 会让告警天天响。
                tracing.mark_error(sp_val, f"anchor_check_unavailable: {e.reason}")
                result = _refuse(tid, "anchor_check_unavailable", release, strategy,
                                 degraded_reason=e.reason, retrieved=snap)
                result.elapsed_ms = int((time.perf_counter() - t0) * 1000)
                tracing.annotate(root, **{"answer.refused": True,
                                          "answer.refusal_reason": "anchor_check_unavailable"})
                _log({"trace_id": tid, "event": "answer", "refused": True,
                      "reason": "anchor_check_unavailable",
                      "mode": mode_used, "strategy": strategy, "top_score": top_score,
                      "detail": e.reason, "q_len": len(question), "q_hash": q_hash, "elapsed_ms": result.elapsed_ms})
                return result
            tracing.annotate(sp_val, **{
                "citations.kept": len(validated.citations),
                "citations.dropped": len(validated.dropped),
            })
        metrics.record_rag_stage("validate", time.perf_counter() - _t_validate)

        # ③ 全被剔掉 = 这一批命中都指不回原文 → 拒答。局部坏的不拒（见 citations.validate）。
        if validated.all_dropped:
            result = _refuse(tid, "unanchorable", release, strategy,
                             dropped=validated.dropped, retrieved=snap)
            result.elapsed_ms = int((time.perf_counter() - t0) * 1000)
            tracing.annotate(root, **{"answer.refused": True, "answer.refusal_reason": "unanchorable",
                                      "answer.dropped": len(validated.dropped)})
            _log({"trace_id": tid, "event": "answer", "refused": True, "reason": "unanchorable",
                  "mode": mode_used, "strategy": strategy, "top_score": top_score,
                  "dropped": len(validated.dropped), "q_len": len(question), "q_hash": q_hash,
                  "elapsed_ms": result.elapsed_ms})
            return result

        evidence = [
            llm.Evidence(n=c.n, chunk_id=c.chunk_id, object_uri=c.object_uri, text=c.quote)
            for c in validated.citations
        ]

        # ④ 生成侧判定：这批材料到底有没有回答问题（见 serve/judge.py）。
        #    放在引用校验之后，是因为**判的是能拿给人看的那些材料**，
        #    不是原始命中 —— 让模型对着一段指不回原文的文本判「够不够」，
        #    判出来的结论没有对应的证据可复核。
        #
        #    它失败时**放行**（answerable=True + skipped 记原因），不拒答：
        #    判定是额外的保险，保险柜坏了不该把门焊死。
        _t_judge = time.perf_counter()
        with tracing.span("judge") as sp_j:
            verdict = jg.judge_answerable(question, evidence, release.get("vector_top1"))
            tracing.annotate(sp_j, **{
                "judge.name": verdict.judge or "none",
                "judge.ran": verdict.ran,
                "judge.skipped": verdict.skipped or "",
                "judge.answerable": verdict.answerable,
            })
        metrics.record_rag_stage("judge", time.perf_counter() - _t_judge)
        if not verdict.answerable:
            result = _refuse(tid, "judge_unanswerable", release, strategy,
                             retrieved=snap, judge=verdict.judge,
                             judge_answerable=False, judge_reason=verdict.reason)
            result.elapsed_ms = int((time.perf_counter() - t0) * 1000)
            tracing.annotate(root, **{"answer.refused": True,
                                      "answer.refusal_reason": "judge_unanswerable",
                                      "answer.elapsed_ms": result.elapsed_ms})
            _log({"trace_id": tid, "event": "answer", "refused": True,
                  "reason": "judge_unanswerable", "judge": verdict.judge,
                  "judge_reason": verdict.reason, "citations": len(validated.citations),
                  "mode": mode_used, "strategy": strategy, "top_score": top_score,
                  "q_len": len(question), "q_hash": q_hash, "elapsed_ms": result.elapsed_ms})
            return result

        provider = llm.get_provider(provider_name)
        degraded = False
        degraded_reason = None
        _t_generate = time.perf_counter()
        with tracing.span("generate") as sp_gen:
            tracing.annotate(sp_gen, **{"llm.provider": provider.name,
                                        "llm.evidence": len(evidence)})
            try:
                text_answer = provider.generate(question, evidence)
            except llm.ProviderUnavailable as e:
                # 证据在，生成挂了 → **降级**，把原文交出去。这不是拒答：
                # 用户拿到的每条引用都是可点开的，只是没有人替他把话说圆。
                #
                # span 上标的是 `llm.degraded=true`，**不是 error status**：
                # 降级是这套系统设计好的第二条路，它该被统计（有多少次走到这条路），
                # 但不该和「检索挂了」「校验挂了」混在同一个 ERROR 计数里。
                degraded = True
                degraded_reason = e.reason
                tracing.annotate(sp_gen, **{"llm.degraded": True,
                                            "llm.degraded_reason": e.reason})
                text_answer = _fallback_answer(question, validated.citations)
        metrics.record_rag_stage("generate", time.perf_counter() - _t_generate)

        unknown = _unknown_citation_numbers(text_answer, validated.citations)

        result = AnswerResult(
            answer=text_answer,
            citations=validated.citations,
            evidence_ids=[c.evidence_id for c in validated.citations],
            release_id=release.get("index_release_id", ""),
            trace_id=tid,
            degraded=degraded,
            degraded_reason=degraded_reason,
            dropped=validated.dropped,
            data_release_id=release.get("data_release_id", ""),
            provider=provider.name,
            unknown_citation_numbers=unknown,
            query_strategy=strategy,
            retrieved=snap,
            # 没真判的时候**名字也不留**：这样「judge 非空」就是「判定工作过」
            # 的充分必要条件。留个名字加 answerable=None，读的人还得两处对着看。
            judge=verdict.judge if verdict.ran else "",
            judge_answerable=verdict.answerable if verdict.ran else None,
            judge_reason=verdict.reason if verdict.ran else "",
        )
        result.elapsed_ms = int((time.perf_counter() - t0) * 1000)
        tracing.annotate(root, **{
            "answer.refused": False,
            "answer.degraded": degraded,
            "answer.citations": len(validated.citations),
            "answer.elapsed_ms": result.elapsed_ms,
        })

        _log({
            "trace_id": tid, "event": "answer", "refused": False, "degraded": degraded,
            "degraded_reason": degraded_reason, "citations": len(validated.citations),
            "dropped": len(validated.dropped), "unknown_citation_numbers": unknown,
            "release_id": result.release_id, "strategy": strategy, "q_len": len(question), "q_hash": q_hash,
            "mode": mode_used, "top_score": top_score,
            # 判定的两种「没工作」要能分开：`skipped` 为空 = 真判了。
            "judge": verdict.judge, "judge_skipped": verdict.skipped,
            "elapsed_ms": result.elapsed_ms,
            "at": datetime.now(timezone.utc).isoformat(),
        })
        return result


def _fallback_answer(question: str, cites: list[ct.Citation]) -> str:
    """生成不可用时的兜底。**只摆证据，不谈结论** —— 一旦它开始总结，
    它就成了一个没人验证过的模型，而它恰恰是在主模型不可用时顶上的那个。"""
    lines = [f"（生成服务暂不可用，以下为检索到的原文，共 {len(cites)} 条）"]
    for c in cites:
        lines.append(f"- [{c.n}] {c.quote}")
    return "\n".join(lines)


def _unknown_citation_numbers(text: str, cites: list[ct.Citation]) -> list[int]:
    """答案里出现、但引用表里没有的编号。

    P1 只检测不处置：mock 是抽取式的，永远合规，所以这个检查在 P1 **恒为空** ——
    它的价值要到接真模型那天才兑现。现在就写，是因为那时改它要同时改 DoD 和契约；
    而空集合也是可断言的（「编号幻觉为零」本身就是一条断言）。
    """
    valid = {c.n for c in cites}
    seen = {int(m) for m in re.findall(r"\[(\d+)\]", text or "")}
    return sorted(seen - valid)
