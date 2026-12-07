"""索引构建与批次账：`silver.doc_chunk`（Iceberg）→ `idx.chunk_lexical` + `idx.chunk_embedding`（PG）。

**名字带 lexical，但它管的是整批索引。** 保留这个名字是因为改名会打断
orchestration / verify 里所有既有引用，而收益只是「名字更准」。
真正的边界写在下面这条：**批次账和事务只在这个文件里**，向量行怎么编码怎么写入
在 `vector_index.py`，词法行怎么规范化在 `lexical.py` 的 `normalize_idents`。

两路共用一个批次号，不是省事：`idx.index_release` 上的「同时只有一个 ready」
是一张全局唯一的约束，两个批次号会互相顶替对方，把索引打回退。

这是 P1 里唯一一个**跨存储的写**。它值得独立成一个模块而不是一段 SQL，因为要成立的性质
有三条，每条都不是「跑一次能看出来」的：

  ① **可重建**（B14）：索引是可再生的从属物。`index_release_id` 由 (数据版本 + 语料指纹)
     算出来，不是 uuid —— 同样的输入必然得到同样的批次号。所以「重建一次」和「什么也没做」
     在索引层是同一件事，能直接断言。
  ② **配对发布**（B19）：`data_release_id` 钉的是构建时的 Nessie commit hash。
     索引内容和数据版本之间的关系不能靠「大概是同一时间」来猜。
  ③ **原子切换**：新旧两批索引允许共存（回滚要用），但**同时只能有一批是 ready** ——
     这一条由数据库的唯一索引强制（见 0007），不是靠这个脚本自觉。

读走 Trino 不走 PyIceberg：`silver.doc_chunk` 是 SQLMesh 建的视图，PyIceberg 只能 load
表（物理表是 `sqlmesh__silver.*__<指纹>`，指纹一变名字就变）。同一个坑在解析层踩过一次。

用法：
    python -m serve.lexical_index            # 增量：语料没变就空转
    python -m serve.lexical_index --force    # 强制重建（改索引逻辑后用）
    python -m serve.lexical_index --stats    # 只看状态，不动库
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from serve.embedding import Embedder, get_embedder
from serve import vector_index as vx

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"

# 复用数据侧的模块（只读不写）：路径注入是这套仓库既有的约定，
# 编排层也是这么 import 的（definitions.py 里同样的三行）。
for p in (str(DATA_MODEL), str(PLATFORM)):
    if p not in sys.path:
        sys.path.insert(0, p)

CHUNK_TABLE = "iceberg.silver.doc_chunk"
ANCHOR_TABLE = "iceberg.silver.evidence_anchor"

# 标识符：字母开头、含数字，允许中间夹 - 或 _（E-1042 / INC0012345 / SLA-3）。
#
# 不能用 \b 定界：Python 的 \w 含中文，于是「错误码E-1042」里「码」和「E」之间
# **没有**词边界，整条正则一个都匹配不到 —— 而这恰好是中文技术文档里最常见的写法
# （标识符紧贴汉字）。所以两侧都用显式的 [A-Za-z0-9] 反向断言。
IDENT_RE = re.compile(r"(?<![A-Za-z0-9])[A-Za-z][A-Za-z0-9]*(?:[-_][A-Za-z0-9]+)*", re.ASCII)

# 分隔符：规范化时去掉，让 E-1042 / E1042 / E_1042 落到同一个 token。
IDENT_SEP = re.compile(r"[-_]")


def normalize_idents(text: str) -> str:
    """从正文里抽出标识符，规范化成一个带前后空格的串。

    为什么去掉分隔符：用户永远不会记得错误码里有没有那个横杠。存原样的结果是
    「搜 E1042 搜不到 E-1042 的文档」，而这类检索恰恰是**唯一必须精确**的检索 ——
    语义检索（P2 的向量）在「一模一样的字符串」上是弱项，这正是词法层存在的理由。

    为什么前后留空格：精确性由查询模式保证（`LIKE '% e1042 %'`），
    否则查 E1042 会把 E10420 也捞进来 —— 一字之差，答非所问。
    """
    out: list[str] = []
    seen: set[str] = set()
    for m in IDENT_RE.finditer(text):
        raw = m.group(0)
        if not any(ch.isdigit() for ch in raw):
            continue  # 纯字母的普通单词交给 text 那一路，不占标识符索引
        token = IDENT_SEP.sub("", raw).lower()
        if len(token) < 4 or token in seen:
            continue
        seen.add(token)
        out.append(token)
    # 没有标识符时返回空串而不是空格串：查询侧拿它拼 LIKE 模式，
    # 一个空格会变成 `LIKE '% %'`，**匹配到所有行** —— 于是每个结果都拿满标识符分。
    return f" {' '.join(sorted(out))} " if out else ""


# ------------------------------------------------------------------ 两个存储的各一端


def data_release() -> str:
    """数据侧版本 = Nessie main 当前 commit hash。

    这是 B19 里「数据与索引配对」的那根线。不去问 SQLMesh 要 fingerprint 的原因：
    fingerprint 描述的是**模型定义**，不是**数据内容** —— 模型没改但数据被 restate 过，
    fingerprint 一样。这里要的是「索引读到的到底是哪一版数据」。
    """
    base = os.environ.get("CONTEXTA_CATALOG_URI", "http://localhost:19120/iceberg/")
    root = base.split("/iceberg")[0].rstrip("/")
    with urllib.request.urlopen(f"{root}/api/v2/trees/main", timeout=20) as resp:
        return json.loads(resp.read())["reference"]["hash"]


def read_chunks(*, include_retired: bool = False) -> list[dict]:
    """从 silver 读「有锚点的块」。锚点没解析出来的块不进索引。

    不是过滤掉脏数据图省事：一块进不了索引还能修；一块进了索引却指不回原文，
    答案里就会出现一条**点不开的引用**，那比没有引用更糟。

    ── 为什么这里要排除「已退役」的资产（而不是把它们删掉）───────────────
    `seed_verify` 每跑一次 DoD 就往 `_verify/<时间戳>/` 造一批文档，走**正常链路**
    进 raw → silver。raw 是只追加的审计层，删行等于把「当时到底接进来了什么」擦掉，
    所以那些行会一直在 —— 这不是残留，是账。

    问题是它们一路走到索引，而且 `lexprobe.md` 的正文每次一模一样（探针正文里
    没有时间戳，只有标题有），于是同一句话在语料里有 22 份副本，**每跑一次回归 +1**。
    后果全落在衡量上：标注判分是 `set(top_ids) & set(evidence_ids)` 交集，
    所以标一条 case 得把 22 个副本全填；而明天它们变成 23 个。
    一个会随自己被跑的次数而变化的基准，比没有基准更坏 ——
    「分数掉了」既可能是系统退化，也可能只是又跑了一次 verify，而处置完全相反。

    所以修法不是删 raw（那是账），是**让某些资产退出服务视图**：
    退役清单（`idx.retired_asset`）里的资产，raw/silver 一行不动，索引不再收它们。
    回滚就是删掉那行 —— 资产从来没被销毁过。

    ── 为什么不是「整个测试源都不进索引」──
    试过，不行：DoD 里有几处断言测的正是「新造的文档能不能被检索到」
    （m13⑦ 造 lexprobe 验召回、m14 用它的 E-1042、m16 用「重启网关」）。
    把整个源切掉，这三处会一起变红 —— 而它们红得很有道理，
    因为那条链路确实是生产路径，探针只是它的输入。
    退役清单精确到 asset：退役「旧的同文副本」，留下最新的那一份，
    DoD 的探针依然检索得到，而副本数不再增长。

    `include_retired=True` 只给「看全貌」用（corpus-check 对账、DoD 验退役真的生效）。
    """
    from trino.dbapi import connect

    # 退役清单在 PG，索引取数走 Trino —— 两个存储，join 不了。
    # 所以先把它读成一张集合带过来。这不是「偷懒的变通」：跨库 join 本来就不该指望，
    # 而退役集是**服务态的配置**（几十到几百行），不是数据量级的东西。
    # 哪天它涨到几万行，说明退役机制被当成删数据的替代品在用，那是另一个问题。
    retired: set[str] = set()
    if not include_retired:
        with pg_conn() as _c:
            retired = {r[0] for r in _c.execute(
                "SELECT asset_id FROM idx.retired_asset").fetchall()}

    conn = connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema="silver",
    )
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT c.chunk_id, c.asset_id, c.object_uri, c.source_id, a.anchor_id,
               c.chunk_no, c.char_start, c.char_end, c.text
          FROM {CHUNK_TABLE} c
          JOIN {ANCHOR_TABLE} a ON a.chunk_id = c.chunk_id AND a.kind = 'chars'
         WHERE a.resolved
         ORDER BY c.object_uri, c.chunk_no
        """
    )
    cols = [d[0] for d in cur.description]
    rows = [dict(zip(cols, row)) for row in cur.fetchall()]
    # 过滤放在 Python 侧：退役集可能上百项，拼进 IN (...) 会让 SQL 变得没法读，
    # 而 Trino 的 IN 列表过长本身也有上限。几百行的集合过滤，成本可以忽略。
    return [r for r in rows if r["asset_id"] not in retired]


def chunk_counts_by_source() -> list[dict]:
    """按源统计「能进索引的块」有多少 —— 语料构成体检的口径。

    为什么要有这个口径：判断「索引干不干净」不能看总块数。上面的过滤逻辑一旦哪天
    被改坏（或 YAML 里 serving 写错），总块数只会变大，而**变大在报告里不显眼** ——
    它不像错误会红，只像「语料在长」。所以体检要能按源拆开看，
    而且要能对同一句话数副本（`dup` 列）：判分是交集，副本数就是标注成本的倍数。

    `serving` 列标的是**这个源在 config 里的声明**，不是「它此刻在索引里」——
    两列并排看，才能发现「声明说测试、却已经进索引」这种不一致。
    """
    from trino.dbapi import connect

    from ingest import registry

    conn = connect(
        host=os.environ.get("TRINO_HOST", "localhost"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="contexta",
        catalog="iceberg",
        schema="silver",
    )
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT c.source_id,
               count(*)                    AS chunks,
               count(DISTINCT c.asset_id)  AS assets,
               max(x.n)                    AS dup
          FROM {CHUNK_TABLE} c
          JOIN {ANCHOR_TABLE} a ON a.chunk_id = c.chunk_id AND a.kind = 'chars'
          JOIN (SELECT source_id, text, count(DISTINCT asset_id) AS n
                  FROM {CHUNK_TABLE} GROUP BY source_id, text) x
            ON x.text = c.text AND x.source_id = c.source_id
         WHERE a.resolved
         GROUP BY c.source_id
         ORDER BY chunks DESC
        """
    )
    out = []
    for sid, chunks, assets, dup in cur.fetchall():
        try:
            spec = registry.load(sid) if sid in registry.list_sources() else None
        except Exception:  # noqa: BLE001 —— 体检不该因为一个脏源名整场挂掉
            spec = None
        out.append({
            "source_id": sid,
            "chunks": int(chunks),
            "assets": int(assets),
            "dup": int(dup or 1),
            # None = 这个 source_id 不在注册表里（历史数据 / 手写的 raw 行）
            "serving": None if spec is None else spec.serving,
        })
    return out


def corpus_fingerprint(rows: list[dict]) -> str:
    """语料指纹：块的集合 + 每块的内容与锚点。

    不含行序：换个 ORDER BY 不该产生新批次。含 text 的哈希而不是全文：
    索引只关心「这一块是不是变了」，存一份全文哈希就够。
    """
    h = hashlib.md5()
    for key in sorted(
        (r["chunk_id"], r["anchor_id"], hashlib.md5((r["text"] or "").encode()).hexdigest())
        for r in rows
    ):
        h.update(":".join(key).encode())
        h.update(b"\n")
    return h.hexdigest()


def release_id_for(data_release_id: str, fingerprint: str, embedding_model: str) -> str:
    """批次号 = 数据版本 + 语料指纹 + 编码器名。同样的输入必然是同样的批次号。

    这一条是「可重建」能被断言的前提：如果批次号带 uuid 或时间戳，
    「重建一次得到同一批」就永远为假，B14 只能靠人品。

    **为什么编码器名也要进哈希**：换了 embedding 模型，同一份语料会得到完全不同的向量。
    如果批次号不含模型名，那「换了模型之后重新构建」会命中旧批次号 → 被 skip 判定为
    「已经是 ready」→ 服务继续用旧模型的向量，而 `embedding_model` 列上写的却是新模型。
    这个故障不会报错：检索照常返回，只是结果全错，而且 rollback 也救不了
    （因为它认的还是那一个批次号）。计划 §4.5「换 embedding = 全量重建索引 = 一次完整发布，
    不能新旧混用」—— 那条规定就落在这个参数上。

    前缀从 `lxi_` 改成 `irx_`：批次现在同时覆盖词法和向量，`lexical` 前缀会误导人
    以为「这批只是词法」。旧批次仍以 `lxi_` 存在，它们是 superseded，不影响查询。
    """
    key = f"{data_release_id}:{fingerprint}:{embedding_model}"
    return "irx_" + hashlib.md5(key.encode()).hexdigest()[:16]


# ------------------------------------------------------------------ PG 侧


def pg_conn() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        user=os.environ.get("PG_USER", "contexta"),
        password=os.environ.get("PG_PASSWORD", "contexta_dev"),
        dbname=os.environ.get("PG_DATABASE", "contexta"),
    )


@dataclass
class BuildResult:
    release_id: str = ""
    data_release_id: str = ""
    embedding_model: str = ""
    chunk_count: int = 0
    state: str = "skipped"  # built / skipped / failed
    reason: str = ""
    superseded: list[str] = field(default_factory=list)

    def summary(self) -> str:
        if self.state == "skipped":
            return f"空转：{self.reason}"
        tail = f"，顶替 {len(self.superseded)} 个旧批次" if self.superseded else ""
        model = f" / {self.embedding_model}" if self.embedding_model else ""
        return f"{self.state}：{self.release_id} / {self.chunk_count} 块{model}{tail}"


def build(force: bool = False, embedder: Embedder | None = None,
          include_retired: bool = False) -> BuildResult:
    """建一个批次：词法 + 向量，同一个事务、同一个批次号。

    ── 为什么两路必须在同一个事务里 ──
    分开提交的话，中间那一刻的状态是「词法已经是新的、向量还是旧的」。
    服务不报错：`/rag/search` 的词法那一半返回新内容，向量那一半返回旧内容，
    融合出来的顺序既不是新的也不是旧的。这种中间态无法复现（要恰好在几毫秒的窗口里
    发请求），于是它永远会被归因成「模型不稳定」。

    ── 参数 embedder 为什么要能传进来 ──
    DoD 要拿两个不同的编码器建两批（验证「换模型 = 新批次」），
    而 `get_embedder()` 默认读环境变量。传参是给测试用的，不是给生产用的 ——
    生产的模型名固定，见 `embedding.EMBEDDING_MODEL` 的注释。

    ── 参数 include_retired 为什么默认 False ──
    索引是「用户能检索到什么」的定义域，已退役的资产不该在那里。
    `True` 只给对账用（对比「全量语料」和「服务视图」差了多少块）。
    退役进不进 fingerprint 是自动的 —— 行变了批次号就变了，不需要额外记账；
    反过来说，退役一次就会产生一个新批次号，这是**好事**：
    「索引为什么和昨天不一样」有据可查，而不是一个没人动过却变了的东西。
    """
    emb = embedder or get_embedder()
    data_release_id = data_release()
    rows = read_chunks(include_retired=include_retired)
    fingerprint = corpus_fingerprint(rows)
    rid = release_id_for(data_release_id, fingerprint, emb.name)
    result = BuildResult(
        release_id=rid,
        data_release_id=data_release_id,
        embedding_model=emb.name,
        chunk_count=len(rows),
    )

    with pg_conn() as conn:
        conn.autocommit = False
        existing = conn.execute(
            "SELECT state, chunk_count, embedding_model FROM idx.index_release "
            "WHERE index_release_id = %s",
            (rid,),
        ).fetchone()

        # 空转判定要三种条件全对。**少看 embedding_model 会出事**：
        # 批次号已经含模型名，所以理论上不会撞上「同号不同模型」——
        # 但那是「哈希碰撞的概率」，不是「不可能」。而这里的代价是把一次
        # 全量重建误判成空转，服务继续用旧向量却自称新模型。多查一列，便宜。
        if (
            not force
            and existing
            and existing[0] == "ready"
            and existing[1] == len(rows)
            and existing[2] == emb.name
        ):
            result.state = "skipped"
            result.reason = f"{rid} 已是 ready（{existing[1]} 块，{emb.name}），数据与语料都没变"
            return result

        # 先登记成 building，再灌数据，最后一步才 ready。
        # 顺序不能反：先 ready 再灌数，中间那几百毫秒里服务会读到半批索引 ——
        # 查询不会报错，只会「少了一半结果」，而且下次查询就好了，无从复现。
        conn.execute(
            """
            INSERT INTO idx.index_release
                   (index_release_id, data_release_id, embedding_model, chunk_count, state, built_at)
            VALUES (%s, %s, %s, %s, 'building', %s)
            ON CONFLICT (index_release_id) DO UPDATE
               SET state = 'building',
                   chunk_count = EXCLUDED.chunk_count,
                   data_release_id = EXCLUDED.data_release_id,
                   embedding_model = EXCLUDED.embedding_model,
                   built_at = EXCLUDED.built_at
            """,
            (rid, data_release_id, emb.name, len(rows), datetime.now(timezone.utc)),
        )

        # 同批次重建：先清掉自己的旧行。只清自己，不动别人 —— 旧批次是回滚的退路。
        # 两张表都要清：新加的向量表如果漏清，`COPY` 会撞主键，而错误信息只会说
        # 「duplicate key」，不会说「你忘了删向量表的旧行」。
        conn.execute("DELETE FROM idx.chunk_lexical   WHERE index_release_id = %s", (rid,))
        conn.execute("DELETE FROM idx.chunk_embedding WHERE index_release_id = %s", (rid,))

        # ── 第一路：词法 ──
        with conn.cursor() as cur, cur.copy(
            """
            COPY idx.chunk_lexical (
                index_release_id, chunk_id, asset_id, object_uri, anchor_id,
                chunk_no, char_start, char_end, text, normalized_idents, source_id
            ) FROM STDIN
            """
        ) as copy:
            for r in rows:
                copy.write_row(
                    (
                        rid,
                        r["chunk_id"],
                        r["asset_id"],
                        r["object_uri"],
                        r["anchor_id"],
                        int(r["chunk_no"]),
                        int(r["char_start"]),
                        int(r["char_end"]),
                        r["text"] or "",
                        normalize_idents(r["text"] or ""),
                        r.get("source_id"),
                    )
                )

        # ── 第二路：向量 ──
        # 用**同一个 rows**，不重新读 silver。理由在 vector_index.write 的注释里：
        # 重读会让「词法有这行、向量没这行」成为一个可能的状态。
        try:
            vx.write(conn, rid, rows, emb)
        except Exception as e:  # noqa: BLE001 - 编码失败必须整批回滚，不能留半批
            conn.rollback()
            result.state = "failed"
            result.reason = f"向量写入失败：{type(e).__name__}: {e}"
            return result

        # ── 两路对齐校验 ──
        # 行数相等只是必要条件，不是充分条件：两表各 194 行但指向 193 个不同的 chunk
        # 也能过行数检查。所以查的是**对称差**，它必须为空。
        # 这条一旦红了，说明 build 本身有 bug，而不是数据脏 —— 两者的修法完全不同，
        # 所以错误信息里要直说「两路不一致」而不是「行数不对」。
        lex_n, vec_n = conn.execute(
            """
            SELECT (SELECT count(*) FROM idx.chunk_lexical   WHERE index_release_id = %(rid)s),
                   (SELECT count(*) FROM idx.chunk_embedding WHERE index_release_id = %(rid)s)
            """,
            {"rid": rid},
        ).fetchone()
        if lex_n != len(rows) or vec_n != len(rows):
            conn.rollback()
            result.state = "failed"
            result.reason = f"灌数后词法 {lex_n} / 向量 {vec_n} ≠ 语料 {len(rows)}"
            return result

        split = conn.execute(
            """
            SELECT count(*) FROM (
                (SELECT chunk_id FROM idx.chunk_lexical   WHERE index_release_id = %(rid)s
                 EXCEPT
                 SELECT chunk_id FROM idx.chunk_embedding WHERE index_release_id = %(rid)s)
                UNION ALL
                (SELECT chunk_id FROM idx.chunk_embedding WHERE index_release_id = %(rid)s
                 EXCEPT
                 SELECT chunk_id FROM idx.chunk_lexical   WHERE index_release_id = %(rid)s)
            ) t
            """,
            {"rid": rid},
        ).fetchone()[0]
        if split:
            conn.rollback()
            result.state = "failed"
            result.reason = f"两路 chunk 集合不一致：{split} 个只在其中一侧"
            return result

        # 顶替旧批次。放在最后一个事务里，和上面灌数一起提交 ——
        # 「新批次 ready」和「旧批次 superseded」必须同时发生，中间态是两个 ready
        # 或者零个 ready，两种都错。
        old = [
            r[0]
            for r in conn.execute(
                "SELECT index_release_id FROM idx.index_release "
                "WHERE state = 'ready' AND index_release_id <> %s",
                (rid,),
            ).fetchall()
        ]
        if old:
            conn.execute(
                "UPDATE idx.index_release SET state = 'superseded' WHERE index_release_id = ANY(%s)",
                (old,),
            )
        conn.execute(
            "UPDATE idx.index_release SET state = 'ready' WHERE index_release_id = %s", (rid,)
        )
        conn.commit()

    result.state = "built"
    result.superseded = old
    return result


# ------------------------------------------------------------------ 查询（DoD 与 API 共用）


def search(conn: psycopg.Connection, query: str, limit: int = 10) -> list[dict]:
    """在「当前 ready 批次」里检索。

    这里刻意是**唯一一处**定义「怎么查索引」的地方：API 和 DoD 都用它。
    各写一条 SQL 的后果是 DoD 全绿而接口查不出东西 —— 因为验的根本不是同一条路径。

    排序分两档而不是打分：命中标识符（精确）永远排在命中正文（模糊）前面。
    混成一个加权分数会让「E1042 出现在一段无关正文里」压过「E1042 就是这篇的错误码」。

    **必须用 LIKE，不能用 ILIKE**：`gin_bigm_ops` 只支持 `~~`（LIKE）和 `=`，不支持 `~~*`（ILIKE）。
    写 ILIKE 的后果不是报错，是**索引静默失效** —— 查询照常返回正确结果，只是每次都全表扫，
    语料一万块和一百万块一样慢。（这条是 verify/m13 的第②组用 EXPLAIN 逼出来的。）

    代价：正文匹配大小写敏感。所以标识符走 normalized_idents（构建时已小写），
    那条路不受影响 —— 而中文没有大小写，P1 的语料里这个代价接近零。
    英文语料为主时再加 text_lc 列，索引本来就可以整批重建，不欠债。

    返回行里带 `index_release_id`（虽然查询已经按当前 ready 批次过滤过）：
    RAG 层要用它作为响应的 release_id。**让批次号跟着行一起回来，而不是另查一次** ——
    另查的那一次发生在两次查询之间，如果中间正好有批次切换，答案就会挂在 A 批的引用上
    却声称自己是 B 批，而这种错配**永远不会报错**，只会让回滚时对不上账。
    """
    # 注意**不 strip**：normalize_idents 返回的是 " e1042 "（前后带空格），
    # 那两个空格就是精确性的全部来源 —— 去掉就变成 "%e1042%"，E10420 也会命中。
    ident = normalize_idents(query)
    like = f"%{query}%"
    # 查询词里没有标识符时传 NULL，不传空模式。
    # `LIKE ''` 是「匹配所有」，`LIKE NULL` 是「谁都不匹配」，差异正好在这里：
    # 前者会让每条结果都拿到标识符的分，排序就失去意义了。
    ident_like = f"%{ident}%" if ident else None

    cur = conn.execute(
        """
        WITH current AS (
            SELECT index_release_id FROM idx.index_release WHERE state = 'ready'
        )
        SELECT c.index_release_id, c.chunk_id, c.asset_id, c.object_uri, c.anchor_id,
               c.chunk_no, c.char_start, c.char_end, c.text,
               CASE WHEN c.normalized_idents LIKE %(ident)s THEN 2 ELSE 0 END
             + CASE WHEN c.text LIKE %(like)s THEN 1 ELSE 0 END AS score
          FROM idx.chunk_lexical c
          JOIN current USING (index_release_id)
         WHERE c.text LIKE %(like)s
            OR c.normalized_idents LIKE %(ident)s
         ORDER BY score DESC, c.object_uri, c.chunk_no
         LIMIT %(limit)s
        """,
        {"ident": ident_like, "like": like, "limit": limit},
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def stats() -> list[dict]:
    with pg_conn() as conn:
        rows = conn.execute(
            """
            SELECT r.index_release_id, r.data_release_id, r.chunk_count, r.state, r.built_at,
                   (SELECT count(*) FROM idx.chunk_lexical c
                     WHERE c.index_release_id = r.index_release_id) AS rows_now
              FROM idx.index_release r
             ORDER BY r.built_at DESC
            """
        ).fetchall()
    return [
        dict(zip(("index_release_id", "data_release_id", "chunk_count", "state", "built_at", "rows_now"), r))
        for r in rows
    ]


def main() -> int:
    ap = argparse.ArgumentParser(description="词法索引构建")
    ap.add_argument("--force", action="store_true", help="语料没变也重建（改了索引逻辑后用）")
    ap.add_argument("--stats", action="store_true", help="只看批次账，不动库")
    args = ap.parse_args()

    if args.stats:
        for s in stats():
            print(
                f"{s['index_release_id']}  {s['state']:<10} {s['rows_now']:>5}/{s['chunk_count']:<5}"
                f" data={s['data_release_id'][:12]}  {s['built_at']:%Y-%m-%d %H:%M:%S}"
            )
        return 0

    try:
        result = build(force=args.force)
    except Exception as e:  # noqa: BLE001 - CLI 的边界，报出来比抛栈好读
        print(f"[FATAL] 构建失败：{type(e).__name__}: {e}")
        return 5
    print(result.summary())
    return 0 if result.state in ("built", "skipped") else 4


if __name__ == "__main__":
    raise SystemExit(main())
