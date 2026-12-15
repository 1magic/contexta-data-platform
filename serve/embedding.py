"""embedding 抽象 + 一个**确定性**的本地实现（P1 用，不烧 API）。

────────────────────────────────────────────────────────────────────────
为什么 P1 不能直接接真模型
────────────────────────────────────────────────────────────────────────
计划 B5 写的是「embedding 先用 mock embedder（按 chunk_id 生成固定向量，不烧 API）」。
理由不是省钱，是**顺序**：P1 要证明的是「raw → chunk → 索引 → answer 这条线带电」，
而接真模型会把「线通不通」和「召回好不好」两件事混在一起 ——
召回差的时候你不知道是融合写错了还是模型选错了，这两种错法完全不同。

但这里我没有按计划字面做「按 chunk_id 生成固定向量」。原因在下面这段。


────────────────────────────────────────────────────────────────────────
为什么不按 chunk_id 生成
────────────────────────────────────────────────────────────────────────
按 chunk_id 哈希出来的向量，与正文**毫无关系**：两段一模一样的文字会得到两个
几乎正交的向量，而两段毫不相干的文字可能碰巧很近。

后果不是「召回差」，是**B12 的那条断言会变成假绿**：

    hybrid ≥ vector + 5pt

向量路是纯噪声时，这条必然成立 —— 而且成立得很漂亮。于是
「融合有效」这个结论就成了「因为其中一路是垃圾」的同义反复。
一个用噪声垫底也能过的门，等于没有门。

所以这里实现的是**确定性特征哈希**（feature hashing over character n-grams）：
向量由正文的字符 n-gram 决定，字面重叠多 → 余弦高。

它仍然是 mock（没有语义能力，同义词一个都不认），但它有一个关键性质：
**它是一路「会犯错的真实排序」，而不是噪声。** 拿它当 B12 的对照组，
融合的增益才有意义 —— 增益来自「两路错的地方不一样」，而不是「一路根本没在工作」。

诚实标注：`HashEmbedder` 建模的是**字面相似**，不是语义相似。
换成真模型时，这个模块的接口不变，`EMBEDDING_DIM` 也不用动（1024 是常见中文模型
如 bge-m3 的输出维度）。换模型的代价是整批重建 —— 见 `release_id` 里的模型名。


────────────────────────────────────────────────────────────────────────
两条不能省的工程细节
────────────────────────────────────────────────────────────────────────
① **必须用稳定哈希，不能用内置 `hash()`。**
   Python 对 str 的 `hash()` 带随机化（PYTHONHASHSEED），同一个字符串在两个进程里
   哈希值不同。用了它，同一份语料两次构建会得到两批不同的向量 ——
   而 B14「清空重建后结果逐条一致」会**随机**地红，红得毫无规律。
   这是本文件里最贵的一行：`hashlib.blake2b`。

② **零向量不是「空」的意思，是 NaN 的意思。**
   余弦距离的分母是 |a||b|，零向量让分母为零。pgvector 遇到它会返回 NaN，
   NaN 在 ORDER BY 里的位置由实现决定 —— 结果就是「空块永远排在第一名」，
   或者报一个和空块毫无关系的错。所以空文本也必须得到一个非零向量。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.request
from typing import Protocol

from serve import fixture

# 维度钉死在这里，和 0009 迁移里的 vector(1024) 是同一个数。
# 两处都要改的代价是「改了这里忘了那里」→ 插入时报维度不匹配，
# 而这个错误发生在灌数阶段，报错信息里只有数字对不上，没有「你改错了哪边」。
# 所以 verify/m15 的第②组直接拿这个常量和 PG 里的 atttypmod 对比。
EMBEDDING_DIM = 1024

# 空文本的占位标记。它必须是个**永远不会出现在真实正文里**的串，
# 否则一段恰好含 "empty" 的正文会和所有空块挤在一起。
_EMPTY_MARK = "\x00empty"

# 归一化时保留字母数字，其余（空白、标点）折成单个空格。
# 中文标点也在这里被折掉 —— 它们对「字面相似」没有信息量，
# 但会让 "重启，网关" 和 "重启网关" 的 n-gram 对不上。
_SPLIT = re.compile(r"[^0-9a-z\u4e00-\u9fff]+")

# 英文/数字的整词单独作为 gram。不这么做的话 "e1042" 会被切成 e1/10/04/42，
# 而 "e1042" 和 "e1043" 的字符二元组重叠 3/4 —— 明明是两个不同错误码，
# 相似度却很高。整词 gram 让它们各自成桶，把这条差异保住。
_WORD = re.compile(r"[a-z0-9]+")


class Embedder(Protocol):
    """编码器的全部契约。**四样，一样都不能少** —— 少一样就在换模型那天炸。

    前两样是元数据，后两样是方法。`encode_one` 是**被调用点逼出来的**，不是设计时想到的：
    `vector_index.encode_query()` 直接调它（单条查询没必要走批量接口），
    m15 ③④ 的确定性断言也调它。第一版 Protocol 只写了 `encode`，于是
    「照着这份 Protocol 实现一个适配器」在**第一次检索**时会 AttributeError ——
    不是启动时，是第一次有人问问题的时候。

    ── 四条不成文但必须成立的性质（DoD 兜着，但先说清楚能省一次排查）──
    ① **确定性**：同一段文本，任何时候、任何进程、任何批次大小，编码结果逐字节相同。
       换成真模型之后这条最容易破，而且破得最隐蔽：批量推理按 batch 内最长序列 padding，
       同一句话单独编和跟长句一起编，浮点结果可能差在第 7 位；远程 API 更不保证。
       而 m17 ⑤ 比的是 `md5(vec::text)` —— 第 7 位也照比。
       破了的后果不是「差一点点」，是「清空重建之后和原来对不上」，
       而那条断言是索引可重建的**唯一**证据。
    ② **维度 == `EMBEDDING_DIM`**：不是「差不多 1024」，是必须相等 —— 表上是 vector(1024)。
       换一个不同维度的模型 = 改常量 + 加迁移 + 重建 HNSW，是一次完整发布。
    ③ **L2 归一化**：模长 ≈ 1。pgvector 的 cosine_ops 自己会归一化，所以查询侧不受影响；
       但 DoD 拿 Python 侧的 `dot(a, b)` 当余弦用，不归一化两边算出来的数对不上。
    ④ **空文本给非零向量**：理由见模块 docstring ②，零向量让余弦分母为零。
    """

    name: str
    dim: int

    def encode(self, texts: list[str]) -> list[list[float]]:
        ...

    def encode_one(self, text: str) -> list[float]:
        ...


class HashEmbedder:
    """确定性特征哈希。字面相似 ≠ 语义相似，见模块 docstring。"""

    name = "mock-hash-v1"
    dim = EMBEDDING_DIM

    # n-gram 长度：2 和 3。
    # 不要 1 —— 单字 gram 会让「的」「是」「个」这类高频字在每个向量里都堆一大坨，
    # 所有向量都朝同一个方向偏移，余弦被压向 1，排序就退化了。
    # （这在向量检索里叫「高频词淹没」，正规做法是 IDF 加权，但那是真模型的事。）
    _NGRAM_SIZES = (2, 3)

    def encode(self, texts: list[str]) -> list[list[float]]:
        return [self.encode_one(t) for t in texts]

    def encode_one(self, text: str) -> list[float]:
        vec = [0.0] * self.dim
        n_seen = 0

        for gram in self._grams(text or ""):
            # blake2b 而不是 md5：这里要的是「短、快、稳定」，
            # 而 md5 在 FIPS 环境里会被禁用，sha256 又比需要的长。
            digest = hashlib.blake2b(gram.encode("utf-8"), digest_size=8).digest()
            idx = int.from_bytes(digest[:4], "big") % self.dim
            # **有符号**哈希。没有符号时所有碰撞都是正叠加，向量会整体偏向
            # 「所有词的质心」，任意两段文本的余弦都偏高 —— 排序依然是错的，
            # 只是错得不明显。符号把碰撞的偏差摊平到期望为零。
            sign = 1.0 if digest[4] & 1 else -1.0
            vec[idx] += sign
            n_seen += 1

        if n_seen == 0:
            # 空文本 / 全是标点。给一个固定方向而不是零向量，理由见模块 docstring ②。
            digest = hashlib.blake2b(_EMPTY_MARK.encode(), digest_size=8).digest()
            vec[int.from_bytes(digest[:4], "big") % self.dim] = 1.0

        # L2 归一化：余弦距离的分母固定为 1 之后，点积就是余弦。
        # 也让「长短文本」可比 —— 不归一化的话，长文本的向量模长天然更大，
        # 而 pgvector 的 cosine_ops 其实会自己归一化，所以这一步主要是为了
        # 让 Python 侧（DoD 里做余弦对比）和 PG 侧结果对得上，不至于两边算出不同的数。
        norm = sum(v * v for v in vec) ** 0.5
        if norm == 0:  # 理论上到不了，符号完全抵消时才会
            vec[0] = 1.0
            return vec
        return [v / norm for v in vec]

    def _grams(self, text: str):
        s = _SPLIT.sub(" ", text.lower()).strip()

        # ① 整词（英文/数字串）。中文在这个正则下不出词，所以不影响下面。
        for m in _WORD.finditer(s):
            yield m.group(0)

        # ② 字符 n-gram。**在去掉空格之后的串上做** ——
        #    否则 "重启 网关" 的二元组里会出现 "启 " 这种带空格的碎片，
        #    和 "重启网关" 的 "启网" 永远对不上，明明是同两个词。
        packed = s.replace(" ", "")
        for size in self._NGRAM_SIZES:
            for i in range(len(packed) - size + 1):
                yield packed[i : i + size]


class EmbeddingAPIError(RuntimeError):
    """远端编码服务不可用 / 拒绝请求。

    和 `UnknownEmbedder` 分开：那个是「你写错了名字」，这个是「名字对但调不通」。
    两者在排障时的第一步完全不同 —— 前者查配置，后者查网络和额度。
    """


class SiliconFlowEmbedder:
    """硅基流动托管的 bge-m3，走 OpenAI 兼容的 `/v1/embeddings`。

    ── 为什么 name 里要带后端 ──────────────────────────────────────────────
    `bge-m3` 只是模型身份。同一份权重在硅基流动的 GPU 上和本地 TEI 的 CPU 上
    算出来的浮点**不是一个数**（实测同文本两次编码余弦 0.99993）。
    批次号 = `hash(数据版本 : 语料指纹 : 模型名)`，name 带后端才能保证
    「换了后端 = 新批次」，不会新旧向量混在一张表里。

    ── 确定性：实测不确定，但检索等价（2026-12-08 实测）───────────────
      · 同一段文本编 20 次 → **8 个不同版本**，两两余弦最小 0.9999256
      · 200 条编两遍 → **139 条 md5 不同（69.5%）**，最差 1-cos = 6.77e-05
      · 但 top-10 检索结果**完全重合**，top-1 相同

    根因是服务端多副本 + 混合精度：fp16 与 fp32 的相对差正好是 1e-3 量级，
    和实测的分量差（2.48e-03）吻合。**这条不可消除** —— 你控制不了请求落到
    哪个副本。所以处置不是「想办法让它确定」，是改判据：
    `m17 ⑤` 从「md5 逐字节」改成「逐条余弦 ≥ 0.9999」，理由写在那个文件里。

    ── 三个来自服务端的硬约束 ───────────────────────────────────────────
      ① **单次 input 最多 64 条**（超了 413 `input batch size N > 64`）。
         所以 `encode()` 必须自己分片 —— 802 块语料要发 13 个请求。
      ② **限流按账号算，不按 key 算**（Embedding RPM 2000-10000）。
         免费额度固定，不随消费升级。429 要指数退避。
      ③ **维度固定 1024**，正好等于 `EMBEDDING_DIM`，不用改迁移。
    """

    name = "bge-m3-siliconflow"
    dim = EMBEDDING_DIM

    # 会产生外部调用 —— 只有这类才值得过夹具层。`HashEmbedder` 是本地确定性计算，
    # 包装它只会让每次读盘比直接算还慢，而且没有可省的东西。
    EXTERNAL = True

    # 服务端硬上限。写死而不是可配：它不是调优参数，是对方接口的契约，
    # 配错了只会得到 413，而 413 的报错信息不会告诉你「该改成 64」。
    MAX_BATCH = 64

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str = "https://api.siliconflow.cn/v1/embeddings",
        model: str = "BAAI/bge-m3",
        timeout: int = 60,
        retries: int = 5,
    ) -> None:
        key = (api_key or os.environ.get("SILICONFLOW_API_KEY") or "").strip()
        if not key:
            # 不静默退回 mock。理由和 `UnknownEmbedder` 一样：
            # 「我明明换了模型」变成「怎么向量还是老样子」是最难查的一种错。
            raise EmbeddingAPIError(
                "没有 SILICONFLOW_API_KEY。它在 data-platform/infra/.env 里，"
                "并且 compose 的 dagster-daemon 必须显式透传（容器里读不到 .env）。"
            )
        self._key = key
        self._url = base_url
        self._model = model
        self._timeout = timeout
        self._retries = retries
        # 夹具的身份要带上游模型名：同是 `bge-m3-siliconflow`，把 `model` 换成
        # 另一个权重算出来的向量不是一回事。用 `name` 当键会让两套向量共用一个文件。
        self.fixture_id = f"{self.name}:{model}"

    # ── 对外两个方法 ────────────────────────────────────────────────────
    def encode(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        out: list[list[float]] = []
        for i in range(0, len(texts), self.MAX_BATCH):
            out.extend(self._post(texts[i : i + self.MAX_BATCH]))
        if len(out) != len(texts):
            raise EmbeddingAPIError(
                f"编码器返回 {len(out)} 条向量，语料 {len(texts)} 条"
            )
        return out

    def encode_one(self, text: str) -> list[float]:
        return self.encode([text])[0]

    # ── 一个请求 + 退避 ─────────────────────────────────────────────────
    def _post(self, texts: list[str]) -> list[list[float]]:
        payload = json.dumps(
            {"model": self._model, "input": texts, "encoding_format": "float"}
        ).encode()

        last_err: str = ""
        for attempt in range(self._retries):
            req = urllib.request.Request(
                self._url,
                data=payload,
                headers={
                    "Authorization": f"Bearer {self._key}",
                    "Content-Type": "application/json",
                },
            )
            try:
                with urllib.request.urlopen(req, timeout=self._timeout) as resp:
                    data = json.load(resp)
                # **按 index 排序**，不信任数组顺序。现在实测是顺序返回的，
                # 但一旦哪天乱序，向量就会和 chunk 错位 —— 而错位的向量
                # 不会报错，它只是把「A 的向量」挂在「B 的文本」上，
                # 检索结果变成随机串台。这个 `sorted` 的成本是零。
                rows = sorted(data["data"], key=lambda e: e["index"])
                vecs = [r["embedding"] for r in rows]
                for k, v in enumerate(vecs):
                    if len(v) != self.dim:
                        raise EmbeddingAPIError(
                            f"第 {k} 条向量维度 {len(v)} ≠ {self.dim}"
                            f"（model={self._model}）"
                        )
                return vecs

            except urllib.error.HTTPError as e:
                body = e.read().decode("utf-8", "replace")[:300]
                # 401/403 是配置错误，重试一百次也是同样的结果 —— 立刻失败，
                # 而且要把「是 key 的问题」直接说出来，别让人去查网络。
                if e.code in (401, 403):
                    raise EmbeddingAPIError(
                        f"鉴权失败（HTTP {e.code}）：检查 SILICONFLOW_API_KEY "
                        f"是否正确、是否已实名认证。{body}"
                    ) from e
                if e.code == 413:
                    raise EmbeddingAPIError(
                        f"请求体过大（HTTP 413）：单批 {len(texts)} 条，"
                        f"服务端上限 {self.MAX_BATCH}。{body}"
                    ) from e
                if e.code == 400:
                    # 400 的服务端原话是「The parameter is invalid. Please check again.」
                    # —— 它不说哪个参数。所以最终失败时把**这一批长什么样**打出来：
                    # 条数、各条字符长度、第一条的开头。没有这些，只能靠猜。
                    #
                    # **但它也不一定是参数问题。** 2026-12-08 实测：`make eval`
                    # 偶发挂在这条上，报「参数无效」，而这一批只有 1 条、16 个字
                    # （'证书过期导致全站不可用算几级事故'）。把同一句话单独调三次
                    # 全部 200 —— 是服务端偶发，不是参数。
                    #
                    # 那次它让评测和全量回归各挂一次，而报错指向完全错误的方向
                    # （人会去查「这句话有什么特殊字符」，而那是个空问题）。
                    # 所以 400 也进重试。
                    #
                    # **重试不掩盖真错误**：真参数错误重试完还是 400，最终抛出的
                    # 信息里带批次摘要，能定位。代价只是多等两次退避。
                    if attempt < self._retries - 1:
                        wait = min(2**attempt, 30)
                        print(
                            f"      [embedding] HTTP 400（实测多为服务端偶发），{wait}s 后重试"
                            f"（第 {attempt + 1}/{self._retries} 次）"
                        )
                        time.sleep(wait)
                        last_err = f"HTTP 400: {body}"
                        continue
                    lens = [len(t) for t in texts]
                    raise EmbeddingAPIError(
                        f"参数无效（HTTP 400，已重试 {self._retries} 次）：本批 {len(texts)} 条，"
                        f"各条字符数 {lens[:8]}{'…' if len(lens) > 8 else ''}，"
                        f"首条 {texts[0][:60]!r}。{body}"
                    ) from e
                if e.code in (429, 500, 502, 503, 504) and attempt < self._retries - 1:
                    wait = min(2**attempt, 30)
                    print(f"      [embedding] HTTP {e.code}，{wait}s 后重试"
                          f"（第 {attempt + 1}/{self._retries} 次）")
                    time.sleep(wait)
                    last_err = f"HTTP {e.code}: {body}"
                    continue
                raise EmbeddingAPIError(f"HTTP {e.code}：{body}") from e

            except (urllib.error.URLError, TimeoutError) as e:
                if attempt < self._retries - 1:
                    wait = min(2**attempt, 30)
                    print(f"      [embedding] 网络失败（{e}），{wait}s 后重试")
                    time.sleep(wait)
                    last_err = str(e)
                    continue
                raise EmbeddingAPIError(f"网络不可达：{e}") from e

        raise EmbeddingAPIError(f"重试 {self._retries} 次仍失败：{last_err}")


class FixtureEmbedder:
    """把编码调用录进夹具 / 从夹具回放。契约与 `Embedder` 相同。

    **`name` 不带模式后缀**，这一点是有意的，也是一个容易踩的坑：
    `name` 参与索引批次号计算（`hash(数据版本 : 语料指纹 : 模型名)`），
    带后缀会建出一个**重复批次** —— 同一份语料两套向量，ready 指针被顶来顶去，
    不报错、只是检索悄悄换了数据源。后缀只加在**报告口径**上
    （`evaluate.publish()` 与 `eval_gate.baseline()` 各自 decorate），
    因为需要隔离的只是「按哪个名字找基线」，不是「向量属于哪个批次」。

    ── 顺带解决了一个老问题 ──────────────────────────────────────────
    回放模式下同一批题被编码多次，读到的是**同一个文件**，于是向量逐位相同。
    以前 `m19` 跑 5 轮 = 205 次真实编码，每轮浮点都有微小差异；现在两轮之间
    指标是**逐位可复现**的。代价是它复现的是「录制那天」，不是「今天」——
    所以回放报告的名字带 `:replay`，永远不会被当成真实基线。
    """

    def __init__(self, inner) -> None:
        self._inner = inner
        self.name = inner.name
        self.dim = inner.dim
        self._fid = getattr(inner, "fixture_id", inner.name)
        self._mode = fixture.mode()
        self._memo: dict[str, list[float]] = {}
        # 默认「补齐缺失的」，不是「全部刷新」。
        # record 每次都覆盖的话，二次录制的结果和第一次不同 —— 指标又抖了，
        # 而「录一次、回放多次」的全部价值就是让指标不抖。
        # 改了 prompt / 换了证据时键会变，那本来就是新夹具，不需要靠刷新。
        self._refresh = (os.environ.get("CONTEXTA_FIXTURE_REFRESH") or "").strip() == "1"

    def __getattr__(self, item: str):
        """转发 `MAX_BATCH` 之类的类级元数据。理由同 `llm.FixtureProvider`。"""
        if item == "_inner":
            raise AttributeError(item)
        return getattr(self._inner, item)

    def encode(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        keys = [fixture.key_of("embed", self._fid, t) for t in texts]
        out: list[list[float] | None] = [None] * len(texts)
        todo: list[tuple[int, str, str]] = []

        for i, (t, k) in enumerate(zip(texts, keys)):
            hit = self._memo.get(k)
            if hit is not None:
                out[i] = hit
                continue
            # replay：只读，缺了就抛（不退回真调用）
            if self._mode == "replay":
                v = fixture.unpack_vector(
                    fixture.load("embed", self._fid, k, t)["response"]["vector"]
                )
            # record：已有就复用，除非显式要求刷新
            elif not self._refresh and fixture.exists("embed", self._fid, k):
                v = fixture.unpack_vector(
                    fixture.load("embed", self._fid, k, t)["response"]["vector"]
                )
            else:
                todo.append((i, t, k))
                continue
            self._memo[k] = v
            out[i] = v

        if todo:
            vecs = self._inner.encode([t for _, t, _ in todo])
            for (i, t, k), v in zip(todo, vecs):
                self._memo[k] = v
                out[i] = v
                fixture.save(
                    "embed", self._fid, k, t, {"vector": fixture.pack_vector(v)}
                )

        return out  # type: ignore[return-value]

    def encode_one(self, text: str) -> list[float]:
        return self.encode([text])[0]


# 已知模型名 → 维度。现在只有 mock，但结构先摆出来：
# 「M3 第一天就要把 embedding 模型钉死在配置里」（计划 §4.5），
# 钉死的意思是**代码里能查到它是谁**，而不是散落在环境变量里靠记忆。
_KNOWN: dict[str, type] = {
    HashEmbedder.name: HashEmbedder,
    SiliconFlowEmbedder.name: SiliconFlowEmbedder,
}

DEFAULT_MODEL = HashEmbedder.name


class UnknownEmbedder(ValueError):
    """名字不认识。不静默退回 mock —— 那会让「我明明换了模型」变成
    「怎么向量还是老样子」，而且不报错。"""


def get_embedder(name: str | None = None) -> Embedder:
    """按名字取编码器。名字来自 `CONTEXTA_EMBEDDING_MODEL`（默认 mock）。

    接真模型要做的是**三件事，不是一件事**：
      ① 写一个满足 `Embedder` 四样契约的类，登记进 `_KNOWN`；
      ② 确认 `EMBEDDING_DIM` 和它的输出维度相等 —— 不等就是改常量 + 迁移 + 重建 HNSW；
      ③ 让 `CONTEXTA_EMBEDDING_MODEL` 在**容器里也读得到**（compose 的 dagster-daemon
         要显式透传）。③ 最容易漏：宿主机 `make verify` 全绿，容器里的 `build_index`
         却按默认值继续建 mock 批次 —— 而 mock 批次号不同，它会**把 ready 指针顶回去**，
         不报错、不红，只是向量悄悄变回字面相似（坑 89，和坑 87 同一个模子）。

    完整作业顺序见 `infra/EMBEDDING_SWITCH.md`。
    """
    import os

    key = (name or os.environ.get("CONTEXTA_EMBEDDING_MODEL") or DEFAULT_MODEL).strip()
    cls = _KNOWN.get(key)
    if cls is None:
        raise UnknownEmbedder(
            f"不认识的 embedding 模型：{key!r}（已知：{', '.join(sorted(_KNOWN))}）"
        )
    inst = cls()
    # 只有会打外网的才过夹具层。`live` 模式这里直接返回原实例，
    # 生产路径的调用栈和没有这一层完全一样。
    if getattr(cls, "EXTERNAL", False) and fixture.enabled():
        return FixtureEmbedder(inst)  # type: ignore[return-value]
    return inst  # type: ignore[return-value]


if __name__ == "__main__":  # 手工验一下向量长什么样
    e = get_embedder()
    a = e.encode_one("重启网关的步骤：先摘流量，再重启进程")
    b = e.encode_one("重启网关的步骤：先摘流量，再重启进程")
    c = e.encode_one("合同约定的付款周期是 30 天")
    dot = lambda x, y: sum(i * j for i, j in zip(x, y))  # noqa: E731
    print(f"{e.name} dim={e.dim}")
    print(f"  同一段文本两次：{dot(a, b):.6f}（必须 = 1.0）")
    print(f"  相关文本：      {dot(a, c):.6f}")
    print(f"  非零：          {any(v != 0 for v in a)}")
