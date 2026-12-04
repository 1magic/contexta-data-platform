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
import re
from typing import Protocol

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
    """编码器的全部契约。就这三样，多一样都是在给换模型添麻烦。"""

    name: str
    dim: int

    def encode(self, texts: list[str]) -> list[list[float]]:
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


# 已知模型名 → 维度。现在只有 mock，但结构先摆出来：
# 「M3 第一天就要把 embedding 模型钉死在配置里」（计划 §4.5），
# 钉死的意思是**代码里能查到它是谁**，而不是散落在环境变量里靠记忆。
_KNOWN: dict[str, type[HashEmbedder]] = {
    HashEmbedder.name: HashEmbedder,
}

DEFAULT_MODEL = HashEmbedder.name


class UnknownEmbedder(ValueError):
    """名字不认识。不静默退回 mock —— 那会让「我明明换了模型」变成
    「怎么向量还是老样子」，而且不报错。"""


def get_embedder(name: str | None = None) -> Embedder:
    """按名字取编码器。名字来自 `CONTEXTA_EMBEDDING_MODEL`（默认 mock）。

    接真模型时这里加一个分支，并把维度登记进 `EMBEDDING_DIM` 的对照表 ——
    换维度 = 重建表 = 一次完整发布，这个动作不该由某个环境变量偶然决定。
    """
    import os

    key = (name or os.environ.get("CONTEXTA_EMBEDDING_MODEL") or DEFAULT_MODEL).strip()
    cls = _KNOWN.get(key)
    if cls is None:
        raise UnknownEmbedder(
            f"不认识的 embedding 模型：{key!r}（已知：{', '.join(sorted(_KNOWN))}）"
        )
    return cls()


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
