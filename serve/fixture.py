"""录制 / 回放：把「模型给过什么」冻成可 review 的文本文件。

## 为什么要有这一层

一次 `make eval` 是 41 次编码 + 33 次生成 + 16 次判定；`make verify` 全套是
23 轮评测。改一行门禁逻辑也要付一遍这个成本 —— 而其中**绝大部分调用
不可能有不同结果**（同一批题、同一份语料、同一份 prompt）。

## 键 = prompt 全文的哈希，这一条决定了整套机制成不成立

不用「题目 id」当键，因为同一个 id 在改了 prompt、换了证据之后该是**不同的键**。
用全文哈希的后果是自动的：

  · 改了 prompt 模板  → 键变 → miss → 必须重新录制（这正是我们要的纪律）
  · 语料重建导致证据变 → prompt 里含证据 → 键变 → miss（陈旧检测不用另写）
  · 只改了指标算法    → 键不变 → 命中 → 零调用重算

所以「什么时候必须真跑」不需要靠人记，也不需要记 `index_release_id`。
**哈希覆盖了全部输入**，陈旧检测就是 miss 本身。

## 这和「生产缓存」不是一回事，边界必须写死

之前拒绝过给 embedding 加缓存、给判定加缓存，理由是「把『可重建』降级成
『可复读』」。这一层不是那个东西：

    |          | 生产缓存              | 测试夹具                |
    |----------|-----------------------|-------------------------|
    | 生命周期 | 永久，跨请求复用      | 一次运行 / 一个版本     |
    | 失效判断 | 靠 TTL 猜             | 靠输入哈希，确定性      |
    | 后果     | 线上拿旧答案冒充新答案 | 断言某一刻的快照        |
    | 可 review| 不能                  | 能，是进 git 的文本文件 |

**生产路径一行都不动**：`live` 模式不读不写，和没有这一层完全一样。

## 三个模式

    live    —— 真调用，不读不写（默认；生产就是它）
    replay  —— 只读夹具；miss 直接抛，**不静默退回真调用**
    record  —— 真调用 + 写盘（同一进程内对同一输入只调一次）

`replay` miss 时不 fallback 是有意的：静默 fallback 会让「我明明在回放」
变成「怎么又扣钱了」，而且指标悄悄换成真调用的结果 —— 坑 95「参数被接受
但没生效」的同一个形态。

## 回放的名字带后缀

`bge-m3-siliconflow:replay`、`deepseek:combo:replay`。`ops.eval_report` 的三列
（`embedding_model` / `judge_name` / `llm_name`）会自动带上它，于是
`eval_gate.baseline()` 的过滤条件天然把回放报告和真实报告分开 ——
**回放的报告永远不会被当成真实基线**。这是前面几轮反复踩的同一个坑
（换尺子必须记账），这次让机制自己保证。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import struct
from pathlib import Path

MODES = ("live", "replay", "record")
DEFAULT_MODE = "live"

# 存进 fixture 的输入摘要长度。**不存全文**：fixture 是给人 review 的，
# 存前 120 字足够认出「这是哪道题」，而全文会让 diff 变成一堵墙。
HEAD_CHARS = 120


class FixtureMiss(RuntimeError):
    """回放时没有对应的夹具。**不许捕获后改成真调用。**"""

    def __init__(self, kind: str, model: str, key: str, head: str = "") -> None:
        self.kind = kind
        self.model = model
        self.key = key
        self.head = head
        super().__init__(
            f"回放缺夹具：kind={kind} model={model} key={key[:12]}… "
            f"输入开头={head[:40]!r}。\n"
            f"  要么这是新输入（改了 prompt / 换了证据 / 换了模型），"
            f"要么夹具没跟着提交。\n"
            f"  重新录制：make eval RECORD=1（会真调用并写盘）"
        )


def mode() -> str:
    """当前模式。认不出的值当 live —— 与 `UnknownEmbedder` 的处理相反。

    这里故意宽松：模式是**测试开关**，写错了最坏结果是多花几毛钱；
    而 provider / embedder 名字写错了会让人以为「换了模型」，那个必须响。
    """
    raw = (os.environ.get("CONTEXTA_LLM_MODE") or "").strip().lower()
    return raw if raw in MODES else DEFAULT_MODE


def enabled() -> bool:
    """要不要经过这一层。`live` 直接短路，生产路径零开销。"""
    return mode() != "live"


def suffix() -> str:
    """拼进名字的后缀。live 时不加，这样真实报告的名字和以前完全一致。"""
    m = mode()
    return "" if m == "live" else f":{m}"


def decorate(name: str) -> str:
    """给 `bge-m3-siliconflow` / `deepseek:combo` 这类名字加模式后缀。"""
    return f"{name}{suffix()}" if name else name


def mode_of(name: str) -> str | None:
    """反解：这个名字是哪个模式产出的。没有后缀 → None（即 `live`）。

    存在的理由是**别把 `:replay` / `:record` 这两个字面量抄到别处去**。
    发布门（`release.check_eval_evidence`）要判断「这份证据是不是真跑出来的」，
    它得读名字；如果它在自己那儿写 `endswith(":replay")`，那么
    `MODES` 里将来多一个模式时，两个地方会分叉 —— 而分叉的表现是
    「新模式的报告能过发布门」，不报错。

    ── 为什么按「段」找而不是按结尾找 ─────────────────────────────────
    `judge_name` 是 `provider:判据:模式` 三段拼的，模式本来在最外层；
    但 2026-12-09 上午有个版本拼成了 `provider:模式:判据`（`deepseek:record:combo`），
    库里还留着那批行。按结尾匹配会漏掉它们 —— 而漏掉的方向恰好是**放行**
    （`deepseek:record:combo` 判不出 record，于是当成 live 放过去）。

    所以拆段比对：任何一段命中 `MODES`（`live` 除外）就算。
    `deepseek:combo` 里的 `combo` 不在 `MODES` 里，不会误判。
    """
    if not name:
        return None
    for part in name.split(":"):
        if part in MODES and part != "live":
            return part
    return None


def root() -> Path:
    env = (os.environ.get("CONTEXTA_FIXTURE_DIR") or "").strip()
    if env:
        return Path(env).expanduser()
    return Path(__file__).resolve().parents[1] / "fixtures"


def key_of(*parts: str) -> str:
    """把若干字符串拼成一个稳定键。用 `\\x00` 分隔，避免 `("ab","c")` 和 `("a","bc")` 撞车。"""
    h = hashlib.sha256()
    for p in parts:
        h.update(p.encode("utf-8"))
        h.update(b"\x00")
    return h.hexdigest()


def _path(kind: str, model: str, key: str) -> Path:
    # 模型名里可能有 `/`（如 `BAAI/bge-m3`），换成 `--` 免得变成子目录
    safe = model.replace("/", "--").replace(":", "-")
    return root() / kind / safe / f"{key}.json"


def _head(text: str) -> str:
    return " ".join((text or "").split())[:HEAD_CHARS]


def exists(kind: str, model: str, key: str) -> bool:
    return _path(kind, model, key).is_file()


def load(kind: str, model: str, key: str, head: str = "") -> dict:
    """读一个夹具。缺了抛 `FixtureMiss`（不返回 None，让调用方无法忽略）。"""
    p = _path(kind, model, key)
    if not p.is_file():
        raise FixtureMiss(kind, model, key, head)
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise FixtureMiss(kind, model, key, head) from e


def save(kind: str, model: str, key: str, head: str, response: dict) -> None:
    p = _path(kind, model, key)
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "kind": kind,
        "model": model,
        "key": key,
        "input_head": head,
        "response": response,
    }
    # 缩进 + 排序：fixture 要能 diff、能 review，紧凑格式省不了多少还看不懂
    p.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


# ── 向量的紧凑编码 ──────────────────────────────────────────────────────
# 1024 维 float 存成 JSON 数组约 20KB，base64(float32) 只要 5.5KB。
# 精度损失：float32 相对误差 1e-7，对余弦的影响 ~1e-7，
# 而现有判据是「余弦 ≥ 0.9999」（1e-4），差三个数量级，不影响任何断言。
def pack_vector(vec: list[float]) -> str:
    return base64.b64encode(struct.pack(f"<{len(vec)}f", *vec)).decode("ascii")


def unpack_vector(blob: str) -> list[float]:
    raw = base64.b64decode(blob.encode("ascii"))
    return list(struct.unpack(f"<{len(raw) // 4}f", raw))


def stats() -> dict:
    """夹具库存：按 kind 数一下。给 checklist / 排障用。"""
    base = root()
    out: dict[str, int] = {}
    if not base.is_dir():
        return out
    for kind_dir in sorted(base.iterdir()):
        if not kind_dir.is_dir():
            continue
        n = sum(1 for _ in kind_dir.rglob("*.json"))
        if n:
            out[kind_dir.name] = n
    return out
