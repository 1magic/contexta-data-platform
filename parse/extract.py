"""② extract：字节 → 归一化文本。**纯函数，不碰网络也不碰湖仓。**

## 它刻意只做一件事

输入 (content_type, bytes)，输出 (status, text, parser, error)。没有 IO，没有重试，
没有「顺手算个 chunk」—— 那些在 run.py 和 SQLMesh 里。理由是这一层最容易出错、也最需要
能单点验证：给了 20 个格式，谁坏了就是那一个分支坏了，不该拉起整个作业才能确认。

## P1 的支持面：**故意只支持能从字节直接解出来的格式**

    markdown / plain text → 直读 utf-8
    html                  → 去标签留文本（标准库 HTMLParser，不引 bs4）

    pdf / docx / 其它     → parse_status = unsupported_format，**明确落一行**

这是薄切（计划 P1「只求通」）的边界，不是最终形态：P2 的「IDP 解析」会换成
docling / unstructured 做版面还原、表格、OCR。所以这里的 parser 字段带版本号
（`markdown-v1`），换实现时历史行能说清是哪一代解析器产出的。

**为什么不先用正则从假 PDF 里刮文本糊弄过去**：那会产出一堆看起来像文本的垃圾，
而且 `parse_status=ok` —— 下游的切片、索引、检索全都建在这堆垃圾上，还要到评测阶段
才被发现。宁可现在承认「这类文件我解不了」，让它以 unsupported 的身份被数出来。

## 归一化不是洁癖，是切片的前提

三个处理都有下游在依赖：

    · 只留 LF          —— 切分按 "\\n\\n" 分块；混着 CRLF 会让同一份文档切出不同的块数
    · 去行尾空白        —— 块的长度被用来算 char_range（锚点），尾随空格会让锚点漂移
    · 最多一个空行      —— 连续空行切出来的空块会把 chunk 表塞满噪音

## 空文档也是失败，不是成功

`text` 归一化后为空的，给 `empty` 而不是 `ok`：一个 char_count=0 的 ok 行会让
「解析成功率」这个指标虚高，而下游拿到的是一份什么都索引不到的空文档。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from html.parser import HTMLParser

# 只认这三个。别的类型一律 unsupported —— 白名单，不是黑名单：
# 黑名单会在遇到没预料过的类型时默默"尝试解析"，产出垃圾还标 ok。
MARKDOWN_TYPES = ("text/markdown", "text/x-markdown")
TEXT_TYPES = ("text/plain",)
HTML_TYPES = ("text/html", "application/xhtml+xml")

_WS_EOL = re.compile(r"[ \t]+$", re.MULTILINE)
_MULTI_BLANK = re.compile(r"\n{3,}")


@dataclass(frozen=True)
class Extracted:
    status: str          # ok / unsupported_format / empty / error
    text: str | None
    parser: str
    error: str | None
    char_count: int
    block_count: int


class _TextCollector(HTMLParser):
    """把 HTML 收成纯文本：块级标签换行，行内标签直接拼。

    不用 bs4 的理由：这里只需要「文本 + 段落边界」，而两个真实约束让它不值得引依赖 ——
    ① 解析层是 data-model 里唯一要 import 第三方解析库的地方，P2 反正会整个换成 docling，
       现在引一个只活半个月的依赖是纯成本；② 标准库 HTMLParser 对畸形 HTML 的容忍度
       比想象的好（它不会为了"修复"结构而丢正文）。
    """

    BLOCK_TAGS = {
        "p", "div", "section", "article", "header", "footer", "li", "tr",
        "h1", "h2", "h3", "h4", "h5", "h6", "blockquote", "pre", "table",
    }
    SKIP_TAGS = {"script", "style"}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag in self.SKIP_TAGS:
            self._skip_depth += 1
        elif tag in self.BLOCK_TAGS:
            self.parts.append("\n\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in self.SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
        elif tag in self.BLOCK_TAGS:
            self.parts.append("\n\n")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0 and data.strip():
            self.parts.append(data)

    def text(self) -> str:
        return "".join(self.parts)


def normalize(raw: str) -> str:
    s = raw.replace("\r\n", "\n").replace("\r", "\n")
    s = _WS_EOL.sub("", s)
    s = _MULTI_BLANK.sub("\n\n", s)
    return s.strip()


def block_count(text: str) -> int:
    """空行分隔的非空块数。**和 silver.doc_chunk 的切分口径必须一致**
    （那边是 `split(text, chr(10)||chr(10))` 后滤空），否则「这份文档能切几块」
    和「实际切出几块」会对不上，而那种偏差没人会主动去查。"""
    return sum(1 for b in text.split("\n\n") if b.strip())


def _ok(text: str, parser: str) -> Extracted:
    text = normalize(text)
    if not text:
        return Extracted("empty", None, parser, "归一化后正文为空", 0, 0)
    return Extracted("ok", text, parser, None, len(text), block_count(text))


def extract(content_type: str, data: bytes) -> Extracted:
    """**不抛异常**。任何失败都编码成 status，因为「这一份坏了」不该中断整批。"""
    ct = (content_type or "").split(";")[0].strip().lower()

    if ct in MARKDOWN_TYPES or ct in TEXT_TYPES:
        parser = "markdown-v1" if ct in MARKDOWN_TYPES else "text-v1"
        try:
            # errors="replace" 而不是严格模式：一份文件里一个坏字节不该让整份文档消失。
            # 替换字符（U+FFFD）会在切片质检里被看见，比整份丢掉更容易被发现。
            return _ok(data.decode("utf-8", errors="replace"), parser)
        except Exception as e:  # noqa: BLE001
            return Extracted("error", None, parser, f"{type(e).__name__}: {e}", 0, 0)

    if ct in HTML_TYPES:
        try:
            collector = _TextCollector()
            collector.feed(data.decode("utf-8", errors="replace"))
            collector.close()
            return _ok(collector.text(), "html-v1")
        except Exception as e:  # noqa: BLE001
            return Extracted("error", None, "html-v1", f"{type(e).__name__}: {e}", 0, 0)

    return Extracted(
        "unsupported_format",
        None,
        "none",
        f"P1 解析器不支持 {ct or '(空 content_type)'}；P2 的 IDP 解析（docling）会覆盖",
        0,
        0,
    )


if __name__ == "__main__":  # pragma: no cover - 手工冒烟用
    demo = [
        ("text/markdown", b"# T\n\na\n\n\n\nb  \n"),
        ("text/html", b"<html><body><h1>T</h1><p>a</p><script>x=1</script><p>b</p></body></html>"),
        ("application/pdf", b"%PDF-1.4"),
    ]
    for ct, payload in demo:
        r = extract(ct, payload)
        print(f"{ct:22} → {r.status:18} chars={r.char_count:>3} blocks={r.block_count} {r.error or ''}")
