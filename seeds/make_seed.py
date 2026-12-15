"""造假数据源：把 N 份对象塞进 landing 桶，当作"外部源"。

为什么要有它：
    接入作业不能拿真源来开发 —— 真源会变、会限流、会要凭证，而且出问题分不清是我们的
    bug 还是源的问题。所以先有一个我们完全控制的假源：内容、元数据、坏样本都是已知的。

**按契约分发**：`upload()` 看源声明的是哪个契约，决定造「文档」还是「事件」。
    这不是偷懒的 if，是事实：两种契约的对象长得完全不一样（PDF/HTML vs JSON 事件），
    连"坏样本"的定义都不一样（非法 content_type vs 非法 event_type）。
    对外保持同一个入口，是因为调用方（m2/m3/m4 的 DoD）只关心「给这个源造一批新对象」。

刻意做坏的样本（不是意外，是设计）：
  文档源 ① 一份对象声明 `Content-Type: application/zip` —— 契约的 enum 里没有它。
        ② 一份不声明 owner —— 归属必须源侧逐个声明，没声明就是坏数据。
  事件源 ① 一份没有 tenant_id；② 一份 event_type 不在白名单；
        ③ 一份根本不是 JSON —— 这条验的是「坏正文只坏一条，不炸整批」。

内容确定性：
    同样的 (序号, 扩展名, tag) 生成同样的字节 → sha256 稳定 → 重跑造数不会造出"新数据"，
    「幂等」这件事才测得出来。需要每次都不一样时（verify 用），传 tag 把时间戳拌进内容。

用法：
    python -m seeds.make_seed                      # 造 seed_s3_apac 的 20 份
    python -m seeds.make_seed --source seed_verify --tag 20261203T1200
    python -m seeds.make_seed --source seed_ticket_apac --good 5
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

from ingest.fetch import client
from ingest.registry import SourceSpec, load

CORPUS = Path(__file__).resolve().parent / "corpus"

# 18 份好数据按这四种类型分布。四种都要出现，否则 content_type 的 enum
# 只有三个值被测过，第四个（docx）哪天写错了没人知道。
LAYOUT = (
    [("pdf", "application/pdf")] * 8
    + [("html", "text/html")] * 5
    + [("md", "text/markdown")] * 3
    + [("docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document")] * 2
)

# 事件源的固定排布：五张工单 × 五种事件类型，够覆盖枚举全值。
TICKET_IDS = [f"TCK-{n}" for n in range(104271, 104276)]
EVENT_TYPES = ["ticket_created", "ticket_updated", "comment_added", "ticket_updated", "ticket_closed"]
PRIORITIES = ["p2", "p3", "p1", "p2", "p4"]


def make_body(seq: int, ext: str, tag: str, label: str = "亚太资料库") -> bytes:
    """够用的假内容：不追求格式正确，只要求「非空 + 每份不同 + 同输入同输出」。

    `label` 必须从 SourceSpec 传进来，**不能在这里写死源的名字**。
    第一版就是写死的「亚太资料库」，结果加第二个源时，欧非源造出来的文档标题
    还叫「亚太资料库 第 01 号文档」—— 数据看着像新的，其实还是第一个源的烙印。
    """
    stamp = tag or "fixed"
    title = f"{label} 第 {seq:02d} 号文档（{stamp}）"
    if ext == "pdf":
        return (
            b"%PDF-1.4\n1 0 obj<</Type/Catalog>>endobj\n"
            + f"% contexta seed {stamp} #{seq:02d} {title}\n".encode()
            + b"trailer<</Root 1 0 R>>\n%%EOF\n"
        )
    if ext == "html":
        return (
            f"<!doctype html><html><head><title>{title}</title></head>"
            f"<body><h1>{title}</h1><p>seed {stamp} #{seq:02d}</p></body></html>\n"
        ).encode()
    if ext == "md":
        return f"# {title}\n\nseed {stamp} #{seq:02d}\n".encode()
    # docx：不造真 zip 结构，只保证字节非空、类型由 Content-Type 声明（gate 认声明+大小，不解析字节）
    return f"PK\x03\x04 contexta seed {stamp} #{seq:02d} {title}\n".encode("utf-8", "ignore")


def upload(spec: SourceSpec, *, good: int = 18, bad: int = 2, tag: str = "") -> list[str]:
    """按源声明的契约造一批对象，返回 key 列表（给清理用）。

    对调用方保持一个入口：DoD 脚本只关心「给这个源造一批新的」，不关心是文档还是事件。
    """
    if spec.contract_name == "ticket_event":
        return upload_events(spec, good=good, bad=bad, tag=tag)
    return upload_docs(spec, good=good, bad=bad, tag=tag)


def upload_docs(
    spec: SourceSpec,
    *,
    good: int = 18,
    bad: int = 2,
    tag: str = "",
) -> list[str]:
    """往 `s3://{bucket}/{prefix}/{tag}/` 上传 good+bad 份。返回 key 列表（给清理用）。

    元数据里的 lang / pii **从 spec.defaults 派生**，不写死。
    写死会造成一个很难查的假象：新源明明在 YAML 里声明了 `lang: en`，
    落进 raw 却全是 zh —— 因为 gate 是 `obj.meta.get("lang") or spec.defaults.get("lang")`，
    对象元数据优先，defaults 永远轮不到。看起来像"defaults 没生效"，实际是造数工具
    把自己的假设当成了源的事实。
    """
    fs = client()
    folder = f"{spec.root}{tag + '/' if tag else ''}"
    keys: list[str] = []

    # 源自己的名字，从 display_name 取第一段（"欧非资料库（假数据源…）" → "欧非资料库"）。
    # 没有 display_name 就退回 source_id —— 总之不许再出现写死的中文名。
    label = spec.display_name.split("（")[0].split("(")[0].strip() or spec.source_id

    base_lang = spec.defaults.get("lang", "zh")
    base_pii = spec.defaults.get("pii", "low")
    # pii 在一个源内要有多值（下游按它分流），所以每 3 份换一个不同的：
    # 基础值取 defaults，交替值取"另一个合法枚举"，不写死成 none。
    alt_pii = "high" if base_pii == "none" else "none"

    layout = (LAYOUT * ((good // len(LAYOUT)) + 1))[:good]
    for seq, (ext, content_type) in enumerate(layout, start=1):
        key = f"{folder}{seq:02d}.{ext}"
        fs.pipe(
            key,
            make_body(seq, ext, tag, label),
            ContentType=content_type,
            Metadata={
                "owner": "data-platform@contexta",
                # S3 的自定义元数据**只允许 ASCII**，中文标题必须百分号编码后再放。
                # 这是 S3 的硬限制（boto 直接拒），不是 MinIO 的怪癖 —— 别想着绕过，
                # 想放中文标题只有三条路：编码、放 manifest、或者从对象键派生。
                "title": quote(f"{label} 第 {seq:02d} 号文档", safe=""),
                "lang": base_lang,
                "pii": base_pii if seq % 3 else alt_pii,
            },
        )
        keys.append(key)

    # 坏样本 ①：非法 content_type
    bad_key = f"{folder}bad_ct.pdf"
    fs.pipe(bad_key, make_body(99, "pdf", tag, label), ContentType="application/zip",
            Metadata={"owner": "data-platform@contexta", "title": quote("坏样本：非法 content_type", safe="")})
    keys.append(bad_key)

    # 坏样本 ②：不声明 owner
    bad_key = f"{folder}bad_owner.md"
    fs.pipe(bad_key, make_body(98, "md", tag, label), ContentType="text/markdown",
            Metadata={"title": quote("坏样本：没声明 owner", safe="")})
    keys.append(bad_key)

    if bad > 2:
        print(f"  [warn] 只准备了 2 份坏样本，其余 {bad - 2} 份按好数据造")
    return keys


def upload_corpus(spec: SourceSpec, *, only: str = "", root: str = "handbook/") -> list[str]:
    """把 `seeds/corpus/*.md` 当成真实语料上传。返回 key 列表。

    ── 为什么要有这条通道，而不是继续用 make_body ──────────────────────────
    `make_body` 造的是「亚太资料库 第 09 号文档（fixed）」—— 它能验证链路通不通，
    但它验证不了**检索对不对**：所有文档的正文长度一样、词分布一样、没有实体词，
    于是 BM25 排序结果是随机的，向量检索也没东西可区分。
    拿这种语料调 top_k、调融合权重，等于拿噪声调参；而调出来的参数会在第一批
    真实文档进场的当天全部作废。评测集也是同理：占位文本里没有「答案在哪一段」
    这个问题，所以金标集只能留空。

    ── 为什么默认**不带 tag 子目录** ──────────────────────────────────────
    `upload_docs` 的 tag 会拼进对象键（`{prefix}/{tag}/01.pdf`），那是给探针用的：
    每次 verify 都要造一批**新对象**，才能断言「本次新落盘」。
    真实语料要的恰恰相反 —— 改一篇文档，得让同一个 object_uri 的内容变，
    这样 asset_id（= 内容指纹）变、object_uri 不变，才是「文档更新」而不是
    「多了一份新文档」。带 tag 的话 v2 会和 v1 并存，语料里同一份文档有两版，
    检索会同时返回两段互相矛盾的正文。

    `only` 用来只上传指定前缀的文件（如 `only="09"`），演练「改一篇」时用。
    """
    fs = client()
    folder = f"{spec.root}{root}"
    files = sorted(CORPUS.glob("*.md"))
    if not files:
        raise SystemExit(f"{CORPUS} 里没有 .md 文件 —— 真实语料还没写？")
    if only:
        files = [f for f in files if f.name.startswith(only)]
        if not files:
            names = ", ".join(p.name for p in sorted(CORPUS.glob("*.md")))
            raise SystemExit(f"--only {only} 没匹配到文件。可用的：{names}")

    keys: list[str] = []
    for f in files:
        text = f.read_text(encoding="utf-8")
        # 标题取第一个一级标题。取不到就退回文件名 —— 但绝不编一个，
        # 编出来的标题会进 doc_object.title，然后被当成源侧声明的元数据。
        title = next((ln[2:].strip() for ln in text.splitlines() if ln.startswith("# ")), f.stem)
        key = f"{folder}{f.name}"
        fs.pipe(
            key,
            text.encode(),
            ContentType="text/markdown",
            Metadata={
                "owner": "docs@contexta",
                "title": quote(title, safe=""),
                "lang": spec.defaults.get("lang", "zh"),
                "pii": spec.defaults.get("pii", "low"),
            },
        )
        keys.append(key)
    return keys


def make_event(seq: int, tag: str, tenant: str) -> dict:
    """一条事件的业务本体。**事件身份只由三个字段决定**：

        (ticket_id, event_type, occurred_at)  →  event_id

    于是 tag 必须满足两条互相拉扯的要求：

      · 换 tag 要产生**新事件**（否则 DoD 每轮都在重跑同一批，测不出「有没有落」）
      · 同 tag 要产生**同一批事件**（否则「重跑造数 + 重跑接入」不是幂等演练）

    做法：tag 参与发生时间的偏移（整批一起平移），而不是随 seq 乱变。
    同一 tag → 同一组时间戳 → 同一组 event_id；换 tag → 整批变成另一组事件。
    """
    idx = seq % len(TICKET_IDS)
    # tag 决定整批的整体平移量（分钟）。没有 tag 就是基准日，造出来的数据永远一样。
    shift = int(hashlib.sha256(tag.encode()).hexdigest()[:6], 16) % 100_000 if tag else 0
    return {
        "ticket_id": TICKET_IDS[idx],
        "event_type": EVENT_TYPES[idx],
        "tenant_id": tenant,
        "priority": PRIORITIES[idx],
        "payload": {
            "status": "resolved" if EVENT_TYPES[idx] == "ticket_closed" else "open",
            "assignee": f"E{10000 + idx}",
            "note": f"seed {tag or 'fixed'} #{seq:02d}",
        },
        "occurred_at": (datetime(2026, 12, 2, 8, 0, tzinfo=timezone.utc)
                        + timedelta(minutes=shift + seq)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def upload_events(
    spec: SourceSpec,
    *,
    good: int = 5,
    bad: int = 3,
    tag: str = "",
    reexport: bool = False,
) -> list[str]:
    """造一批 JSON 事件对象。返回 key 列表（给清理用）。

    `reexport=True` 造的是**同一批事件被上游重新导出**的模样：业务字段一字不差，
    但字节不同（缩进不同 + 多一个导出侧的信封字段）。
    这是事件表最关键的一条验具 —— 内容指纹会变、event_id 不会变，
    所以「按 event_id 判重」的接入应该落 0 行；「按 sha 判重」的会落 N 行。

    为什么信封里可以多字段而契约不必扩：契约校验的是**翻译后的报文**，不是源侧原文。
    翻译器（gate._build_ticket_event）只取它认识的键，多余字段进不了湖仓 ——
    这既是隔离，也是「源头随便加字段不会把下游带崩」的保证。
    """
    fs = client()
    folder = f"{spec.root}{tag + '/' if tag else ''}"
    # 租户从源 YAML 的 defaults 取（不写死 apac）：换一个源就该换一个租户，
    # 写死会让「跨租户」这条约束永远测不到。
    tenant = spec.defaults.get("tenant", "apac")
    keys: list[str] = []

    for seq in range(1, good + 1):
        body = make_event(seq, tag, tenant)
        key = f"{folder}evt_{seq:02d}.json"
        if reexport:
            # 同一个事件、不同字节：缩进变了 + 上游多给了一个导出信封字段。
            # 注意**不加外壳**（不是 {"event": {...}}）：那属于"换了报文形状"，
            # 该在翻译器里处理，不该偷偷混进这条演示里。这里只变字节，不变语义。
            doc = dict(body)
            doc["exported_by"] = "s3-batch-export/2.1"
            payload = json.dumps(doc, ensure_ascii=False, indent=2).encode()
        else:
            payload = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()
        fs.pipe(key, payload, ContentType="application/json",
                Metadata={"owner": "support-platform@contexta"})
        keys.append(key)

    # 坏样本 ①：缺 tenant_id（必填）
    b = make_event(11, tag, tenant)
    b.pop("tenant_id")
    fs.pipe(f"{folder}bad_tenant.json", json.dumps(b, ensure_ascii=False).encode(),
            ContentType="application/json", Metadata={"owner": "support-platform@contexta"})
    keys.append(f"{folder}bad_tenant.json")

    # 坏样本 ②：event_type 不在白名单
    b = make_event(12, tag, tenant)
    b["event_type"] = "ticket_reopened"
    fs.pipe(f"{folder}bad_event_type.json", json.dumps(b, ensure_ascii=False).encode(),
            ContentType="application/json", Metadata={"owner": "support-platform@contexta"})
    keys.append(f"{folder}bad_event_type.json")

    # 坏样本 ③：正文根本不是 JSON —— 验的是「坏一条不炸一批」
    fs.pipe(f"{folder}bad_json.json", b"{not json at all", ContentType="application/json",
            Metadata={"owner": "support-platform@contexta"})
    keys.append(f"{folder}bad_json.json")

    if bad != 3:
        print(f"  [warn] 事件源固定 3 份坏样本，请求的 bad={bad} 已忽略")
    return keys


def delete(spec: SourceSpec, keys: list[str]) -> int:
    fs = client()
    for key in keys:
        try:
            fs.rm(key)
        except FileNotFoundError:
            pass
    return len(keys)


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="python -m seeds.make_seed", description="造假数据源")
    ap.add_argument("--source", default="seed_s3_apac")
    ap.add_argument("--good", type=int, default=18)
    ap.add_argument("--bad", type=int, default=2)
    ap.add_argument("--tag", default="", help="放进子目录，并把 tag 拌进内容（让 sha 变化）")
    ap.add_argument("--corpus", action="store_true",
                    help="上传 seeds/corpus/ 的真实语料（markdown），而不是造占位文档")
    ap.add_argument("--only", default="", help="配合 --corpus：只传文件名以该前缀开头的（如 09）")
    args = ap.parse_args(argv[1:])

    spec = load(args.source)

    if args.corpus:
        if args.tag:
            # 这两件事互斥：tag 会造新对象，而真实语料要的是「同一个对象内容变」。
            # 允许它们一起用的唯一结果，是语料里同一份文档出现两版而没人报错。
            raise SystemExit("--corpus 与 --tag 不能同时用：tag 会造新对象而不是更新对象")
        keys = upload_corpus(spec, only=args.only)
        print(f"已上传 {len(keys)} 份真实语料 → s3://{spec.root}handbook/")
        for k in keys:
            print(f"  {k}")
        return 0

    keys = upload(spec, good=args.good, bad=args.bad, tag=args.tag)
    print(f"已造 {len(keys)} 个对象 → s3://{spec.root}{args.tag + '/' if args.tag else ''}")
    if spec.contract_name == "ticket_event":
        print(f"  好事件 {args.good} 条；坏样本 3 条（缺 tenant / 非法 event_type / 正文不是 JSON）")
    else:
        print(f"  好数据 {args.good} 份；坏样本 2 份（非法 content_type / 缺 owner）")
    print(f"  时间 {datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
