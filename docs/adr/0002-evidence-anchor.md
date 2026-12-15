# ADR 0002：证据锚点独立成表，locator 用 jsonb

- **状态**：已采纳
- **日期**：2026-12-04
- **相关**：ADR 0001、`docs/table-catalog.md` §一、`transforms/models/silver/doc_chunk.sql`

## 背景

现在的 `silver.doc_chunk` 把锚点内联成一个字符串列：

```
object_uri || '#chars=' || char_start || '-' || char_end
→ s3://contexta-landing/seed_s3_apac/14.md#chars=0-186
```

这在 P1 够用：拿去 `substr(text, start + 1, count)` 能逐字截回原文，写这份 ADR 时
132/132 通过（数字会随数据增长，口径不变）。
**但它是错的终态，而且错在两处。**

## 问题一：字符偏移不是所有格式的正确锚点

Markdown 和 HTML 归一化成纯文本之后，全局字符偏移是对的。
PDF 不是：它的正确锚点是**页码 + 页面坐标**。给一个 PDF 的 chunk 说「chars 0-186」，
用户拿到的是一段没法在原文里定位的文字——因为 PDF 的「第 186 个字符」取决于
提取器怎么排的阅读顺序，换个提取器就变了。

音视频更远：锚点是时间码。

**用一个字符串列承载这三种语义，等于要求下游自己解析字符串来判断类型。**
下游一定会用 `LIKE '%#chars=%'` 来判断——那是个已经决定了「以后不能加类型」的写法。

## 问题二：一个 chunk 可能需要多个锚点

这不是假设。一个 chunk 跨 PDF 的两页时，需要**两个** anchor（每页一个 bbox），
才谈得上「完整定位」。字符串单列在结构上就表达不了 N:1——
真要表达只能塞个 JSON 数组进字符串，那就是在 VARCHAR 里重新发明 jsonb。

计划的表结构里 `evidence_anchor` 有独立的 `anchor_id` 和 `chunk_id`，
是一个 N:1 的子表，正是因为这个。

## 决策

### D1：`silver.evidence_anchor` 独立成表

```
silver.evidence_anchor
  anchor_id   VARCHAR   -- 确定性 ID：anc_ + md5(chunk_id : kind : 序号)[:16]
  chunk_id    VARCHAR   -- 指回 silver.doc_chunk，N:1
  kind        VARCHAR   -- chars / pdf / av（P1 只有 chars）
  locator     VARCHAR   -- 类型专属的定位信息，内容是 JSON 文本（见下方「为什么不是 jsonb」）
  resolved    BOOLEAN   -- 此刻能不能解析回原文（P2 指标的分母/分子都靠它）
  object_uri  VARCHAR   -- 冗余一列：校验时不用回表
```

**没有「锚点建立时间」这一列**，原设计有 `located_at = NOW()`，实现时删掉了。
非确定性函数会让模型每次渲染出不同的 SQL，指纹每次都变，于是**每次 apply 都重建这张视图**。
后果不止是浪费：它让 `m3_bronze` 的「没有改动时不该重刷」变红，而那条断言红了指向的是
「state 库坏了」——**一个模型的非确定性伪装成了另一个模块的 bug**。
锚点的建立时间本来也没有消费者，真要溯源看 `bronze.doc_text.parsed_at`。

`chunk_id` 是外键语义但**不建 Iceberg 外键**（Iceberg 没有外键约束），
靠 verify 断言「每个 chunk 至少有一个 anchor」。

### D2：locator 用 jsonb，不用宽表

**选定**：`locator` 是 jsonb，形状按 `kind` 区分：

```jsonc
// P1 · markdown / html / txt
{"kind": "chars", "start": 0, "end": 186}

// P2 · PDF（docling 版面还原之后）
{"kind": "pdf", "page": 3, "bbox": [72, 120, 540, 380]}

// P3+ · 音视频
{"kind": "av", "start_ms": 12400, "end_ms": 18900}
```

**理由**：宽表方案（`char_start` / `char_end` / `page` / `bbox_x1` / … 全做成列）
有两个硬伤：每加一种格式就要 `ALTER TABLE`，而且任意时刻一半的列是 NULL。

**代价（必须写清楚，不然以后有人以为是白拿的）**：
1. **没有类型安全**。写错 key（`"strat"`）不会报错，只会静默变成「解析不了」。
   缓解：写入侧只有一处（一个 SQL 模型），并且在 verify 里断言 key 的集合。
2. **不能建普通 btree 索引**。`locator->>'start'` 可以建表达式索引，但 `BETWEEN` 查询
   要显式建。P1 只有 147 行，不建；触发条件是「anchor 表超过 10 万行」。
3. `jsonb` 在 Trino 里是 `VARCHAR` + `json_format`，读写要转两次。
   这是跨引擎的固有摩擦，不是选错了。

**实现时发现的一个约束（计划没写）**：`jsonb` 是 **PostgreSQL 的类型**，
而这张表在 Iceberg 上，Iceberg 的类型系统里根本没有 json —— 只有 string / struct / list / map。

三个选项，选了第三个：

| 方案 | 为什么不用 |
|---|---|
| PG 的 `jsonb` | 这张表不在 PG。PG 只放服务态，明细数据在 Iceberg（§4.1 分权） |
| Iceberg `struct` | 类型安全，但 P2 加 `page`/`bbox` 就得 `ALTER TABLE`，违背「加 key 不改表结构」这个初衷 |
| Iceberg `string` | 存 JSON 文本。**采用**，代价见上三条 |

所以列类型是 `VARCHAR`，内容是 JSON 文本。没有类型安全这件事用两道闸兜：
写入侧只有 `silver/evidence_anchor.sql` 一个模型，以及 verify 里
`json_size(...) = 3 AND json_extract_scalar(locator,'$.kind') = 'chars'` 这组断言。
**没有闸的裸 JSON 才是坑。**

### D3：P1 的 `resolved` 真算，不占位

`resolved` 对 `chars` 型锚点的定义是**可执行的**：拿 `object_uri` 取回原文，
按区间截取，和 `doc_chunk.text` 逐字相同 → true。

这条现在就能算，而且必须现在算——它正是计划 P2 硬指标「锚点可解析率 100%」的口径。
如果 P1 填个 `true` 占位，到 P2 才第一次真跑，等于把风险推迟到最难改的时候。

### D4：`doc_chunk` 暂时不加 `section_id` / `tokens`

计划 §4.2 里 chunk 有这两列。**现在不加**，理由一致：**没有消费者。**

- `section_id` 要指回 `silver.knowledge_section`，而那张表要等 P2 的标题树。
  现在加一个全 NULL 的列，等于在契约里写下一个「以后再说」。
- `tokens` 取决于用哪个 tokenizer。P1 没有真实模型，估出来的数没有任何人消费；
  等 RAG 骨架真要做上下文预算时再加，那时才知道要 `cl100k` 还是别的。

**触发条件**：P2 建 section 树时加 `section_id`（同一批改）；RAG 骨架开始做
上下文预算时加 `tokens`。

### D5：P1 不分区

计划写 `doc_date` 分区，但**文档没有可靠的发布日**——这和 `bronze.doc_text`
按 `parsed_at` 而不是业务时间分区是同一个问题。

P1 表只有一百多行，不分区。触发条件：超过 100 万行，或出现「按文档时间范围扫描」的查询。

## 后果

- `silver.doc_chunk.anchor` 这一列**保留但标记废弃**，P2 拆完之后删。
  保留的理由：现有 verify（m9）在断言它，一次性删掉会让回归红，
  而「回归红了就改断言」这条纪律不能用在「产品本来就要改」的地方——
  那会让人分不清是断言不严还是结构在变。
- RAG API 从第一天就按 `evidence_anchor` 取锚点，**不碰 chunk 的字符串列**。
  这样 P2 拆的时候 API 一行都不用改。
- `resolved` 让「锚点可解析率」从 P2 才有的指标，变成 P1 就随时能查的数字。

## 未决

1. `kind` 目前是独立列 + locator 里再写一份，有冗余。要不要去掉其中一个？
   倾向保留冗余：独立列能建索引（按格式统计），locator 里那份让 jsonb 自解释。
   等真出现不一致再定。
2. 一个 chunk 跨页时的 anchor 排序（哪个是「主锚点」）——P2 再定，
   现在只有 `chars` 一种，恒为 1 个。
