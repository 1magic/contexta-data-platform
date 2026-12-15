# ADR 0010：回滚是两道门 —— 发布指针与索引批次必须同一次改

- 状态：已采纳（2026-12-07）
- 影响范围：`serve/rollback.py`（新）/ `serve/checklist.py`（③ 回滚可用）/ `serve/release.py`（未改，见 D4）/ `verify/m25_rollback.py`（新）/ `verify/m25` 接进 `make verify`（28 → 29 项）/ `data-model/ingest/registry.py`（`SourceSpec.serving` 去掉缺省值）
- 相关：ADR 0003（词法索引）、ADR 0006（发布控制）、`data-platform/infra/README.md` 坑 66 / 坑 67 / 待办 16 / 待办 32 / 待办 33

## 背景

`lexical_index.py`、`vector_index.py`、`m13`、`m15` 里一共七处注释写着同一句话的变体：

> 旧批次留着是回滚要用。

写这个 ADR 之前，**没有任何一行代码能把 `ready` 切回去**。能回滚的唯一办法是手工敲
`UPDATE idx.index_release SET state='ready'`。也就是说，那句话描述的是一个数据结构属性
（行确实在），不是一项能力（没人能把它用起来）。

这种状态会自我掩盖，因为它同时喂饱了两个检查：

- `checklist` 的「回滚可用」数的是 `count(state='superseded')` —— **数行数**。
  行会一直在（连 `m17` 的 TRUNCATE 重灌都只清行、不清批次账），所以这一项永远绿。
- 代码注释说得斩钉截铁，读的人不会去查「到底有没有这个函数」。

本 ADR 记的是把「回滚」从一句话变成一个机制的四个决定。D3 是写完才发现的。

---

## D1：回滚的单位是「发布版本」，不是「索引批次」

批次号 `irx_xxx` 只说明「这批 chunk 的内容 + 编码器」。它不带「这次发布评过什么、
红线是多少、数据版本是哪个」—— 那些在 `ops.release_manifest` 里。

所以 `rollback_to()` 的入参是 `release_id`。回到一个没有 manifest 的索引批次，
等于回到一个没人签过字的版本：它可能评测没过、可能数据版本对不上。
那种回滚在事后无法解释 —— 而**回滚恰恰是最需要事后能解释的操作**。

判据：**如果一件事的合理性要靠一张凭证来主张，那这张凭证必须是操作的单位。**
拿不到凭证的那些目标，列出来但标 `blocked_by`，而不是从清单里消失 ——
「为什么不出现」和「不出现」在输出里长得一样。

## D2：两个读者，一次事务

「服务跑的是哪一版」被两个独立的东西各自回答：

    ops.release_pointer → ops.release_manifest.components.index_release   服务自称的版本
    idx.index_release WHERE state='ready'                                 检索实际用的版本

只改一个的后果是**两边都不报错**：指针说 A 版，检索用 B 版。
这和 `release.py` 模块注释里警告过的「回滚完忘了重启、服务带着旧版本跑一整天，
而所有人都以为已经回滚了」是同一种病 —— 那次是进程内缓存，这次是第二张表。

所以回滚必须在一个事务里同时写 `idx` 和 `ops`。好在它们同库，一个事务就够。
如果哪天分库，回滚就得变成两阶段（写意图 → 执行 → 对账），那是另一个规模的工程。

判据：**任何「让服务换一个版本」的操作，都要先问「有几个读者会因此不同步」。**
只有一个读者的版本切换是不存在的，除非整个系统只有一个进程。

## D3：`state='superseded'` 不等于「可以回」

第一版 `targets()` 是查 `idx.index_release WHERE state='superseded'`，直接列出来当可回目标。

这漏了一件事：`superseded` 只说明「它曾经 ready、后来被顶掉」，**不说明行还在**。
`m17` 会 `TRUNCATE` 三张表再重灌；`chunk_lexical` 对 `index_release` 还是 `ON DELETE CASCADE`，
将来做批次回收时删一行 release 就带走它所有行。删完之后批次账还在，于是

    SELECT count(*) FROM idx.index_release WHERE state='superseded'

仍然是正数，看起来「有退路」。而把 `ready` 切到那个批次，检索返回 0 条 ——
**服务不报错，只是所有问题都答「没找到」。**

改法：`rows_of()` 真去数行，`rollback_to()` 多一条 `index_release_empty` 拒绝理由。
这和 ADR 0009-D2 是同一类错误：**一个词在两种粒度上含义不同，用错一次就静默失效。**

判据：**别用状态字段代表能力。** 状态说「它曾经是什么」，能力要问「现在还能不能做」。

## D4：回滚**不**改 manifest，也**不**退数据

manifest 是 append-only 的凭证，回滚只改指针指向它 —— 这一条沿用 ADR 0006，没动。

真正需要单独立项的是**数据没退**：回滚之后 `idx.index_release.data_release_id`
钉的是旧 Nessie commit，而 main 还在新的那个上。所以严格说这不是「回到过去」，
是「索引退回旧版本、数据集继续往前走」。

在这套索引的形态下它是**能用**的：`idx.chunk_lexical` 自带 `text` 与 `char_start/end`
（ADR 0003 那一条「读路径不能依赖第二个存储」的副作用），旧批次的行还在库，
所以引用依然点得开、答案依然是当时那份内容。差别只在于有人去查 silver 表时看到的是新数据。

决定：**这个缺口不并进 verdict，单独一档 `data_lag` 显示。**
并进去的话（判 blocked 或红），人会去修本来正确的那一半 —— 指针和索引确实互指了，
回滚本身是成功的。而「要不要让数据也退」是一个产品判断，不是代码缺陷：

- 如果回滚的目的是「服务答得对」→ `data_lag=True` 可接受，写进 ADR 就够（当前选择）；
- 如果目的是「仓库里的数据也退回去」→ 那是 Nessie 侧的事（把 main 指回旧 commit，
  或者让读者按 manifest 里钉的 commit 取数），见待办 33。

判据：**「已知缺口」必须是一个能被读到的状态，不能是一句「回滚成功」。**
把缺口和失败分开报，比把两者合成一个红更有用 —— 前者让人做决定，后者让人猜。
