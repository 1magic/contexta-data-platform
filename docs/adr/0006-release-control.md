# ADR 0006：发布控制面的骨架

- 状态：已采纳（2026-12-04）
- 影响范围：`ops.release_manifest` / `ops.release_pointer` / `ops.eval_report` / `serve/release.py` / `serve/api.py` / `infra/migrations/0010_release_control.sql`
- 相关：ADR 0004（幂等键）、ADR 0005（混合检索）、计划 §4.4 / §6.6 B15 / §6.11

## 背景

计划 B15 要求「manifest 生成（六组件齐 + 评测证据在 + 红线已定义）+ `ops.release_pointer`
（服务每请求读一次，不缓存死）」，验收两条：缺评测证据时拒绝生成；改指针后服务下一次请求即生效。

这一层的**存在理由**写在计划 §6.11：跨仓不变量的唯一检查点是发布前的 manifest 校验。
两个仓各自绿了，不代表「数据版 + 索引版」是配对的 —— 没有任何单仓的测试能同时看到两边。

做这件事时正好撞上一个现实：**这个项目没有标注评测集**（见 ADR 0005 末尾）。
于是「缺评测证据就拒发」这条规矩从纸面变成了当下就在生效的约束。
本 ADR 记的是围绕这个处境做的六个决定。

---

## D1：manifest 不可变，指针可覆盖 —— 两张表，不是一张

`ops.release_manifest` 是 append-only：每次发布一行，永不修改。
`ops.release_pointer` 是 upsert：每个 env 一行，「此刻用哪一版」。

**回滚不改 manifest，改指针。** 所以每一次「发出去过什么」都留着，
包括被回滚掉的那些 —— 这是回滚能被审计的前提。

合成一张表的后果：回滚要 UPDATE manifest 的 `active` 字段。
于是「这条记录描述的那次发布」和「它现在还有没有效」混在同一行，
而后者每变一次就要改历史记录。审计的意义就没了。

`release_pointer.env` 是主键，所以「同一环境只有一个当前版本」是数据库能强制的事实。
这和 `idx.index_release` 上那条「同时只有一个 ready」是同一个判断：
服务态最怕的不是选错版本，是**两个版本同时活着**。

## D2：`ops.eval_report` 是计划外的表（第 14 张）

计划 §4.3 的 `release_manifest` 有一列 `eval_report_id`，但 12 张表的清单里
没有评测报告本身的位置 —— 又一处「点了名字没给落点」（第一处是 `idempotency_key`，ADR 0004）。

这里补最小形态：`eval_report_id / golden_set_size / metrics / passed / note`。
够回答三个问题：这次发布依据的是哪次评测、评了多少条、过没过。

完整的评测系统是 §6.7 的 C8–C13，那时这张表会长出更多列（分层配比、逐条明细）。
但**「有没有证据」这个判断从今天起就能做** —— 不必等评测系统建完。

## D3：红线进 manifest，替换计划里的 `stages`

计划原表有 `stages` 列（灰度阶段）。落地成 `redlines`(jsonb)。

理由：`stages` 描述的是「怎么放量」，而**「什么情况下自动回滚」必须在发布的同一刻写死**。
分开写的话，红线会变成「出事之后再讨论」的东西 —— 而事后定阈值的组织，
最后都会定成「再观察观察」。

灰度阶段（5/25/50/100）属于 P3 的 canary 编排（B17），到那时它进 `components`
或单独一张表都行；红线不一样，它是**这次发布这个决定的一部分**。

`check_redlines()` 要求三项都是**正数**。`error_rate: 0` 是看起来严格、
实际永远不触发的值 —— 这类「安全但无效」的红线比没定义更糟，它让人以为有保护。

## D4：指针每请求现查，不加任何缓存

计划的原话是「服务每请求读一次，不缓存死」。这句话如果实现成
「进程启动时读一次放进全局变量」，它**看起来**成立：回滚脚本跑完、指针确实改了、
然后重启服务，一切正常。直到某天有人回滚完忘了重启。

所以 `current_pointer()` 每次调用都查库。一次 PG 主键查询是亚毫秒级的事，
而「以为回滚了其实没有」是事故级的事。

`verify/m18` 第⑩组为此加了一条：改指针前后的**两次响应必须不同**。
如果实现成启动时读一次，这条也会绿（进程没重启），所以「不同」才是真正的判据。

## D5：配对校验必须从**两个**来源取值（这一条是踩出来的）

第一版写成这样：

```python
# 从索引批次里取数据版本
row = SELECT index_release_id, data_release_id FROM idx.index_release WHERE ...
components = {"data_snapshot": row.data_release_id, ...}
# 然后校验
if idx_row.data_release_id != components["data_snapshot"]: raise
```

校验恒真 —— **两边取的是同一个值**，永远相等。

当时的想法是「同一个来源取，两边才对得上」。恰好相反：
配对校验要抓的是「索引落后于数据」——文档改了、Nessie main 往前走了、而索引还是旧的。
这种情况下两边**必然不同**，而只有从两个不同来源取值，这个差异才可能出现。

改成：

| 组件 | 来源 | 语义 |
|---|---|---|
| `data_snapshot` | `lx.data_release()` → Nessie main **此刻**的 commit | 数据现在是什么版本 |
| `index_release.data_release_id` | `idx.index_release` 批次记录 | 索引当初钉的是哪个版本 |

两者不等 → 拒绝发布。

推广的一句话：**任何“校验两边一致”的代码，先问一句“这两边是同一个变量吗”。**
是的话，它校验的是自己，永远为真，而这种代码看起来完全正常。

## D6：拒绝时一行都不写

`make_manifest()` 的每一道校验都在写库之前。任何一项不过就抛 `ManifestRefused`，
库里不留半成品。

留一条「生成了一半的 manifest」的后果不是数据脏，是**语义歧义**：
下一个人看到它只会困惑「这条算不算发过」。而 release_id 一旦存在，
指针就可能在某次误操作里指向它。

对应的 DoD 要求也不只是「能拒绝」，而是**拒绝的理由可区分**：
`no_eval_evidence` / `eval_report_missing` / `eval_report_failed` / `eval_report_empty` /
`redlines_incomplete` / `redlines_invalid` / `components_incomplete` /
`data_index_mismatch` / `index_release_missing` / `release_not_found`。

这十个原因对应十种不同的处置动作（去补评测 / 去看评测是不是没过 / 去重建索引 / …），
混成一句「校验失败」等于把排查工作推给下一个人。

---

## 一个当下的真实后果

`verify/m18` 的第②组是这样一条断言：

> 不给 `eval_report_id` 时拒绝，理由是 `no_eval_evidence`。

**它现在一直会绿，因为在补出评测集之前，这个项目本来就发不出去新版本。**

这是刻意的，也是这一层存在的意义 —— 一个「能发但没证据」的通道，
迟早会被用来发没证据的东西。等 `verify/m18` 第②组变红的那天，
说明有人给了一条评测证据；那时该做的事是去核对那份证据真不真实，
而不是庆祝「终于能发了」。

---

## 未决

1. **六组件的构成是我定的，计划没给清单。** 现在是
   `catalog / data_snapshot / data_fingerprint / index_release / embedding_model / llm_provider`。
   `data_fingerprint` 第一版取 SQLMesh 的模型指纹，结果恒为 `"unknown"` ——
   这个 PG 实例里根本没有 `sqlmesh` schema 的表。已改为 `corpus_fingerprint`
   （chunk 内容指纹，与批次号同一个函数），代价是发布时多读一遍 silver（约 200ms）。
   同时 `check_components` 收紧了：**值是占位符（`unknown`/`none`/`-`/空）一律算缺项**。
   那个洞本来很隐蔽 —— manifest 里写着「指纹 unknown」，六组件「齐」，校验全绿。
2. **`stages`（灰度阶段）没有落点**，等 P3 的 B17。
3. **红线只有阈值，没有判定动作。** 现在 `redlines` 只是记下来；
   「触发之后自动回滚」需要 B17 的 canary 编排去读它。在那之前它是一份承诺，不是机制。
