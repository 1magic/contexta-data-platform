"""idx 三张表的「拷一份 / 放回去」—— 给破坏性 DoD 留一条退路。

── 为什么需要它 ──
`m17`（索引可重建性）要证明的是「清空之后什么都查不到，而且能从 silver 重建出
一模一样的东西」。前半句只能靠**真清空真表**来证 —— 检索读的就是 `idx.*`，
换个 schema 建等于换了个考场，证不了「索引数据没有第二处存放地」。

但真清空会销毁历史批次，而历史批次是**回滚的退路**，并且**不可重建**：
批次号 = hash(数据版本 : 语料指纹 : 编码器)，其中「数据版本」是 Nessie main。
数据往前走了，旧批次就回不来。于是每跑一次全量回归，上一次发布的上一版
（也就是发布出问题时唯一能回去的地方）就永久消失。

── 所以顺序变成 ──
    拷一份 → 清空 → 重建 → 比对 → 把拷贝原样放回

语义一字不改：该清的还是清、该查不到的还是查不到、该比的一条不少。
变的只是「代价」——从**永久销毁**变成**临时占用**。

── 为什么是拷贝，不是别的两条路 ──
  · 独立 schema：要改 `build()` 签名和所有读路径，还多出一条不变量
    「服务读哪个 schema」。为一个测试改生产形状，不划算。
  · 默认跳过（`DESTRUCTIVE=1`）：等于承认 B14 日常不验，而它是「索引可再生」
    这件事的总验收 —— 不跑就等于没有。
  · 拷贝：不碰任何接口，且**比重建便宜一个数量级** —— m17 本来就要重算
    全部 embedding（O(n) 次编码），而拷贝只是搬字节（O(n) 字节）。

── 崩溃之后 ──
放回是**一个事务**：先 TRUNCATE 再 INSERT，要么全成要么全不成。
如果进程被 kill 在清空和放回之间，`idx.keep_*` 就是三张表唯一的副本 ——
所以 `residue()` 存在：下一次 m17 起手先查它，有残留就**拒绝开始**
（再清一次会把唯一的副本覆盖掉），并指向 `make index-restore`。

一句话判据：**一个会破坏生产状态的测试，必须让生产状态在它结束时逐字节回来。**
「差不多回来了」不算 —— 退路少一条，就是少一条。
"""

from __future__ import annotations

import argparse
import os
import sys

import psycopg
from psycopg import sql

PLATFORM = __import__("pathlib").Path(__file__).resolve().parents[1]
for p in (str(PLATFORM), str(PLATFORM.parent / "data-model")):
    if p not in sys.path:
        sys.path.insert(0, p)

from serve import lexical_index as lx  # noqa: E402

# 备份表 → 真表。**只覆盖 m17 会 TRUNCATE 的那三张。**
#
# `idx.retired_asset` 故意不在里面：它不是「索引内容」，是**输入**（哪些资产
# 该退出视图）。它被清空的话重建出来的语料就不是同一批了 —— 那 m17 会红，
# 但红的原因是测试自己改错了输入，不是架构泄漏。留着它。
KEEP = {
    "keep_release": "index_release",
    "keep_lexical": "chunk_lexical",
    "keep_embedding": "chunk_embedding",
}
# 插回的顺序不能反：chunk_* 有外键指向 index_release。
KEEP_ORDER = ["keep_release", "keep_lexical", "keep_embedding"]


def residue() -> list[str]:
    """上一次留下的备份表。空列表 = 上一次走完了。

    **这一条是闸，不是体检。** 有残留时再清空一次，等于把三张表唯一的副本
    覆盖掉 —— 而那时候真表里可能一行都没有。
    """
    with lx.pg_conn() as conn:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'idx' AND table_name = ANY(%s) ORDER BY table_name",
            (list(KEEP),),
        ).fetchall()
    return [r[0] for r in rows]


def backup() -> dict[str, int]:
    """把三张真表原样拷一份，**同一个事务**（三张表必须来自同一时刻）。"""
    n: dict[str, int] = {}
    with lx.pg_conn() as conn:
        conn.autocommit = False
        for keep, real in KEEP.items():
            conn.execute(
                sql.SQL("CREATE TABLE idx.{} AS SELECT * FROM idx.{}").format(
                    sql.Identifier(keep), sql.Identifier(real))
            )
        for keep, real in KEEP.items():
            n[real] = conn.execute(
                sql.SQL("SELECT count(*) FROM idx.{}").format(sql.Identifier(keep))
            ).fetchone()[0]
        conn.commit()
    return n


def restore() -> dict[str, int]:
    """把备份原样放回真表：先清空（清掉重建出来的批次），再插回去。**一个事务**。"""
    n: dict[str, int] = {}
    with lx.pg_conn() as conn:
        conn.autocommit = False
        # 先清空是必须的：重建出来的批次可能和备份里的批次同号（数据没变时
        # 批次号就是同一个），直接插会撞主键。
        conn.execute("TRUNCATE idx.chunk_lexical, idx.chunk_embedding, idx.index_release")
        for keep in KEEP_ORDER:
            real = KEEP[keep]
            conn.execute(
                sql.SQL("INSERT INTO idx.{} SELECT * FROM idx.{}").format(
                    sql.Identifier(real), sql.Identifier(keep))
            )
            n[real] = conn.execute(
                sql.SQL("SELECT count(*) FROM idx.{}").format(sql.Identifier(real))
            ).fetchone()[0]
        conn.commit()
    return n


def drop() -> None:
    """删掉备份表。**只在放回成功之后调用。**"""
    with lx.pg_conn() as conn:
        for keep in KEEP:
            conn.execute(sql.SQL("DROP TABLE IF EXISTS idx.{}").format(sql.Identifier(keep)))
        conn.commit()


def main() -> int:
    ap = argparse.ArgumentParser(description="idx 三张表的备份 / 放回（给 m17 留退路）")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="有没有残留的备份表（有 = 上次没走完）")
    sub.add_parser("backup", help="拷一份（真表不动）")
    sub.add_parser("restore", help="把备份放回真表并删掉备份表")
    args = ap.parse_args()

    res = residue()

    if args.cmd == "status":
        if not res:
            print("idx 下没有备份表 —— 上一次 m17 走完了（或者从没跑过）。")
            return 0
        print(f"idx 下有残留备份表：{', '.join(res)}")
        print("说明上一次 m17 清空了真表、但没放回去。真表现在可能是空的。")
        print("恢复：make index-restore")
        return 2

    if args.cmd == "backup":
        if res:
            print(f"已经有备份表了（{', '.join(res)}），不重复拷 —— 覆盖会销毁上一份。")
            return 2
        n = backup()
        print("已备份：" + " / ".join(f"{k} {v} 行" for k, v in n.items()))
        return 0

    # restore
    if not res:
        print("没有备份表可放回。")
        return 2
    missing = [k for k in KEEP if k not in res]
    if missing:
        print(f"[拒绝] 备份不完整，缺 {', '.join(missing)} —— 放回一半比不放回更糟。")
        return 2
    n = restore()
    print("已放回：" + " / ".join(f"{k} {v} 行" for k, v in n.items()))
    drop()
    print("备份表已删除。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
