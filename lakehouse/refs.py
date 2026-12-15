"""Nessie 引用的命令行入口。**「回看历史」和「回滚」都只能从这里做。**

为什么单独一个文件：这两个动作在 Nessie 下不是「表操作」，是「引用操作」，
语义跟 append/scan 完全不同（一次回退影响该引用上的**所有表**）。
放进接入作业里迟早会被当成「撤这一批」用，那是错的理解。

常用：

    python -m lakehouse.refs list                      # 有哪些 branch / tag
    python -m lakehouse.refs log -n 10                 # main 最近 10 个 commit
    python -m lakehouse.refs tag release_2026_12_03    # 在当前 main 打 tag
    python -m lakehouse.refs tag before_fix --at <hash># 在指定 commit 打 tag
    python -m lakehouse.refs rollback main <hash>      # ⚠️ 分支级回退，全表生效
    python -m lakehouse.refs delete tag old_tag

三条硬规矩（都是踩出来的）：

  ① **回滚前先打 tag**。指针一移，原位置只剩 hash，而 hash 读不了（引用名必须字母开头），
     想再回到「回滚前的线上状态」就只能靠 pre_rollback_* 这个 tag。
  ② **回滚是分支级的**。它不是「撤一批数据」，是「把整个世界拉回那一刻」。
     只想撤一张表，正确做法是写一批补偿数据，不是回退。
  ③ **hash 是全局的**。一个 commit 描述的是整个湖仓，不是「我那批数据」。
     要按批追溯，仍以 ingest_batch_id 为准，hash 只是「那一刻」的坐标。
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone

from lakehouse.catalog import (
    DEFAULT_REF,
    NessieError,
    assign_branch,
    commit_log,
    create_tag,
    current_commit,
    delete_ref,
    list_refs,
)


def cmd_list(_: argparse.Namespace) -> int:
    refs = list_refs()
    head = current_commit(DEFAULT_REF)
    print(f"Nessie 引用（{len(refs)} 个），{DEFAULT_REF} 当前 = {head[:16]}…\n")
    for r in sorted(refs, key=lambda x: (x["type"], x["name"])):
        mark = "  ←" if r["name"] == DEFAULT_REF else ""
        print(f"  [{r['type']:6}] {r['name']:32} {r['hash'][:16]}…{mark}")
    if len(refs) == 1:
        print("\n  只有 main：说明还没打任何 tag。想能回看某一点，先 `make tag NAME=...`。")
    return 0


def cmd_log(args: argparse.Namespace) -> int:
    entries = commit_log(args.ref, args.n)
    print(f"{args.ref} 最近 {len(entries)} 个 commit（新 → 旧）\n")
    for e in entries:
        when = (e["time"] or "")[:19].replace("T", " ")
        print(f"  {e['hash'][:12]}  {when}  {e['message'][:62]}")
    print("\n  注意 message：Nessie 记的是 `Update ICEBERG_TABLE raw.doc_asset` 这种格式，")
    print("  不带批次号（snapshot_properties 不会传过去）。按批归因要靠 run_evidence 的时间戳对齐。")
    return 0


def cmd_tag(args: argparse.Namespace) -> int:
    if getattr(args, "name", None) == "":
        args.name = f"tag_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    at = args.at or current_commit(args.ref)
    got = create_tag(args.name, at=at)
    print(f"tag {args.name} → {got[:16]}…（at {args.ref}，该 tag 只读、不可变）")
    print("回读方式：load_table(..., ref='%s')" % args.name)
    return 0


def cmd_rollback(args: argparse.Namespace) -> int:
    cur = current_commit(args.branch)
    if args.to in ("parent", "~1"):
        log = commit_log(args.branch, 2)
        if len(log) < 2 or not log[0]["parent"]:
            print("[FATAL] 拿不到父提交（历史只有一条？）")
            return 4
        target = log[0]["parent"]
    else:
        target = args.to

    print(f"回退分支 {args.branch}：{cur[:16]}… → {target[:16]}…")
    print("\n⚠️  这一步的影响面（务必读完）：")
    print("   · 是**分支级**操作：该分支上的所有表一起回到那一刻")
    print("   · 是**写历史**：commit log 里会多一条，审计时看得出来，不是悄悄回滚")
    print("   · 回退后原位置只剩 hash，读不回来 —— 除非先打过 tag")

    if not args.yes:
        guard = f"pre_rollback_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
        print(f"\n建议先执行：python -m lakehouse.refs tag {guard}")
        print("（或者重跑本命令加 -y，它就替你打这个 tag）")
        return 1

    guard = f"pre_rollback_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    create_tag(guard, at=cur)
    print(f"\n已打保护 tag：{guard} → {cur[:16]}…")
    assign_branch(args.branch, target, expected_hash=cur)
    print(f"完成：{args.branch} 现在指向 {target[:16]}…")
    print(f"回退前的状态可用 ref='{guard}' 读回来。")
    return 0


def cmd_delete(args: argparse.Namespace) -> int:
    delete_ref(args.name, kind=args.kind)
    print(f"已删除 {args.kind} {args.name}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m lakehouse.refs", description="Nessie 引用操作")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("list", help="列出所有引用").set_defaults(func=cmd_list)

    lg = sub.add_parser("log", help="看 commit log")
    lg.add_argument("--ref", default=DEFAULT_REF)
    lg.add_argument("-n", type=int, default=10)
    lg.set_defaults(func=cmd_log)

    tg = sub.add_parser("tag", help="打 tag（建议：回滚前、发版时、想回看某点时）")
    tg.add_argument("name", nargs="?", default="")
    tg.add_argument("--at", default=None, help="目标 commit hash；默认取 ref 当前")
    tg.add_argument("--ref", default=DEFAULT_REF)
    tg.set_defaults(func=cmd_tag)

    rb = sub.add_parser("rollback", help="⚠️ 分支级回退（全表生效）")
    rb.add_argument("branch")
    rb.add_argument("to", help="目标 commit hash，或 parent / ~1 表示上一个提交")
    rb.add_argument("-y", "--yes", action="store_true", help="确认执行（会先自动打 pre_rollback tag）")
    rb.set_defaults(func=cmd_rollback)

    dl = sub.add_parser("delete", help="删引用")
    dl.add_argument("kind", choices=["branch", "tag"])
    dl.add_argument("name")
    dl.set_defaults(func=cmd_delete)
    return p


def main(argv: list[str]) -> int:
    args = build_parser().parse_args(argv[1:])
    try:
        return args.func(args)
    except NessieError as e:
        print(f"[FATAL] {e}")
        return 3


if __name__ == "__main__":
    sys.exit(main(sys.argv))
