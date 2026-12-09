"""跑一整套回归，跑完把生产状态退回去。

## 为什么需要「套件级」的退回，而不是每个脚本各退各的

`make verify` 里有好几项会**真的写数据** —— `verify-ingest` 真接入、`verify-schedule`
真跑一次 `ingest_all`。它们的链尾都是索引重建，于是：

    Nessie main 前进 → ready 换批 → 发布指针落后 → 上一份评测报告变 stale

结果是**跑完回归必须重新发版**，而发版要重跑一次真评测（1:45、90 次真实调用）。
这笔账每天付好几次，而它买不到任何信息：那些数据是测试的产物。

第一版只让 `m10` 自己退回，然后全套一跑就发现不够 —— `verify-ingest` 排在它前面，
等 m10 记录起点时，数据**早就前进过了**。按脚本逐个去堵，结局是永远漏一个：
你没法靠读代码确定「还有谁写了库」。

所以把契约提到套件这一层：**进来什么样，出去什么样。** 一条规则，一个地方。

## 为什么用 `guard` 子命令包住 make，而不是 snapshot / restore 两条命令

两条命令要跨进程传状态（临时文件），而且**失败路径上 restore 会被 make 的
`exit 2` 跳过** —— 恰恰是最需要退回去的时候不退。`guard` 在同一进程里
`try/finally`，命令怎么死都能退。

## 它不管什么

  · 单个 `make verify-xxx` 不在它的保护范围内。单跑某一项之后状态变了是**预期**的
    —— 你在调试，退不退由你决定（`make svc-rollback` 随时可用）。
  · 它不判断「这次回归该不该退」。`ingest` 真的产生了新数据也照退：那些数据
    的用途是证明管线能跑通，不是喂给生产。
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
for _p in (str(PLATFORM), str(CTX / "data-model")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import _state  # noqa: E402


def main(argv: list[str]) -> int:
    if not argv or argv[0] != "guard":
        print("用法：_suite.py guard -- <命令> [参数...]")
        return 2

    rest = argv[1:]
    if rest and rest[0] == "--":
        rest = rest[1:]
    if not rest:
        print("用法：_suite.py guard -- <命令> [参数...]")
        return 2

    before = _state.snapshot()
    print(f"[suite] 起点：main={before['commit'][:12]} ready={before['ready']}")

    rc = 0
    ok = False  # 先给个值：`restore` 自己抛异常时，下面那行不能变成 NameError
    try:
        rc = subprocess.call(rest)
    finally:
        ok, detail = _state.restore(before)
        if ok:
            print(f"\n[suite] 已退回跑之前：{detail}")
            print("[suite] 于是「跑完回归」不再逼你重新发版 —— "
                  "上一份评测报告仍然作数")
        else:
            print(f"\n[suite] ⚠ 退回失败：{detail}")
            print("[suite]   手工修：`make svc-rollback ROLLBACK=\"to <跑之前的 release>\"`")

    return rc if ok else (rc or 6)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
