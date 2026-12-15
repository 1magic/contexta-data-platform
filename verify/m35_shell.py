"""DoD：当前视图不得指向空壳物理表；未引用的空壳基线必须是 0。

判据和清理逻辑都在 `serve.tablegc`，这里只做断言，不删除任何东西。

为什么不能只断言「空壳数 = 0」：
  · 历史 fingerprint 留下的空壳是**可枚举的债**，清理后应为 0；
  · 真正的事故是**视图指向空壳**（生产读到 0 行、退出码全绿）；
  · 所以这里分开报：`view_shells` 必须为空，`candidates`（未引用空壳）
    用 `SHELL_MAX` 控制（默认 0，清理后应为 0）。

退出码：
  0  通过
  3  连不上 Trino / 湖仓
  4  断言失败（视图指向空壳，或未引用空壳超过 SHELL_MAX）
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
CTX = PLATFORM.parent
DATA_MODEL = CTX / "data-model"
for _p in (str(PLATFORM), str(DATA_MODEL)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from serve import tablegc  # noqa: E402

EXIT_OK = 0
EXIT_UNREACHABLE = 3
EXIT_ASSERT = 4


def main() -> int:
    # 判别力自检：纯函数级的反例，证明 is_shell 不是恒真/恒假。
    assert tablegc.is_shell(0, 0)
    assert not tablegc.is_shell(1, 0)
    assert not tablegc.is_shell(0, 1)

    try:
        out = tablegc.plan()
    except tablegc.TableGcUnreachable as e:
        print(f"[连不上] {e}")
        return EXIT_UNREACHABLE
    except tablegc.TableGcRefused as e:
        print(f"[拒绝] {e.reason}：{e.detail}")
        return EXIT_ASSERT

    shell_max = int(os.environ.get("SHELL_MAX", "0"))
    errors: list[str] = []
    if out["view_shells"]:
        errors.append(f"{len(out['view_shells'])} 个视图指向空壳物理表")
    if len(out["candidates"]) > shell_max:
        errors.append(
            f"未引用的空壳 {len(out['candidates'])} 张，超过 SHELL_MAX={shell_max}"
        )

    print(
        f"物理表 {out['physical_tables']} 张，逻辑视图 {out['logical_views']} 个，"
        f"空壳 {out['empty_shells']} 张（未引用 {len(out['candidates'])}）"
    )
    for x in out["view_shells"]:
        print(f"  ✗ 视图指向空壳：{x['view']} -> {x['schema']}.{x['table']}")
    for x in out["candidates"][:20]:
        print(f"  · 未引用空壳：{x['schema']}.{x['table']}")
    if len(out["candidates"]) > 20:
        print(f"  … 还有 {len(out['candidates']) - 20} 张；用 make tablegc 看全量")

    if errors:
        print("\n[FAIL] " + "；".join(errors))
        print("提示：先 make tablegc 看计划，再 APPLY=1 清理；不要删被视图引用的表。")
        return EXIT_ASSERT

    print("\n[PASS] 视图未指向空壳，未引用空壳基线为 0")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
