"""命令行跑一次编排链：raw → bronze →（silver）。等价于 UI 里点 Materialize。

用法：
    python orchestration/run.py --source seed_s3_apac
    python orchestration/run.py --source seed_verify --ignore-cursor
    python orchestration/run.py --source seed_ticket_apac --batch-id batch_20261203T0730Z

`--source` 现在**真的决定跑哪个 asset**（`raw_seed_s3_apac` 这个节点），
不是塞进一个配置项里。所以这里的 run_config 键是资产名 —— 换源就换节点，
这也是「UI 里能看出哪个源跑过」的实现方式。

为什么不直接 `dagster asset materialize`：实测那个命令在本机要跑两分钟以上才结束，
而且输出被缓冲，看着像卡死（同样的链路走 Python API 只要几十秒）。
它慢在每次都要走完整的 CLI 启动 + instance 初始化，而一次性执行不需要这些。
常驻的 UI 仍然用 `dagster dev`（make dagster），启动慢一点无所谓。

**注意这里没有另写一套逻辑**：调的是 definitions.py 里同一份 asset 定义、同一个 io_manager。
DoD 脚本走的也是这条。三条路径行为一致，「本地跑通了、CI 里挂了」这种事才不会发生。
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import definitions as orc  # noqa: E402
from dagster import FilesystemIOManager, materialize  # noqa: E402


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description="跑一次 raw → bronze → silver 编排链")
    ap.add_argument("--source", default="seed_s3_apac", help="源 id（见 data-model/sources/*.yaml）")
    ap.add_argument("--batch-id", default="", help="留空则按当前分钟生成，格式由契约钉死")
    ap.add_argument("--ignore-cursor", action="store_true", help="忽略游标全量重扫（验证幂等时用）")
    ap.add_argument("--inject-failure", default="", help="仅验证用：让某个阶段人为失败")
    args = ap.parse_args(argv)

    try:
        chain = orc.chain_for(args.source)
    except KeyError as e:
        print(f"[FATAL] {e}")
        return 4

    raw_node = orc.raw_asset_name(args.source)
    print(f"源 {args.source} → 链上 {len(chain)} 个 asset：{[a.key.to_user_string() for a in chain]}")

    result = materialize(
        chain,
        resources={"io_manager": FilesystemIOManager()},
        run_config={
            "ops": {
                raw_node: {
                    "config": {
                        "batch_id": args.batch_id,
                        "ignore_cursor": args.ignore_cursor,
                        "inject_failure": args.inject_failure,
                    }
                }
            }
        },
        # 默认 True 会直接抛异常，看不到「哪一步成的、哪一步没跑」。这里要的是完整报告。
        raise_on_error=False,
    )

    print("=" * 62)
    for asset_def in chain:
        node = asset_def.key.to_user_string()
        mats = result.asset_materializations_for_node(node)
        if not mats:
            print(f"  {node:22} 未执行")
            continue
        md = {k: v.value for k, v in mats[-1].metadata.items() if k != "path"}
        print(f"  {node:22} {md}")

    print("=" * 62)
    if not result.success:
        print("编排链失败 —— 下游没有被执行，原因见上面的日志")
        return 5
    print("编排链完成")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
