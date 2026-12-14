"""命令行跑一次编排链：raw → bronze →（silver）。等价于 UI 里点 Materialize。

用法：
    python orchestration/run.py --source seed_s3_apac
    python orchestration/run.py --source seed_verify --ignore-cursor
    python orchestration/run.py --source seed_ticket_apac --batch-id batch_20261203T0730Z
    python orchestration/run.py --flex        # flex 业务线：镜像 → Spark 当前态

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
from dagster import DagsterInstance, FilesystemIOManager, materialize  # noqa: E402


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description="跑一次 raw → bronze → silver 编排链")
    ap.add_argument("--source", default="seed_s3_apac", help="源 id（见 data-model/sources/*.yaml）")
    ap.add_argument("--flex", action="store_true", help="跑 flex 业务线（镜像 → Spark 当前态）")
    ap.add_argument("--batch-id", default="", help="留空则按当前分钟生成，格式由契约钉死")
    ap.add_argument("--ignore-cursor", action="store_true", help="忽略游标全量重扫（验证幂等时用）")
    ap.add_argument("--inject-failure", default="", help="仅验证用：让某个阶段人为失败")
    args = ap.parse_args(argv)

    if args.flex:
        assets = orc.FLEX_ASSETS
        run_config = {}
        print(f"flex 业务线 → {len(assets)} 个 asset：{[a.key.to_user_string() for a in assets]}")
    else:
        try:
            assets = orc.chain_for(args.source)
        except KeyError as e:
            print(f"[FATAL] {e}")
            return 4
        raw_node = orc.raw_asset_name(args.source)
        print(f"源 {args.source} → 链上 {len(assets)} 个 asset：{[a.key.to_user_string() for a in assets]}")
        run_config = {
            "ops": {
                raw_node: {
                    "config": {
                        "batch_id": args.batch_id,
                        "ignore_cursor": args.ignore_cursor,
                        "inject_failure": args.inject_failure,
                    }
                }
            }
        }

    # instance 必须显式传：不传的话 materialize() 自己造一个**临时实例**（临时目录），
    # 跑完就没了 —— 这条命令跑了半年，UI 里一次都看不到。实测才发现：日志里写的是
    # `__ephemeral_asset_job__`，落盘路径在 /var/folders/...。
    # 换成持久实例之后，CLI 的 run 和 UI 的 run 进同一份 run storage（现在是 PG）。
    # `DagsterInstance.get()` 返回的是**进程级单例**，它自己起了后台线程（run 的心跳 / 事件
    # 提交 / telemetry）。单例没 dispose 之前不会退出，脚本跑完就挂在那儿 —— run 在 PG 里
    # 明明已经 success，进程却不结束。所以要 try/finally 兜住，异常路径也照样收摊。
    instance = DagsterInstance.get()
    print(f"run storage：{type(instance.run_storage).__module__}.{type(instance.run_storage).__name__}")

    try:
        result = materialize(
            assets,
            instance=instance,
            resources={"io_manager": FilesystemIOManager()},
            run_config=run_config,
            # 默认 True 会直接抛异常，看不到「哪一步成的、哪一步没跑」。这里要的是完整报告。
            raise_on_error=False,
        )

        print("=" * 62)
        for asset_def in assets:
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
    finally:
        # 先落 run 的收尾事件再关连接，顺序不能反。
        instance.dispose()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
