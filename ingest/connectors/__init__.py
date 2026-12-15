"""接入连接器包。

这里**故意不 import 具体连接器**：`ingest.registry` 只需要类型常量，
而具体连接器会带 s3fs / DB 驱动等重依赖。分发入口在 `ingest.fetch`。
"""
