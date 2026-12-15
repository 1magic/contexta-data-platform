"""解析层：对象字节 → 归一化文本 → bronze.doc_text。

分工一句话：`extract.py` 是纯函数（可单点验证），`run.py` 负责 IO 与写入。
表定义在 `lakehouse/parsed_tables.py`，切片在 SQLMesh（`sqlmesh/models/silver/`）。
"""
