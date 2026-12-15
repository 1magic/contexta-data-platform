"""data-model 的接入侧代码。

    registry.py  源注册表（sources/*.yaml → SourceSpec）
    fetch.py     ① 取清单：只取元数据 + 自己算 sha256
    gate.py      ② 过契约：jsonschema 校验，坏的进 gov.contract_violation
    land.py      ③ 落湖仓：一批一次 append + 立刻取 commit hash 打 tag
    db.py        ④ 的证据面：ops.run_evidence / ops.ingest_state / gov.contract_violation
    run.py       编排：fetch → gate → land → record

分工只有一句：**写 Iceberg 的只有 land.py，写 PG 的只有 db.py**。
别的地方想碰数据，先想想是不是该走这里。
"""
