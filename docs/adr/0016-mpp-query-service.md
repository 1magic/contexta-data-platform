# ADR 0016：MPP 查询服务

## 背景

Contexta 已经有 Iceberg/Trino/SQLMesh 作为数据仓库，但上层消费方（data-agent、BI、Jupyter、报表）还没有一个稳定的只读查询入口。让消费方直连 Trino 会带来几个问题：

1. 鉴权、审计、限流散落在各消费方
2. Trino 连接信息/端口变更会传导到所有消费方
3. 无法做统一的查询限额、超时、缓存和成本治理
4. 消费方很难拿到表级目录、血缘等元数据

## 决策

平台提供统一的 **MPP 查询服务**（Massively Parallel Processing Query Service），作为 Trino/SQLMesh 与上层消费方之间的稳定 read-only API 边界。

## 技术选型

| 组件 | 选型 | 理由 |
|---|---|---|
| API 框架 | FastAPI | 与现有 `serve/api.py` 同栈，复用中间件和可观测 |
| 查询引擎 | Trino | 现有湖仓计算引擎，MPP 能力已有 |
| 元数据/状态/审计 | PostgreSQL (`ops.query_job`, `ops.query_audit_log`) | 与发布账本、指标、业务台账同库，统一事务与备份 |
| 大数据结果存储 | S3/MinIO (`s3://<bucket>/query-results/`) | 复用现有对象存储，避免把大结果塞进 PG |
| S3 客户端 | s3fs | 与 ingest 复用同一套 S3 抽象 |
| Trino 客户端 | `trino-python-client` | 已有依赖，同步 DBAPI 足够 |
| 安全模型 | 代码层 read-only（只允许 SELECT / WITH）+ PG 角色最小权限 | 先软件限制，再由 Trino read-only 用户兜底 |

## 架构

```
消费方 (data-agent / BI / Jupyter)
        │
        ▼
POST /queries
GET  /queries/{id}
GET  /queries/{id}/results
GET  /catalog/tables
GET  /catalog/tables/{schema}/{table}
        │
        ▼
┌─────────────────────────────────┐
│       Contexta Query Service    │
│  - SQL 校验（只读）              │
│  - 限额/超时/最大行数            │
│  - 异步执行 + 状态跟踪           │
│  - 审计日志                      │
└──────────────┬──────────────────┘
               │
       ┌───────┴───────┐
       ▼               ▼
    Trino        PostgreSQL (状态)
       │               ▲
       ▼               │
   Iceberg            S3 (大结果)
```

## 接口设计

### 提交查询

```http
POST /queries
Content-Type: application/json

{
  "sql": "SELECT source_id, COUNT(*) FROM silver.record GROUP BY source_id LIMIT 100",
  "timeout": 60,
  "max_rows": 10000
}
```

返回 202 Accepted，响应体带 `Location: /queries/{query_id}`。

### 查询状态

```http
GET /queries/{query_id}
```

返回状态、`submitted_at`、`started_at`、`finished_at`、`row_count`、结果存储位置。

### 获取结果

```http
GET /queries/{query_id}/results
```

返回 `{"columns": [...], "rows": [...], "row_count": 100}`。结果较大时从 S3 拉回。

### 目录

```http
GET /catalog/tables?schema=silver
GET /catalog/tables/silver/record
```

返回 Trino `information_schema` 中的表清单、字段、样例数据。

## 数据模型

### `ops.query_job`

```sql
CREATE TABLE IF NOT EXISTS ops.query_job (
    query_id   text PRIMARY KEY,        -- qry_<uuid>
    sql        text NOT NULL,
    status     text NOT NULL DEFAULT 'submitted',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    row_count  bigint,
    result_size_bytes bigint,
    result_key text,                      -- s3 key，空表示存在 PG
    error_message text,
    trace_id   text,
    user_id    text,
    client_ip  text,
    timeout_seconds int NOT NULL DEFAULT 60,
    max_rows   int NOT NULL DEFAULT 10000
);
```

### `ops.query_audit_log`

```sql
CREATE TABLE IF NOT EXISTS ops.query_audit_log (
    audit_id bigserial PRIMARY KEY,
    query_id text NOT NULL REFERENCES ops.query_job(query_id) ON DELETE CASCADE,
    event_at timestamptz NOT NULL DEFAULT now(),
    event_type text NOT NULL,
    details jsonb
);
```

## 安全

- **只读**：服务在代码层拒绝任何非 SELECT/WITH 的 SQL，并过滤 `INSERT/UPDATE/DELETE/DROP/ALTER/CREATE/MERGE/TRUNCATE/GRANT/REVOKE/COPY` 等关键字
- **限额**：单次查询最大行数、超时时间、结果大小上限
- **最小权限**：使用专用 PG 角色 `contexta_query`，只能读写 `ops.query_job`/`ops.query_audit_log`，对 `ops/gov/idx` 只读，不可见 `mig`
- **审计**：每条查询记录 SQL、提交人、时间、行数、结果大小
- **网络**：生产环境将查询服务放在认证反代/VPN 之后

## 结果存储

- 小结果（默认 ≤ 1 MB）：直接以 JSON 形式存在 `ops.query_job.result_jsonb`（通过 `result_key IS NULL` 区分）
- 大结果：序列化为 JSON/Parquet 写入 S3 `s3://<bucket>/query-results/{query_id}.json`，`result_key` 记录路径

当前 MVP 只实现 JSON；Parquet 化作为后续优化。

## 后续演进

- 语义层（Semantic Layer）：在目录之上暴露 metrics/dimensions，避免 agent 直接拼 SQL
- 缓存：对 deterministic SQL 做结果缓存
- 真正的异步 Worker：当前用 FastAPI BackgroundTask，未来可替换为 Celery/Arq + Redis
- 取消查询：真正向 Trino 发送 cancel 请求
- 列级/行级权限：按用户身份做字段脱敏和过滤

## 影响

- data-agent 不再直连 Trino，只调用 `/queries` 和 `/catalog` 即可
- BI/Jupyter 等消费方可获得统一的查询入口和审计
- 平台获得查询成本/性能/安全治理能力

## 状态

已落地 MVP：表结构、`serve/query_service.py`、路由接入 `serve/api.py`、单元测试。
