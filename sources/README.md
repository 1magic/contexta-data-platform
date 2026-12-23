# 源注册表

一个源 = `sources/<source_id>.yaml`。`ingest.registry` **只读顶层 `*.yaml`**；
`examples/` 下的文件不会加载（那是给人看的模板）。

## 结构

```yaml
source_id: biz_events          # 必须等于文件名
contract: record_event@1.0.0   # name@version
serving: true                  # 必填，没有默认值：这个源要不要进生产检索
connector:                     # 连接方式（见下）
  ...
defaults:                      # 可选：源级缺省策略
  pii: low
  owner: support-platform@contexta
```

`owner` 必须在源侧逐个声明：没有归属的资产，出事没人认领。

## 连接器

### s3

```yaml
connector:
  type: s3
  bucket: contexta-landing
  prefix: seed_s3_apac/
```

凭据默认走湖仓的 `S3_ENDPOINT / S3_ACCESS_KEY / S3_SECRET_KEY`。
要接另一个 S3 账号时加 `credential_ref`（见下）。

### postgres / mysql（业务库）

```yaml
connector:
  type: postgres            # 或 mysql
  credential_ref: biz_pg
  query: |
    select event_id, record_id, event_type, tenant_id, priority,
           payload, occurred_at, updated_at
      from support.events
     where updated_at > %(since)s
     order by updated_at
  fields:
    id: event_id            # 必填：幂等键
    updated_at: updated_at  # 必填：游标列（源侧修改时间，不是业务时间）
  body_column: ""           # 可选：整条事件 JSON 在某一列时填列名
  content_type: application/json
```

- 一行 = 一条 `record_event`；`event_id` 由 gate 按业务键重算，不采信库里的列。
- `%(since)s` 由连接器按 `ops.ingest_state` 的水位传入。
- 只读角色、批式拉取；不做实时流式（CDC 走下面的 `cdc` 连接器，冷链路微批）。

### cdc（CDC 落地文件，冷链路微批）

```yaml
connector:
  type: cdc
  bucket: ${S3_LANDING_BUCKET:-contexta-landing}
  prefix: _cdc/flex_order/
  format: jsonl
  fields:
    id: id
```

producer 把变更事件写成对象存储上的 JSONL（建议路径 `_cdc/<source_id>/dt=YYYY-MM-DD/part-*.jsonl`，文件名按时间零填充保证字典序），每行一个 JSON 对象：

```json
{"op":"c|u|d|r","change_seq":123,"change_ts":"2026-12-17T01:02:03Z",
 "table":"cm_flex_order","row":{"id":"...", "...": "..."}}
```

- `change_seq`：同源单调递增整数（producer 用 binlog 位点 / LSN 编码），用于排序与幂等。
- `op=d` 是墓碑，`row` 至少带主键。
- 平台用 `python -m ingest.cdc --source <source_id>`（`make mig-flex`）消费：按文件 key 顺序、同批按 `id` 折叠取最大 `change_seq`，落 `raw.<change 表>`（`op`/`change_seq`），游标 token 记在 `ops.ingest_state.cursor_token`。
- 每个落地文件视为原子微批；文件 key 必须全局有序，未处理的文件保持 `key > cursor_token`。

producer 侧配置（`ingest.cdc_producer`，Dagster 日程/手动 `make cdc-produce SRC=<source_id>`）：

```yaml
producer:
  type: mysql_binlog
  credential_ref: cdc_flex     # 需要用环境变量注入的 MySQL 复制账号
  database: platform_boyu_contractmanage  # 可选：DSN 默认库不是目标库时指定
  table: cm_flex_order
  server_id: 2049101           # 复制客户端 id，每个 producer 唯一
```

- 前提：源库 MySQL 5.6+、`log_bin=ON`、`binlog_format=ROW`；账号需 `REPLICATION SLAVE`、`REPLICATION CLIENT`、`SELECT`。
- 首次运行自动做全量快照（`op=r`）并记录 `SHOW MASTER STATUS` 位点；之后按保存的 binlog file/pos 增量读取。
- producer 位点（`log_file` / `log_pos`）存在 PG `ops.cdc_producer_state`，跨宿主机/容器共享；与消费侧的 `ops.ingest_state.cursor_token` 是两层游标。
- 源库 binlog 过期或位点回退时，producer 自动重做全量快照（也可手工 `--snapshot`）。
- 只输出 change 表 schema 里声明的业务列（未声明的 PII 列会被过滤，不进落地文件）。

## 凭据：只写引用名

YAML 里**不出现任何账号密码**。`credential_ref` 是一个名字，真值从环境变量来：

```bash
# 整条 DSN（优先）
CONTEXTA_CRED_BIZ_PG_DSN=postgresql://reader:secret@db:5432/support
CONTEXTA_CRED_BIZ_MYSQL_DSN=mysql://reader:secret@db:3306/support

# 或逐字段
CONTEXTA_CRED_BIZ_PG_HOST=db
CONTEXTA_CRED_BIZ_PG_PORT=5432
CONTEXTA_CRED_BIZ_PG_DATABASE=support
CONTEXTA_CRED_BIZ_PG_USERNAME=reader
CONTEXTA_CRED_BIZ_PG_PASSWORD=secret

# 也可以整块 JSON
CONTEXTA_CRED_BIZ_PG='{"dsn": "postgresql://reader:secret@db:5432/support"}'
```

命名规则：`CONTEXTA_CRED_` + 引用名（大写、非字母数字转下划线）+ `_` + 字段。
`biz_pg` → `CONTEXTA_CRED_BIZ_PG_*`。

解析实现在 `ingest/credentials.py`；注册表会拒绝任何直接写在 YAML 里的
`password / secret / token / access_key` 之类的键。
