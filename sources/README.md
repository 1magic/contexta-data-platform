# 源注册表

一个源 = `sources/<source_id>.yaml`。`ingest.registry` **只读顶层 `*.yaml`**；
`examples/` 下的文件不会加载（那是给人看的模板）。

## 结构

```yaml
source_id: biz_events          # 必须等于文件名
contract: ticket_event@1.0.0   # name@version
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
    select event_id, ticket_id, event_type, tenant_id, priority,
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

- 一行 = 一条 `ticket_event`；`event_id` 由 gate 按业务键重算，不采信库里的列。
- `%(since)s` 由连接器按 `ops.ingest_state` 的水位传入。
- 只读角色、批式拉取；不做 CDC（见 ROADMAP §4）。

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
