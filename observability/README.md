# 可观测性可选栈（ADR 0015）

不随默认 `make up` 启动；按需启停：

```bash
# 1. 起业务栈与 API（API 需让 Prometheus 容器可达，Linux 下建议绑 0.0.0.0）
cd data-platform/infra
make up STACK=test
cd ..
CONTEXTA_API_HOST=0.0.0.0 python -m serve.api

# 2. 另开终端起观测栈（首次需拉镜像；离线环境可先在能联网的机器拉好/导镜像）
#    核心档：Prometheus + Grafana（本地/小规模够用）
make -C infra obs-up-core STACK=test
#    完整档：核心 + Alertmanager + Tempo + OTel Collector
make -C infra obs-up STACK=test

# 停止
make -C infra obs-down-core STACK=test   # 只停核心两件
make -C infra obs-down STACK=test        # 停完整档
```

两档区别：

| 档位 | 服务 | 适合场景 |
| --- | --- | --- |
| `obs-up-core` | Prometheus + Grafana | 本地开发、小规模：看指标与看板；告警用现有 Dagster failure webhook 兜底 |
| `obs-up` | 核心 + Alertmanager + Tempo + OTel Collector + Loki/Promtail | 需要告警路由、OTLP trace 与集中日志检索的测试/生产环境 |

| 组件 | 地址 | 作用 |
| --- | --- | --- |
| Prometheus | http://localhost:9090 | 抓取 API `/metrics`、规则评估（30d 保留） |
| Alertmanager | http://localhost:9093 | 按 `owner` 路由：`platform` / `data-ops` |
| Tempo | http://localhost:3200 | OTLP trace 存储（168h block retention） |
| OTel Collector | 4317 (gRPC) / 4318 (HTTP) | 接收 OTLP traces → Tempo |
| Grafana | http://localhost:3001 | 8 张看板；默认首页 `Contexta · Ops Home`，数据作业入口 `Contexta · Data Ops Home`（admin/admin） |
| Loki | http://localhost:3100 | 日志存储（Promtail 从 Docker socket 采集容器日志） |
| Promtail | — | Docker → Loki 日志采集 |

- Prometheus 抓取目标：`host.docker.internal:8000/metrics`（容器到宿主 API；如改了 API 端口需同步改
  `observability/prometheus/prometheus.yml`）。
- 告警规则见 `prometheus/alerts.yml`，每条必须带 `owner` / `severity` / `runbook`；runbook 位于
  `docs/runbooks/{platform,data-ops}/`。
- 启用 OTLP trace 导出需安装可选依赖：`pip install -r infra/requirements-observability.txt`，并设置
  `CONTEXTA_OTEL_EXPORT=otlp`、`CONTEXTA_OTEL_ENDPOINT=http://127.0.0.1:4318`。
- 日志带 `trace_id` / `otel_trace_id`；Grafana Logs 看板与 Loki 派生字段可将 `otel_trace_id` 直接跳到 Tempo trace。
- 配置校验：`make -C infra obs-check STACK=test`（compose config + promtool + 配置单测）。
- 本地/CI 没有 Prometheus/Grafana 时：`/metrics`、`CONTEXTA_OTEL_EXPORT=file|console` 与
  `CONTEXTA_TRACE_LOG` 仍可独立工作；观测组件不可用不影响业务请求。

## 角色首页

- **Platform Ops Home**（默认首页）：`Contexta · Ops Home` —— 平台健康/指标采集/索引配对/活跃告警/部署/评测
  状态卡 + 观测看板/工具 + 组件 UI（Swagger/Dagster/Trino/MinIO/Nessie）+ 平台 runbooks。
- **Data Ops Home**：`Contexta · Data Ops Home`（Ops Home 顶部链接可跳转）—— 接入新鲜度/失败、契约违规、
  run evidence 新鲜度、索引/配对、评测与坏例、Dagster/Trino/Logs/表清单/sources/数据作业 runbooks。
- 组件 UI 仍各自独立，不做功能合并；入口 URL 按本地默认端口编写，生产请放在认证反代/VPN 后并改成实际域名。

## 访问控制

- 观测端口默认只绑定 `127.0.0.1`（Prometheus 9090 / Grafana 3001 / Alertmanager 9093 /
  Tempo 3200 / Loki 3100 / OTLP 4317-4318），不暴露到局域网；
- 生产环境需要远程访问时，放在带认证/VPN 的反向代理后面，不要把 Grafana/MinIO/Nessie/Trino/Dagster UI 直接暴露公网；
- Grafana 管理员口令与 Alertmanager webhook URL 属于环境配置，部署时替换默认值。
