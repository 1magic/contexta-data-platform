# flex Spark 作业上 k8s（client 模式）

## 目标

flex 仍是**独立 Spark 作业**，不改成 SQLMesh 模型；bronze/silver 的 SQLMesh 模型不动。
执行层新增一个可切换的提交模式：

| 模式 | 提交方式 | driver | executor |
|---|---|---|---|
| `local`（默认） | `python -m mig.<job>` | 调用方进程 | 本地线程（`local[2]`） |
| `k8s` | `spark-submit --master k8s://... --deploy-mode client` | Dagster pod | k8s pod，`dynamicAllocation` 0..N |

本地行为完全不变；只有显式设 `CONTEXTA_SPARK_SUBMIT_MODE=k8s` 才走 Spark on k8s。

## 为什么先 client 模式

- driver 在 Dagster pod，作业的 `--json-out` 仍写本地，asset 读文件的逻辑不用改。
- executor 是 k8s pod，按 `spark.dynamicAllocation` 弹性伸缩；Spark 3.5 用
  `shuffleTracking`，不需要 external shuffle service。
- 代价：driver 不独立成 pod。要 driver 隔离，下一步用 cluster 模式 / Spark Operator，
  并把结果写 S3（本地 `--json-out` 在那种模式下读不到）。

## 前置

1. namespace 与 RBAC：按需改 `infra/k8s/spark-rbac.yaml` 的 namespace，然后
   `kubectl apply -f data-platform/infra/k8s/spark-rbac.yaml`。
2. Dagster pod 使用同一个 ServiceAccount（`contexta-spark`），或把该 Role 绑到它已有的 SA。
3. executor 镜像：`docker build -f data-platform/infra/Dockerfile.spark ...` 后推到集群能拉的 registry。
4. **集群内地址**：`CONTEXTA_CATALOG_URI=http://nessie:19120/iceberg/`、
   `S3_ENDPOINT=http://minio:9000`。不能用 `localhost` / `host.docker.internal`，
   executor pod 里连不到调用方的 localhost。
5. Spark 客户端（Dagster pod）要有 k8s API 权限：in-cluster 用 SA token；
   集群外手工跑用 `KUBECONFIG`。
6. SQLMesh 0.236.x 的 Spark/Iceberg 兼容补丁（`SHOW TABLE EXTENDED` 0 行问题）见
   `data-model/transforms/SPARK_COMPAT.md`；升级 SQLMesh 前按那里的清单验证/移除。

## 配置

全部可选，只有 `CONTEXTA_SPARK_IMAGE` 在 k8s 模式必填：

| 变量 | 默认 | 说明 |
|---|---|---|
| `CONTEXTA_SPARK_SUBMIT_MODE` | `local` | `local` / `k8s` |
| `CONTEXTA_SPARK_IMAGE` | — | executor 镜像（k8s 必填） |
| `CONTEXTA_SPARK_K8S_MASTER` | `k8s://https://kubernetes.default.svc` | API server |
| `CONTEXTA_SPARK_NAMESPACE` | `default` | executor pod 所在 namespace |
| `CONTEXTA_SPARK_SERVICE_ACCOUNT` | `contexta-spark` | driver/executor SA |
| `CONTEXTA_SPARK_IMAGE_PULL_POLICY` | `IfNotPresent` | 拉镜像策略 |
| `CONTEXTA_SPARK_DRIVER_MEMORY` | `2g` | driver JVM 内存 |
| `CONTEXTA_SPARK_DRIVER_HOST` | 自动探测 pod IP | executor 回连 driver 的地址 |
| `CONTEXTA_SPARK_DYNAMIC_ENABLED` | `true` | 关闭后走固定副本 |
| `CONTEXTA_SPARK_DYNAMIC_MIN` | `0` | 最小 executor 数 |
| `CONTEXTA_SPARK_DYNAMIC_MAX` | `8` | 最大 executor 数 |
| `CONTEXTA_SPARK_DYNAMIC_INITIAL` | `1` | 初始 executor 数 |
| `CONTEXTA_SPARK_EXECUTOR_INSTANCES` | `2` | 仅动态分配关闭时使用 |
| `CONTEXTA_SPARK_EXECUTOR_CORES` | `1` | 每个 executor 核数 |
| `CONTEXTA_SPARK_EXECUTOR_MEMORY` | `2g` | executor JVM 内存 |
| `CONTEXTA_SPARK_EXECUTOR_MEMORY_OVERHEAD` | `512m` | executor overhead |

## 运行

```bash
# 本地，行为不变
make -C data-platform/infra mig-flex

# k8s：走 Dagster asset 提交
CONTEXTA_SPARK_SUBMIT_MODE=k8s \
CONTEXTA_SPARK_IMAGE=registry.example.com/contexta/spark:3.5.10 \
make -C data-platform/infra orchestrate-flex
```

也可以把这些写进 `data-platform/infra/.env` 后直接 `make orchestrate-flex`。

## 验证

```bash
cd data-model && ../.venv/bin/pytest tests/test_spark_submit.py -q
kubectl get pods -n contexta -w        # executor pod 随作业出现/消失
make -C data-platform/infra verify-mig-flex   # 仍然是 6083 / 311 的对拍
```

## 限制与下一步

- S3 凭据目前随 Spark conf 下发（和本地一致），会出现在 Spark UI；生产建议用
  IAM/实例角色或自定义 `CredentialsProvider`，不要把 key 写进 YAML。
- client 模式的 driver 在 Dagster pod；cluster 模式 / SparkApplication 需要
  `spark.kubernetes.file.upload.path`（S3）和结果落 S3，属于下一步。
- 本方案只改了 flex 的提交路径；`mig.clean_doc_asset` / `clean_record_activity`
  仍走原来的本地子进程，后续可复用同一个 `mig.submit`。
