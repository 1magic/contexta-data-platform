SHELL := /bin/bash

# ── 路径推导 ────────────────────────────────────────────────────────────
# 本文件住在 data-platform/infra/，用自身位置往上推三层，不依赖调用时的 pwd：
#   INFRA    = data-platform/infra        （compose / 迁移 / 依赖清单都在这层）
#   PLATFORM = data-platform              （仓根）
#   CTX      = 工作区根                    （.venv 在这，两个仓共用同一个解释器）
# 用 MAKEFILE_LIST 而不是 CURDIR，是因为 make -C 和 make -f 都会让 CURDIR 变，而它不会。
INFRA    := $(patsubst %/,%,$(dir $(abspath $(lastword $(MAKEFILE_LIST)))))
PLATFORM := $(abspath $(INFRA)/..)
CTX      := $(abspath $(PLATFORM)/..)

# data-model 是**另一个仓**。它出现在路径里是「编排」，不是「依赖」：
# 两个仓的代码互不 import，也没有共享配置文件；只有这份 Makefile 需要同时看见两边，
# 才能一条命令跑完端到端。单独 checkout data-platform 时，data-model 相关目标不可用
# （其余目标全部正常）。真到要分开的那天，把这个变量指到别处即可。
DATA_MODEL ?= $(CTX)/data-model

PY       := $(CTX)/.venv/bin/python
SQLMESH_BIN := $(CTX)/.venv/bin/sqlmesh
# 带 Spark/Iceberg 兼容补丁的 CLI；上游修好后 apply() 自动 no-op。
# 补丁与移除条件见 data-platform/runtime/sqlmesh/sqlmesh_spark_compat.py。
SQLMESH  := $(PY) $(PLATFORM)/runtime/sqlmesh/sqlmesh_patched.py
DAGSTER  := $(CTX)/.venv/bin/dagster
DAGSTER_DAEMON := $(CTX)/.venv/bin/dagster-daemon
DAGSTER_WEB := $(CTX)/.venv/bin/dagster-webserver
RUNTIME_SQLMESH := $(PLATFORM)/.dagster/sqlmesh-project
TRANSFORMS := $(RUNTIME_SQLMESH)
ORCHESTRATION := $(PLATFORM)/orchestration
# 本地运行态（compute log / 旧 SQLite 残留），配置本体在 orchestration/dagster.yaml
DAGSTER_HOME := $(PLATFORM)/.dagster
COMPOSE  := $(INFRA)/docker-compose.yml
REQ      := $(INFRA)/requirements-dev.txt

# ── 双栈：STACK=prod（默认）| test ──────────────────────────────────────
# 同一份代码、同一份 SQLMesh 项目，跑在两套互不相干的栈上。
#
# 为什么环境名不跟着改（两边都叫 `prod`）：SQLMesh 的模型名 / 网关名 / dialect 会写进
# snapshot 的 metadata，按环境改它们 = 每次切栈都是一次 breaking change。而两套栈各有
# 独立的 PG（state 库）和独立的 Nessie（warehouse），环境名相同不会串台 ——
# 串台只会来自「共用一个 state 库」，那是靠 .env.test 的 PG_PORT 隔离的。
#
# 只参数化三类东西：**连接**（SQLMESH__*）、**env 文件**、**compose 项目名/端口**。
STACK ?= prod
ifeq ($(filter $(STACK),prod test),)
$(error STACK 只能是 prod 或 test，现在是 '$(STACK)'（例：make up STACK=test）)
endif
# deploy 只允许生产栈；在解析期拒绝，避免顺手生成 test 栈的 env 文件。
ifneq ($(filter deploy,$(MAKECMDGOALS)),)
ifneq ($(STACK),prod)
$(error deploy 只允许 STACK=prod（现在是 '$(STACK)'）)
endif
endif
STACK_ENV_FILE := $(if $(filter test,$(STACK)),.env.test,.env)
ENV_FILE       := $(INFRA)/$(STACK_ENV_FILE)
# data-model 自己的 env（另一份文件：两仓不共享配置，只靠 Makefile 看见两边）。
# 缺了它时 data-model 会退到代码里的默认值 = localhost:19120，也就是**生产**，
# 所以测试栈必须要有；生产栈没有它也等价于默认值，行为不变。
STACK_PREREQS  := $(ENV_FILE)

.DEFAULT_GOAL := help

help:            ## 打印可用命令
	@echo "Contexta · 起步三步（在 data-platform/infra 下运行，或 make -C data-platform/infra <目标>）"
	@echo "  1) make env     建 python 环境（一次）"
	@echo "  2) make up      起 postgres / minio / nessie / trino"
	@echo "  3) make probe   验 Trino × Nessie 能不能建 view"
	@echo ""
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed 's/:.*## /\t— /' | sed 's/^/  /'

where:           ## 打印推导出来的路径（路径类问题先看这个）
	@echo "INFRA      = $(INFRA)"
	@echo "PLATFORM   = $(PLATFORM)"
	@echo "CTX        = $(CTX)"
	@printf 'DATA_MODEL = %s %s\n' "$(DATA_MODEL)" \
		"$$([ -d '$(DATA_MODEL)' ] && echo '(存在)' || echo '(不存在 —— 这个仓没 checkout)')"
	@printf 'PY         = %s %s\n' "$(PY)" \
		"$$([ -x '$(PY)' ] && echo '(就绪)' || echo '(缺，先 make env)')"

env:             ## 建 .venv 并装两侧依赖（.venv 在工作区根，两个仓共用）
	@test -d $(CTX)/.venv || python3 -m venv $(CTX)/.venv
	@$(CTX)/.venv/bin/pip -q install -U pip
	@$(CTX)/.venv/bin/pip -q install -r $(REQ)
	@echo ".venv 就绪：$(CTX)/.venv"

stack:           ## 看当前栈会把命令发到哪个地址（STACK=prod|test 切换）
	@echo "STACK        = $(STACK)"
	@printf 'ENV_FILE     = %s %s\n' "$(ENV_FILE)" \
		"$$([ -f '$(ENV_FILE)' ] && echo '(存在)' || echo '(缺 —— make up 会从 $(STACK_ENV_FILE).example 生成)')"
	@if [ -f '$(ENV_FILE)' ]; then _f='$(ENV_FILE)'; else _f='$(INFRA)/$(STACK_ENV_FILE).example'; echo "  （暂无 $(STACK_ENV_FILE)，下面按模板 $(STACK_ENV_FILE).example 显示）"; fi; \
		set -a; . "$$_f"; set +a; \
		printf '  compose项目 = %s\n' "$${COMPOSE_PROJECT_NAME:-contexta}"; \
		printf '  trino       = localhost:%s\n' "$${TRINO_PORT:-8080}"; \
		printf '  postgres    = localhost:%s\n' "$${PG_PORT:-5432}"; \
		printf '  nessie      = localhost:%s\n' "$${NESSIE_PORT:-19120}"; \
		printf '  minio       = localhost:%s (console %s)\n' "$${MINIO_PORT:-9000}" "$${MINIO_CONSOLE_PORT:-9001}"; \
		printf '  桶          = %s\n' "$${S3_BUCKET:-contexta}"

$(ENV_FILE):
	@cp $(INFRA)/$(STACK_ENV_FILE).example $@ && echo "已生成 infra/$(STACK_ENV_FILE)（STACK=$(STACK)）"

up: $(STACK_PREREQS)  ## 起四个地基容器 + 常驻 daemon（首次会构建镜像）；STACK=test 起测试栈
	docker compose -f $(COMPOSE) --env-file $(ENV_FILE) up -d
	@echo ""
	@echo "栈 $(STACK)：等 trino 起来大约 30–60 秒，用 make health STACK=$(STACK) 看"

ps:              ## 看容器状态
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) ps

health:          ## 四项连通性检查
	@echo "[1/4] 容器状态"
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) ps --format 'table {{.Name}}\t{{.Status}}'
	@echo ""
	@echo "[2/4] Nessie /api/v1/config"
	@set -a; [ -f $(ENV_FILE) ] && . $(ENV_FILE); set +a; \
		curl -sf http://localhost:$${NESSIE_PORT:-19120}/api/v1/config >/dev/null \
		&& echo "  OK (localhost:$${NESSIE_PORT:-19120})" || echo "  FAIL（nessie 没起来）"
	@echo "[3/4] MinIO 桶"
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) run --rm --entrypoint sh minio-init -c \
		"mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null && mc ls local" 2>/dev/null || echo "  FAIL"
	@echo "[4/4] Trino SELECT 1"
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) exec -T trino trino --execute 'SELECT 1' 2>&1 | tail -1

OBS_COMPOSE := $(PLATFORM)/observability/compose.yml
OBS_CORE_SERVICES := prometheus grafana
OBS_TRACE_SERVICES := otel-collector tempo
OBS_LOG_SERVICES := loki promtail
OBS_SERVICES := $(OBS_CORE_SERVICES) alertmanager $(OBS_TRACE_SERVICES) $(OBS_LOG_SERVICES)
obs-up-core: $(STACK_PREREQS)  ## 起核心观测栈（Prometheus + Grafana；轻量本地）
	@$(WITH_ENV) docker compose -f $(COMPOSE) -f $(OBS_COMPOSE) --env-file $(ENV_FILE) up -d $(OBS_CORE_SERVICES)
	@echo "Prometheus http://localhost:9090  Grafana http://localhost:3001"

obs-up: $(STACK_PREREQS)  ## 起完整观测栈（核心 + Alertmanager + Tempo/Collector + Loki/Promtail）
	@$(WITH_ENV) docker compose -f $(COMPOSE) -f $(OBS_COMPOSE) --env-file $(ENV_FILE) up -d $(OBS_SERVICES)
	@echo "Prometheus http://localhost:9090  Grafana http://localhost:3001  Alertmanager http://localhost:9093  Tempo http://localhost:3200"

obs-down: $(STACK_PREREQS)  ## 停完整观测栈
	@$(WITH_ENV) docker compose -f $(COMPOSE) -f $(OBS_COMPOSE) --env-file $(ENV_FILE) stop $(OBS_SERVICES)

obs-down-core: $(STACK_PREREQS)  ## 停核心观测栈（Prometheus + Grafana）
	@$(WITH_ENV) docker compose -f $(COMPOSE) -f $(OBS_COMPOSE) --env-file $(ENV_FILE) stop $(OBS_CORE_SERVICES)

obs-check:	$(STACK_PREREQS)  ## 校验观测栈配置（compose + promtool + 单测）
	@$(WITH_ENV) docker compose -f $(COMPOSE) -f $(OBS_COMPOSE) --env-file $(ENV_FILE) config -q
	@docker run --rm --entrypoint /bin/promtool -v "$(PLATFORM)/observability/prometheus:/etc/prometheus:ro" prom/prometheus:v3.0.1 check config /etc/prometheus/prometheus.yml
	@docker run --rm --entrypoint /bin/promtool -v "$(PLATFORM)/observability/prometheus:/etc/prometheus:ro" -w /etc/prometheus prom/prometheus:v3.0.1 test rules /etc/prometheus/alerts_test.yml
	@$(PY) -m pytest -q $(PLATFORM)/tests/test_observability_config.py

probe:           ## P0 探针：CREATE SCHEMA / TABLE / VIEW / 读回
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/probe_catalog.py

# Spark 网关的 Iceberg runtime jar。宿主机 CLI 和 dagster-daemon 容器**共用这一份**
# （容器里只读挂到 /spark-cache，见 docker-compose.yml），所以版本只有一个来源。
#
# 为什么不用 `spark.jars.packages` 让 Spark 自己去 Maven 下：那要在每次起会话时联网解析依赖，
# 而且下到 Ivy 缓存里的东西不受这里管 —— 离线 / 镜像源出问题时排查成本高得离谱。
# 这里一次性下到固定位置，跑不起来就是文件不在，一句话能定位。
#
# 版本互相咬死：jar 名字里的 `3.5_2.12` 对应 pyspark 的 Spark 3.5 + Scala 2.12
# （requirements-dev.txt 里钉了 pyspark 3.5.x）。改这里要连着改那个。
ICEBERG_VERSION  := 1.7.1
SPARK_SCALA      := 3.5_2.12
SPARK_CACHE_DIR  := $(HOME)/.cache/contexta-spark
SPARK_JAR_BASE   := https://repo1.maven.org/maven2/org/apache/iceberg
SPARK_JARS       := $(SPARK_CACHE_DIR)/jars/iceberg-spark-runtime-$(SPARK_SCALA)-$(ICEBERG_VERSION).jar \
                    $(SPARK_CACHE_DIR)/jars/iceberg-aws-bundle-$(ICEBERG_VERSION).jar

spark-setup:     ## Spark 作业的一次性准备：下 Iceberg jar + 写宿主机 hosts 覆盖（幂等）
	@mkdir -p $(SPARK_CACHE_DIR)/jars
	@curl -fL --retry 3 -o $(SPARK_CACHE_DIR)/jars/iceberg-spark-runtime-$(SPARK_SCALA)-$(ICEBERG_VERSION).jar \
		$(SPARK_JAR_BASE)/iceberg-spark-runtime-$(SPARK_SCALA)/$(ICEBERG_VERSION)/iceberg-spark-runtime-$(SPARK_SCALA)-$(ICEBERG_VERSION).jar
	@curl -fL --retry 3 -o $(SPARK_CACHE_DIR)/jars/iceberg-aws-bundle-$(ICEBERG_VERSION).jar \
		$(SPARK_JAR_BASE)/iceberg-aws-bundle/$(ICEBERG_VERSION)/iceberg-aws-bundle-$(ICEBERG_VERSION).jar
	@printf '127.0.0.1 localhost\n127.0.0.1 minio\n127.0.0.1 host.docker.internal\n' > $(SPARK_CACHE_DIR)/hosts
	@echo "jar 就绪：$(SPARK_JARS)"
	@echo "hosts 就绪：$(SPARK_CACHE_DIR)/hosts（minio / host.docker.internal → 127.0.0.1，只给宿主机用）"

# 探针为什么是**两个环境都要跑**，不是跑一个就算：宿主机和容器是两套网络
# （宿主机得靠 hosts 文件把 minio 指到 127.0.0.1，容器里 minio 是真主机名），
# 一边全绿另一边全红是这套环境最可能的失败形态。只看一边永远发现不了。
verify-spark:    ## DoD：Spark 运行时五段（java/pyspark、jar、catalog、真读表、真写表）WHERE=container 走容器
ifeq ($(WHERE),container)
	@set -a; [ -f $(ENV_FILE) ] && . $(ENV_FILE); set +a; \
		docker compose -f $(COMPOSE) --env-file $(ENV_FILE) exec -T dagster-daemon \
		python /ctx/data-platform/verify/probe_spark.py \
		--jars /spark-cache/jars/iceberg-spark-runtime-$(SPARK_SCALA)-$(ICEBERG_VERSION).jar,/spark-cache/jars/iceberg-aws-bundle-$(ICEBERG_VERSION).jar \
		--nessie http://host.docker.internal:$${NESSIE_PORT:-19120}/iceberg/ \
		--s3 http://minio:9000
else
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/probe_spark.py
endif

test:            ## 跑契约测试（1 正 N 反）
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(PY) -m pytest $(PLATFORM)/tests -q

WITH_ENV = if [ "$(STACK)" = test ] && [ ! -f "$(ENV_FILE)" ]; then \
             echo "[FATAL] STACK=test 但 $(ENV_FILE) 不存在 —— 先 make up STACK=test。" >&2; \
             echo "        不自动兜底的原因：缺文件的下一步就是连到 localhost:8080/5432，也就是生产。" >&2; \
             exit 78; fi; \
           set -a; [ -f $(ENV_FILE) ] && . $(ENV_FILE); set +a; \
           export CONTEXTA_ENV_FILE="$(ENV_FILE)"; \
           export JAVA_TOOL_OPTIONS="-Djdk.net.hosts.file=$(SPARK_CACHE_DIR)/hosts $${JAVA_TOOL_OPTIONS:-}"; \
           export CONTEXTA_CATALOG_URI="$${CONTEXTA_CATALOG_URI:-http://localhost:$${NESSIE_PORT:-19120}/iceberg/}"; \
           export CONTEXTA_WAREHOUSE="$${CONTEXTA_WAREHOUSE:-s3://$${S3_BUCKET:-contexta}/warehouse}"; \
           export S3_ENDPOINT="$${S3_ENDPOINT:-http://localhost:$${MINIO_PORT:-9000}}"; \
           export TRINO_HOST="$${TRINO_HOST:-localhost}"; \
           export TRINO_PORT="$${TRINO_PORT:-8080}"; \
           export CONTEXTA_TRINO_HOST="$${CONTEXTA_TRINO_HOST:-$${TRINO_HOST}}"; \
           export CONTEXTA_TRINO_PORT="$${CONTEXTA_TRINO_PORT:-$${TRINO_PORT}}"; \
           export CONTEXTA_TRINO_CATALOG="$${CONTEXTA_TRINO_CATALOG:-iceberg}"; \
           export DAGSTER_PG_PORT="$${PG_PORT:-5432}";

# 模型/数据命令用的连接环境：从平台 .env 派生模型侧变量名（ADR 0014：不再有 data-model/.env）。
# 业务库/湖仓命令以受限角色（MODEL_DB_USER）运行；SQLMesh state 仍走 SQLMESH_DB_*。
WITH_MODEL_ENV = if [ "$(STACK)" = test ] && [ ! -f "$(ENV_FILE)" ]; then \
                   echo "[FATAL] STACK=test 但 $(ENV_FILE) 不存在 —— 先 make up STACK=test。" >&2; \
                   echo "        不自动兜底：缺文件的下一步就是连到 localhost:8080/5432，也就是生产。" >&2; \
                   exit 78; fi; \
                 set -a; [ -f $(ENV_FILE) ] && . $(ENV_FILE); set +a; \
                 export CONTEXTA_ENV_FILE="$(ENV_FILE)"; \
                 export PG_HOST="$${PG_HOST:-localhost}"; \
                 export PG_PORT="$${PG_PORT:-5432}"; \
                 export PG_USER="$${MODEL_DB_USER:-contexta_model}"; \
                 export PG_PASSWORD="$${MODEL_DB_PASSWORD:-contexta_model_dev}"; \
                 export PG_DATABASE="$${PG_DATABASE:-contexta}"; \
                 export CONTEXTA_CATALOG_URI="$${CONTEXTA_CATALOG_URI:-http://localhost:$${NESSIE_PORT:-19120}/iceberg/}"; \
                 export CONTEXTA_WAREHOUSE="$${CONTEXTA_WAREHOUSE:-s3://$${S3_BUCKET:-contexta}/warehouse}"; \
                 export S3_ENDPOINT="$${S3_ENDPOINT:-http://localhost:$${MINIO_PORT:-9000}}"; \
                 export S3_REGION="$${S3_REGION:-us-east-1}"; \
                 export TRINO_HOST="$${TRINO_HOST:-localhost}"; \
                 export TRINO_PORT="$${TRINO_PORT:-8080}"; \
                 export CONTEXTA_TRINO_HOST="$${CONTEXTA_TRINO_HOST:-$${TRINO_HOST}}"; \
                 export CONTEXTA_TRINO_PORT="$${CONTEXTA_TRINO_PORT:-$${TRINO_PORT}}"; \
                 export CONTEXTA_TRINO_CATALOG="$${CONTEXTA_TRINO_CATALOG:-iceberg}"; \
                 export JAVA_TOOL_OPTIONS="-Djdk.net.hosts.file=$(SPARK_CACHE_DIR)/hosts $${JAVA_TOOL_OPTIONS:-}";
# JAVA_TOOL_OPTIONS 那一行是**只给宿主机**的补丁，别搬进 compose。
# 宿主机解析不到 `minio`（Nessie 下发的 s3.endpoint 是容器内主机名），要把它指到 127.0.0.1；
# 容器里 minio 是真主机名，指到 127.0.0.1 反而错。宿主机侧的 Spark 作业也吃这个变量。
# 为什么是 JAVA_TOOL_OPTIONS 而不是 spark 的某个选项：pyspark 的 gateway 是
# `bin/spark-submit` 起的子 JVM，环境变量会一路继承下去，一个变量管住所有 JVM。
# 上面那一行不是装饰。SQLMesh 认的变量名是「SQLMESH__ + 配置路径」（双下划线分隔），
# 所以 .env 里的 SQLMESH_DB_PASSWORD 不桥接过去的话**根本不会生效** ——
# 改了 .env、pg-init 把库里的密码改了、SQLMesh 还在用 config.yaml 里的开发默认值，
# 表现是登录失败（还算好的）或者你以为换过密码其实没换（更坏）。这就是「改壳不改芯」。
# 注意结尾必须是 `... || true;` 而不是 `:` —— WITH_ENV 后面直接跟命令，
# 以 `:` 结尾会变成 `: /path/to/python ...`，`:` 吞掉参数，命令压根不会跑。

## ── 夹具模式（2026-12-09）─────────────────────────────────────────────
## 评测和门禁默认 **replay**：只读夹具，零 API 调用、零网络。
##   make eval              回放（缺夹具直接报错，不静默真调）
##   make eval RECORD=1     真调用并把缺的补齐（已有夹具复用，REFRESH=1 才覆盖）
##   make eval REAL=1       真调用，不读不写（临时查「模型今天怎么答」用）
##
## 为什么默认 replay 而不是 live：`make eval` 一次是 41 次编码 + 49 次 LLM 调用，
## 而改一行门禁逻辑也要付一遍这个成本 —— 其中绝大部分调用**不可能有不同结果**。
## 默认花钱等于「每次测试都付费」，而缺夹具的报错会明确告诉你怎么补。
FIXTURE_MODE := $(if $(RECORD),record,$(if $(REAL),live,replay))

migrate: $(ENV_FILE)  ## PG 侧迁移（只有 data-platform 能跑 DDL）
	@$(WITH_ENV) $(PY) $(INFRA)/migrate.py

migrate-status: $(ENV_FILE)  ## 看迁移状态，不执行
	@$(WITH_ENV) $(PY) $(INFRA)/migrate.py --status

migrate-digest:  ## 打迁移文件的模板哈希（checksum 口径：渲染前；不连库）
	@$(PY) $(INFRA)/migrate.py --digest

raw: $(STACK_PREREQS)  ## 建 raw 表（平台，幂等）
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m lakehouse.raw_tables ensure

raw-list:        ## 打出 raw 表定义（纯静态，不连任何东西）
	@cd $(PLATFORM) && $(PY) -m lakehouse.raw_tables list

verify-pg: $(ENV_FILE)   ## DoD：结构在 + 迁移幂等 + 权限边界
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m1_pg_state.py

verify-raw:      ## DoD：raw 层结构对/写得进/锚点是(ref,hash)/Trino 读得到
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m1_raw_tables.py

seed: $(STACK_PREREQS)  ## 造 20 份假文档进 landing 桶（2 份故意坏的）
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m seeds.make_seed --source $${SRC:-seed_s3_apac}

seed-corpus: $(STACK_PREREQS)  ## 上传 seeds/corpus/ 的真实运维文档（make seed-corpus [ONLY=09]）
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m seeds.make_seed --source $(or $(SRC),seed_s3_apac) \
		--corpus $(if $(ONLY),--only $(ONLY),)

ingest: $(STACK_PREREQS)  ## 跑一次接入：make ingest SRC=seed_s3_apac [BATCH=batch_...] [FULL=1]
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m ingest.run --source $(or $(SRC),seed_s3_apac) \
		$(if $(BATCH),--batch-id $(BATCH),) $(if $(FULL),--ignore-cursor,)

sources:         ## 列出注册表里的源（纯 YAML，不连任何东西）
	@cd $(PLATFORM) && $(PY) -m ingest.registry list

verify-ingest:   ## DoD：接入作业六条（门禁/幂等/锚点/提交式推进/失败可见/跨引擎）
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m2_ingest.py

env-check: $(STACK_PREREQS)  ## 校验栈/环境/地址组合（k8s 模式禁止 localhost）
	@set -e; \
	echo "STACK=$(STACK)  SQLMESH_ENV=$(or $(SQLMESH_ENV),prod)"; \
	case "$(or $(SQLMESH_ENV),prod)" in prod|dev) ;; *) echo "[FATAL] SQLMESH_ENV 只能是 prod 或 dev" >&2; exit 2;; esac; \
	set -a; . $(ENV_FILE); set +a; \
	if [ "$(STACK)" = test ]; then \
	  [ "$${PG_PORT:-5432}" != "5432" ] || { echo "[FATAL] STACK=test 的 PG_PORT 不能是 5432" >&2; exit 2; }; \
	  [ "$${NESSIE_PORT:-19120}" != "19120" ] || { echo "[FATAL] STACK=test 的 NESSIE_PORT 不能是 19120" >&2; exit 2; }; \
	  [ "$${TRINO_PORT:-8080}" != "8080" ] || { echo "[FATAL] STACK=test 的 TRINO_PORT 不能是 8080" >&2; exit 2; }; \
	  [ "$${MINIO_PORT:-9000}" != "9000" ] || { echo "[FATAL] STACK=test 的 MINIO_PORT 不能是 9000" >&2; exit 2; }; \
	fi; \
	case "$${CONTEXTA_SPARK_MASTER:-}" in \
	  k8s://*) \
	    [ -n "$${CONTEXTA_SPARK_IMAGE:-}" ] || { echo "[FATAL] k8s 模式必须设 CONTEXTA_SPARK_IMAGE" >&2; exit 2; }; \
	    case "$${CONTEXTA_CATALOG_URI:-}" in *localhost*|*host.docker.internal*) echo "[FATAL] k8s 模式 CONTEXTA_CATALOG_URI 不能用 localhost/host.docker.internal" >&2; exit 2;; esac; \
	    case "$${S3_ENDPOINT:-}" in *localhost*|*host.docker.internal*) echo "[FATAL] k8s 模式 S3_ENDPOINT 不能用 localhost/host.docker.internal" >&2; exit 2;; esac; \
	    ;; \
	esac; \
	echo "env-check OK"

compose-sqlmesh:  ## 把模型包合成到运行时 SQLMesh 工程（ADR 0014）
	@cd $(PLATFORM) && $(PY) -m cli model compose --repo $(DATA_MODEL) --out $(RUNTIME_SQLMESH) >/dev/null

plan: compose-sqlmesh $(STACK_PREREQS)  ## SQLMesh 只出计划不落库：看它打算做什么
	@test -x $(SQLMESH_BIN) || (echo "先 make env"; exit 1)
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --log-file-dir /tmp/sqlmesh-logs plan prod --no-prompts --skip-backfill

## 在 **dev 环境**试跑：视图落 `<schema>__dev`，prod 读者（`silver.doc_chunk`）看不见它。
## 用来验「这段 SQL 语义对不对」，两个栈都能用，效果一样。
##
## ⚠️ dev 环境**不要** `--restate-model`：dev 和 prod 在同一个栈内共享物理表
## （fingerprint 相同就复用），restate 会真的重写那张物理表，生产视图跟着变。
## restate 只属于 prod 环境（`make transform` / `make parse`）。
plan-dev: compose-sqlmesh $(STACK_PREREQS)  ## 在 dev 环境试跑（不落 prod 视图、不 apply）：改完 SQL 先看这个
	@case " $(EXTRA) " in *"--restate-model"*) echo "[FATAL] dev 与 prod 共享物理表，plan-dev 禁止 --restate-model" >&2; exit 2;; esac
	@test -x $(SQLMESH_BIN) || (echo "先 make env"; exit 1)
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --log-file-dir /tmp/sqlmesh-logs plan dev --no-prompts --skip-backfill $(EXTRA)

transform: compose-sqlmesh $(STACK_PREREQS)  ## 重算 bronze（FULL 模型 + 外部表变了必须显式触发）；会连带重算下游
	@test -x $(SQLMESH_BIN) || (echo "先 make env"; exit 1)
	@# 第 1 步：应用模型定义变更（改过 .sql 才需要，没改就是一句 No changes）
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --log-file-dir /tmp/sqlmesh-logs plan prod --auto-apply --no-prompts
	@# 第 2 步：强制重算。EXTERNAL 表的内容变化 SQLMesh 看不见，只能显式 restate。
	@# 两步缺一不可 —— 实测：带 --restate-model 的 plan **不做模型 diff**，
	@# 所以改完 SQL 直接 restate 会静默沿用旧 snapshot，看起来跑了其实没生效。
	@# 两张表都 restate：这是「手工兜底」入口，不该有「哦忘了它还有一张表」的余地。
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --log-file-dir /tmp/sqlmesh-logs plan prod --auto-apply --no-prompts \
		--restate-model bronze.doc_asset --restate-model bronze.record_event

audit: compose-sqlmesh $(STACK_PREREQS)  ## 跑 SQLMesh audits（prod；GitHub bot 不跑 audits）
	@test -x $(SQLMESH_BIN) || (echo "先 make env"; exit 1)
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --gateway trino audit

verify-audit: compose-sqlmesh    ## DoD：关键模型 audits（同 make audit）
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --gateway trino audit

deploy: $(STACK_PREREQS)  ## 生产发布：plan → schedule-off → transform → schedule-on → verify；DRY=1 只打印
	@set -e; \
	if [ "$(STACK)" != "prod" ]; then echo "[FATAL] deploy 只允许 STACK=prod（现在是 $(STACK)）" >&2; exit 2; fi; \
	if [ -n "$(DRY)" ]; then \
	  echo "DRY=1，将执行："; \
	  echo "  make env-check STACK=$(STACK)"; \
	  echo "  make plan STACK=$(STACK)"; \
	  echo "  make schedule-off STACK=$(STACK)"; \
	  echo "  make transform STACK=$(STACK)"; \
	  echo "  make schedule-on STACK=$(STACK)"; \
	  echo "  make $(or $(VERIFY),verify) STACK=$(STACK)"; \
	  exit 0; \
	fi; \
	if [ "$(YES)" != "1" ]; then \
	  printf '即将发布到 STACK=%s。输入 prod 确认：' "$(STACK)"; \
	  read ans; [ "$$ans" = "prod" ] || { echo "已取消"; exit 1; }; \
	fi; \
	$(MAKE) --no-print-directory env-check STACK=$(STACK); \
	$(MAKE) --no-print-directory plan STACK=$(STACK); \
	$(MAKE) --no-print-directory schedule-off STACK=$(STACK); \
	trap '$(MAKE) --no-print-directory schedule-on STACK=$(STACK) || true' EXIT INT TERM; \
	$(MAKE) --no-print-directory transform STACK=$(STACK); \
	$(MAKE) --no-print-directory schedule-on STACK=$(STACK); \
	trap - EXIT INT TERM; \
	$(MAKE) --no-print-directory $(or $(VERIFY),verify) STACK=$(STACK)

verify-bronze: compose-sqlmesh  ## DoD：薄切下游（平台结构/去重/不重刷 + 模型口径）
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m3_bronze.py
	@$(WITH_MODEL_ENV) CONTEXTA_SQLMESH_PROJECT=$(RUNTIME_SQLMESH) $(PY) $(DATA_MODEL)/tests/model/bronze.py

verify-silver: compose-sqlmesh  ## DoD：silver 当前态（平台结构/upsert/重建 + 模型口径）
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m5_silver.py
	@$(WITH_MODEL_ENV) CONTEXTA_SQLMESH_PROJECT=$(RUNTIME_SQLMESH) $(PY) $(DATA_MODEL)/tests/model/silver.py

verify-flex:	## DoD：flex 当前态（silver）vs raw change 最新态（双向 EXCEPT + 判别力自检）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/flex_order_current.py

verify-cdc:      ## DoD：CDC 冷链路（位点持久化/续读幂等/墓碑/PII 过滤/过期重快照/权限边界）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/cdc_cold_chain.py

verify-record-activity:	## DoD：silver.record_activity 与 bronze/silver.record_current 一致
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/silver_record_activity.py

verify-shell:    ## DoD：视图不得指向空壳；未引用空壳数应为 0
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m35_shell.py

cdc-produce:     ## CDC producer：MySQL binlog → landing JSONL（make cdc-produce SRC=flex_order）
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m ingest.cdc_producer --source $(or $(SRC),flex_order) $(if $(SNAPSHOT),--snapshot,)

mig-flex: compose-sqlmesh  ## flex 业务线：MySQL binlog → landing JSONL → raw change 表 → SQLMesh Spark gateway 当前态
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m ingest.cdc_producer --source flex_order
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m ingest.cdc_producer --source flex_order_renew
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m ingest.cdc --source flex_order
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m ingest.cdc --source flex_order_renew
	@# 第 1 步：把新模型加进 prod state（首次/模型定义变更时）。
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --log-file-dir /tmp/sqlmesh-logs plan prod --auto-apply --no-prompts
	@# 第 2 步：EXTERNAL 内容变化 SQLMesh 看不见，显式 restate flex 两张表。
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) --log-file-dir /tmp/sqlmesh-logs plan prod --auto-apply --no-prompts \
		--restate-model silver.flex_order_current --restate-model silver.flex_order_renew_current

parse: compose-sqlmesh $(STACK_PREREQS)  ## 解析正文并重切：字节 → bronze.doc_text → silver.doc_chunk
	@test -x $(SQLMESH_BIN) || (echo "先 make env"; exit 1)
	@# 第 1 步：解析（按内容指纹幂等，没有新文档时就是 0 行）
	@# 用 WITH_MODEL_ENV：parse/run.py 读的是 CONTEXTA_TRINO_* 和 CONTEXTA_CATALOG_URI，
	@# 都不在平台侧的 .env 里。套错了就是「测试栈的解析往生产 Trino 写」。
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m parse.run
	@# 第 2 步：重切。**必须显式 restate** —— bronze.doc_text 是 EXTERNAL 表，
	@# SQLMesh 看不见它的内容变化，不 restate 就一直停在旧切法上（和 raw → bronze 同一个问题）。
	@$(WITH_ENV) cd $(TRANSFORMS) && $(SQLMESH) plan prod --auto-apply --no-prompts \
		--restate-model silver.doc_chunk

verify-parse: compose-sqlmesh  ## DoD：解析与切片（平台解析/端到端 + 模型切片断言）
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m9_parse_chunk.py
	@$(WITH_MODEL_ENV) CONTEXTA_SQLMESH_PROJECT=$(RUNTIME_SQLMESH) $(PY) $(DATA_MODEL)/tests/model/chunk.py

verify-anchor: compose-sqlmesh  ## DoD：证据锚点（双向覆盖 / resolved 有判别力 / locator 结构受控 / 跨实现取证）
	@$(WITH_MODEL_ENV) CONTEXTA_SQLMESH_PROJECT=$(RUNTIME_SQLMESH) $(PY) $(DATA_MODEL)/tests/model/evidence_anchor.py

index: $(STACK_PREREQS)  ## 建两路索引：silver.doc_chunk → idx.chunk_lexical + idx.chunk_embedding（语料没变就空转）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.lexical_index

index-force: $(STACK_PREREQS)  ## 强制重建索引（改了抽取/规范化逻辑 / 换了编码器之后用）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.lexical_index --force

index-stats:     ## 看索引批次账：哪批 ready、从哪版数据建的、多少块、用的哪个编码器
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.lexical_index --stats

index-keep:      ## 看有没有残留的索引备份表（m17 崩在清空和放回之间时会有）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.index_keep status

index-restore:   ## 把 idx.keep_* 备份放回真表并清理（只有 m17 没走完时才需要）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.index_keep restore

verify-index:    ## DoD：词法索引（opclass 对 / 中文查得到 / 代码查得准 / 可重建 / 与数据配对）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m13_lexical_index.py

api:             ## 起 API 服务（默认 127.0.0.1:8000；PORT=xxxx 换端口）
	@$(WITH_ENV) cd $(PLATFORM) && CONTEXTA_API_PORT=$${PORT:-8000} $(PY) -m serve.api

verify-rag:      ## DoD：RAG 骨架（五字段非空 / 引用可回溯 / 无锚点拒答 / 降级≠拒答 / 幂等只生效一次 / G1 链通）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m14_rag_g1.py

verify-vector:   ## DoD：向量索引（维度/HNSW 参数 / 两路对齐 / 跨进程确定性 / 换模型=新批次 / 1 万条基线）
	@$(WITH_ENV) $(if $(DOD_FULL),SLOW=1,) $(PY) $(PLATFORM)/verify/m15_vector_index.py

verify-hybrid:   ## DoD：RRF 融合（不凭空造 / 两路都中优先 / 噪声门槛 / 顺序无关 / 门槛依据）
	@$(WITH_ENV) $(if $(DOD_FULL),EVAL=1,) $(PY) $(PLATFORM)/verify/m16_hybrid_rrf.py

verify-rebuild:  ## DoD：索引可重建（真清空 idx.* 再重灌，检索结果必须逐条一致 —— B14）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m17_rebuild_index.py

verify-release:  ## DoD：发布控制面（缺评测证据拒发 / 假证据也拒 / 跨仓配对 / 改指针不重启即生效）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m18_release_control.py

verify-eval:     ## DoD：评测 runner（三态判分 / 未标注不进分母 / 引用对得上 / 拒答能区分 / 落库可引用）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m19_eval_runner.py

verify-ledger:   ## DoD：请求台账 + 坏例回捞（快照带得住 / 回放真在比 / 捞取幂等 / 指标分母说得清）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m20_chat_log.py

verify-gate:     ## DoD：回归门（坏配置 ≠ 门禁没过 / 没法比是第三种状态 / 阴跌要拦 / 阈值真在起作用）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m21_eval_gate.py

verify-trace:    ## DoD：埋点（三段 span 结构 / 父子关系 / trace_id 全链路 / 降级≠ERROR / 无 SDK 退化）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m22_trace_spans.py

verify-labelkit: ## DoD：标注辅助（fill 是文本手术不吞注释 / 拒写不存在锚点 / 同文副本整组）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m23_labelkit.py

verify-retire:   ## DoD：退役清单（退役真的不进索引 / 可撤销 / 只扫测试源 / 理由必填）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m24_retire.py

verify-observability:  ## DoD：可观测性基础（/metrics / 业务 gauge / 日志脱敏 / 告警路由）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m36_observability.py

verify-fixture:  ## DoD：夹具层（回放缺了要响 / record 复用不覆盖 / 键跟着输入变 / 后缀只在报告口径）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m32_fixture.py

verify-rollback: ## DoD：还原（两个读者一起动 / 三件套 / 单门改会被抓到 / 拒绝不留半成品）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m25_rollback.py

verify-release-state: ## DoD：发布态自洽（自称的版本真的存在 / 链条闭合 / 悬空会被抓到 / 复原不多做）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m27_release_state.py

verify-checklist: ## DoD：上线清单两层分离（判定层是纯函数 / 每个分支都构造得出来 / 取数失败≠通过）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m28_checklist.py

verify-recycle:  ## DoD：索引批次回收（plan 只读 / 删干净 / 账留痕 / 没有可回目标时整批不删）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m26_recycle.py

verify-refgc:    ## DoD：引用回收（分类是纯函数 / keep 按源分组 / 证据挡住 / 真删只删计划里的）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m29_refgc.py

verify-split:    ## DoD：dev/holdout 切分与融合调优（切分声明式 / holdout 不许调参 / 门槛作用域 / 单路能拒答）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m30_split_tune.py

## 生成侧判定的**机制**，不验「判得准不准」（那个只能实测，数在 serve/judge.py 和 gate 里）。
## 一次 API 都不调：用假 provider 验「判定 false → 拒答」「判定挂了 → 放行」「没判定能力 ≠ 判过了」。
verify-judge:	## DoD：生成侧判定机制（默认关不变 / 灰区判据 / 无能力不冒充 / 预算 / fail-open / 不带引用拒答）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m31_judge.py

verify-query:	## DoD：MPP 查询服务（提交 SQL / 异步结果 / 目录接口 / DDL 拒绝）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m37_query_service.py

## 融合参数调优：**只在 dev 上搜**，holdout 在代码层拒绝带参数运行。
## 不进 make verify —— 它跑 90 组、几分钟，且结论要看人读，不是红绿灯。
tune:            ## 调融合参数：make tune [GRID=quick|full]
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.tune --grid $(or $(GRID),quick)

## 评测切分：make eval-split SPLIT=dev|holdout|full
eval-split:      ## 按切分跑评测：make eval-split SPLIT=dev [MODE=hybrid]
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.evaluate \
		--split $(or $(SPLIT),dev) --mode $(or $(MODE),hybrid) --compare

## 服务回滚三件套（指针 + 索引批次 + 数据版本）
## 名字里带 svc- 是有原因的：本文件下面还有一个 `rollback`，指向 data-model 的
## **分支级**回退（make rollback HASH=…）。两个都叫 rollback 时，Make 只警告一句
## "overriding commands for target 'rollback'"，然后**静默地**只保留后一个 ——
## 于是 `make rollback ROLLBACK=list` 跑的是分支回退的用法检查，报「用法：…HASH=…」，
## 看起来像参数写错了。同名目标是 Make 里少数几个「合并冲突」没人报错的地方。
svc-rollback:    ## 服务回滚：ROLLBACK=check|list|history|to <id>|align-data|restore|writers（窗口体检：谁可能在写）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.rollback $(or $(ROLLBACK),check)

## 数据文件校验：manifest 声明的每个 parquet 都在桶里、大小都对
## 单独一个入口，是因为它不只服务于回滚 —— 将来接存储治理（Nessie GC）时，
## 「这次清理有没有删错」要靠它回答。退出码分三种：0 通过 / 1 数据坏了 / 2 探针没电。
data-files:      ## 数据文件校验：逐个 HEAD manifest 声明的 parquet（JSON=1 看全结构）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.datafiles $(if $(JSON),--json,) \
		$(if $(ENDPOINT),--endpoint $(ENDPOINT),)

## 索引批次回收：plan 只读，apply 才删
recycle:         ## 回收索引批次：make recycle RECYCLE=plan|apply [KEEP=1] [BEFORE=2026-12-07T07:00]
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.recycle $(or $(RECYCLE),plan) \
		--keep $(or $(KEEP),1) $(if $(BEFORE),--before $(BEFORE),)

## 引用回收（tag）：plan 只读，apply 才删，audit 只看欠账
## 默认 safe 档只删「没人指着」的 —— 2026-12-08 实测是 0 个，因为 689 个锚点
## 全被证据链指着。这不是坏事，是**欠账被看见了**：`TIER=aged` 才动它们。
refgc:           ## 引用回收：make refgc REFGC=plan|apply|audit [KEEP=20] [BEFORE=...] [TIER=safe|aged]
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.refgc $(or $(REFGC),plan) \
		--keep $(or $(KEEP),20) --tier $(or $(TIER),safe) \
		$(if $(BEFORE),--before $(BEFORE),) $(if $(ALL),--all,)

tablegc:         ## 空壳物理表清理：默认只读；APPLY=1 才删
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.tablegc $(if $(APPLY),--apply,)

## ── 告警通道自检（手动，不进 make verify）──────────────────────────────
## 这条不进回归是有原因的：DoD 验的是「代码会发」（它自己起接收端，验完拆掉），
## 而这条验的是「**你这台机器上填的那串地址**能发」—— 它依赖一个外部地址，
## 进了回归就等于让 CI 依赖别人的服务在线。两者互补，不互相替代。
alert-test:      ## 告警通道自检：真发一条假告警。没配=退 2，发失败=退 1，发出去了=退 0
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m orchestration.alerts test

## ── 回归门（手动，不进 make verify）─────────────────────────────────
## 退出码是这台门禁的输出：0 过 / 1 没过 / 3 没法比。
## **3 和 0 必须分开** —— 并进去就等于「没比过也算绿」，而那是这一层最容易犯的错。
gate:            ## 跑回归门：make gate [MODE=hybrid] [K=n 覆盖] [BASELINE=eval_xxx] [JSON=1] [RECORD=1]
	@$(WITH_ENV) cd $(PLATFORM) && CONTEXTA_LLM_MODE=$(FIXTURE_MODE) $(PY) -m serve.eval_gate \
		--mode $(or $(MODE),hybrid) $(if $(K),--top-k $(K),) \
		$(if $(BASELINE),--baseline-id $(BASELINE),) $(if $(JSON),--json,)

## ── 台账 / 坏例（手动，不进 make verify）──────────────────────────────
## 台账是**线上流量**的事，DoD 造的是 verify 流量。两个口径混着看会得出误区结论，
## 所以这几个入口和 verify-ledger 分开：一个验机制，一个看真实发生了什么。

ledger:          ## 看三个新指标：make ledger [ORIGIN=api] [WINDOW=7 days]
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.badcase summary \
		--origin $(or $(ORIGIN),api) --window "$(or $(WINDOW),7 days)"

badcases:        ## 看还没处理的坏例（按严重度倒序）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.badcase open

replay:          ## 回放一次检索：make replay TID=<trace_id>
	@test -n "$(TID)" || (echo "用法：make replay TID=<trace_id>"; exit 1)
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.badcase replay $(TID)

sweep:           ## 按规则扫一遍台账捞坏例：make sweep [ORIGIN=api]
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.badcase sweep $(if $(ORIGIN),--origin $(ORIGIN),)

## 清非 api 来源的台账。**在 verify 之前清，不在之后清** ——
## 跑挂了的那一次的记录要留着给人看，下一次开工前才清掉。
## api 一律拒清（`purge()` 里硬拒）：线上台账是证据，不是缓存。
purge-verify:    ## 清掉 verify 来源的台账（api 拒清）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.badcase purge $(or $(ORIGIN),verify)

## 和 purge-verify 成对：开头清台账，开跑前收探针。
## 放在 verify 的**开头**而不是结尾，是为了让「单独跑一条 DoD」仍然有探针可用
## （m14 问 E-1042、m16 问「重启网关」，它们依赖上一轮造的探针）。
## 放在结尾的话，下一次 `make verify-rag` 会因为「上一轮刚被清干净」而红，
## 而那种红和「检索坏了」长得一模一样。
##
## ── 为什么这里只剩「重建索引」，不再 prune ──────────────────────────────
## 原来它调 `retire prune --keep-batches 3`，而 prune 的作用域是
## `registry.test_sources()`，也就是 `serving: false` 的源 —— 而这批源早已被
## `serving` 白名单**整源**挡在索引外（待办 30）。于是它写的每一条退役记录
## 都是空转的：一块也没挡住，却每轮往表里加几行，2026-12-08 实测堆到 119 条、
## 全部无效（坑 90）。
##
## 退役这个能力没废 —— 它对 `serving: true` 的源里「这一份资产不该在服务里」
## 仍然有效（m24 ③ 用的正是这条路）。废的是「拿它治探针」这个用法：
## 粗的那道闸（serving）已经覆盖了细的那道（retired_asset）的整个作用域。
refresh-index:   ## 回归开头重建索引（不写退役记录：探针隔离已由 serving 闸负责）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.lexical_index

## 保留：手动按批次退探针（默认只扫 serving: false 的源）。进了回归等于空转，见上。
prune-verify:    ## 探针批次只留最新 3 批（不会碰 serving: true 的源）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.retire prune --keep-batches 3 --apply \
		--reason "手动收探针批次：更早的探针没有断言在用"
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.lexical_index

## ── 评测（手动跑，不进 make verify）──────────────────────────────────
## verify-eval 验的是「判分机制对不对」，这里跑的是「这一版到底答得怎么样」。
## 两者会一起变绿：把 runner 写错和把系统改坏，都可能让 verify 过而分数掉 ——
## 所以分数要看这张表，门槛要看 C11（回归门，还没做）。

eval:            ## 跑一遍评测：make eval [GOLDEN=path] [MODE=hybrid] [K=n 覆盖] [PUB=1] [RECORD=1] [REAL=1]
	@$(WITH_ENV) cd $(PLATFORM) && CONTEXTA_LLM_MODE=$(FIXTURE_MODE) $(PY) -m serve.evaluate \
		$(if $(GOLDEN),--golden $(GOLDEN),) \
		--mode $(or $(MODE),hybrid) $(if $(K),--top-k $(K),) \
		$(if $(CMP),--compare,) $(if $(PUB),--publish,)

## ── 标注辅助（人手那半的工具）────────────────────────────────────────
## 它**不产出标注**：锚点必须是人看过原文认定的位置，用检索结果去标「检索该返回什么」
## 等于让被考的人自己出题。工具只负责「别抄错 id」「同文副本别漏填」「别把注释搞丢」。
## check 的退出码 2 = 标注有问题（正常输出），和 gate 的 3 是同一种设计。

label:           ## 列出未标注 case 的候选锚点（不改文件）：make label [CASE=e-001] [K=5]
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.labelkit suggest \
		--k $(or $(K),5) $(if $(CASE),--case $(CASE),)

label-check:     ## 标注体检：锚点在不在当前批次 / 同文副本填全没
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.labelkit check $(if $(JSON),--json,)

label-pick:      ## 写入标注：make label-pick CASE=e-001 ANCHORS=anc_xxx[,anc_yyy]
	@test -n "$(CASE)" -a -n "$(ANCHORS)" || { echo "用法：make label-pick CASE=e-001 ANCHORS=anc_xxx"; exit 2; }
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.labelkit fill \
		--case $(CASE) --anchors $(ANCHORS) $(if $(NOEXPAND),--no-expand,)

## ── 语料体检与退役（坑 62 / 待办 29）──────────────────────────────────
## 体检的退出码 1 = 有需要人看一眼的事，不是「坏了」。
## retire 只扫 serving: false 的源 —— 自动脚本碰真语料那一天，就是
## 「检索结果少了一份文档而没人知道为什么」的那一天。

corpus-check:    ## 语料体检：谁贡献了多少块 / 同文最多几份 / 退役挡了多少
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.corpus

retire:          ## 预览要退役的同文副本：make retire [KEEP=1]；加 APPLY=1 才写库
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.retire suggest \
		--keep $(or $(KEEP),1) $(if $(APPLY),--apply --reason "$(REASON)",)

retire-list:     ## 看退役清单
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.retire list

retire-undo:     ## 撤销退役：make retire-undo ASSET=doc_xxx（下次 make index 生效）
	@test -n "$(ASSET)" || { echo "用法：make retire-undo ASSET=doc_xxx"; exit 2; }
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.retire undo $(ASSET)

retire-gc:       ## 清空转的退役记录（作用在 serving:false 源上的）；加 APPLY=1 才删
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.retire gc $(if $(APPLY),--apply,)

## ── 发布控制面（手动操作，不进 make verify）────────────────────────────
## 这三个目标故意做得很薄：它们是**人做发布决定**的入口，不是自动化流水线。
## 自动化会在 P3 的 B17 那层长出来，那时它会调用这里同一套函数。

release:         ## 生成 manifest（六组件齐 + 评测证据 + 红线，任一不过就拒绝并说明理由）
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.release make-manifest $(ARGS)

release-current: ## 看服务此刻认为自己在跑哪一版
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.release current

release-switch:  ## 切换/回滚到某一版：make release-switch REL=rel_xxx BY=你的名字
	@test -n "$(REL)" || (echo "用法：make release-switch REL=rel_xxx [BY=名字]"; exit 2)
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.release switch $(REL) --by "$${BY:-$$USER}"

## ── 上线检查清单（C13，手动跑，不进 make verify）──────────────────────
## 不进 make verify 的理由不是「还没写完」，是**它现在必然有 blocked 项**
## （没有标注过的评测集 → release 一定会拒）。一个天天红的 DoD 会教育所有人
## 「红是正常的」，那时它保护的不再是质量，只是习惯。
## 它该在「准备上线」时跑，而不是在「每次改代码」时跑。
##
## 退出码 2 = 有阻断项，不是脚本坏了 —— 所以 make 会打 Error 2，这是它该有的样子。

checklist:       ## 上线检查清单：每项都带判据与证据，三态 ok / warn / blocked
	@$(WITH_ENV) cd $(PLATFORM) && $(PY) -m serve.checklist $(if $(JSON),--json,)

dagster-home:    ## 准备 DAGSTER_HOME：把 dagster.yaml / workspace.yaml 软链进去（幂等，不覆盖本地运行态）
	@mkdir -p $(DAGSTER_HOME)
	@ln -sfn $(ORCHESTRATION)/dagster.yaml $(DAGSTER_HOME)/dagster.yaml
	@ln -sfn $(ORCHESTRATION)/workspace.yaml $(DAGSTER_HOME)/workspace.yaml
	@echo "DAGSTER_HOME=$(DAGSTER_HOME) → $(ORCHESTRATION)/{dagster,workspace}.yaml"

dagster: dagster-home  ## 起 Dagster UI：看 asset 图 / run 历史（默认 http://localhost:3000）
	@test -x $(DAGSTER) || (echo "先 make env"; exit 1)
	@# 故意从 PLATFORM 起、不 cd 进 orchestration：那里放着一份 dagster.yaml，
	@# 从那儿起 Dagster 会警告「当前目录里的 dagster.yaml 不会被使用」——
	@# 配置其实生效了（DAGSTER_HOME 里是指向同一份文件的软链），但那行警告足够把人带沟里。
	@$(WITH_ENV) cd $(PLATFORM) && DAGSTER_HOME=$(DAGSTER_HOME) $(DAGSTER) dev -f orchestration/definitions.py

dagster-ui: dagster-home  ## 起 Dagster UI（仅 webserver；与常驻容器 daemon 搭配，不重复启 daemon）
	@test -x $(DAGSTER_WEB) || (echo "先 make env"; exit 1)
	@$(WITH_ENV) cd $(PLATFORM) && DAGSTER_HOME=$(DAGSTER_HOME) $(DAGSTER_WEB) -h 127.0.0.1 -p 3000 -f orchestration/definitions.py

dagster-daemon: dagster-home  ## 起 dagster-daemon：跑 schedule 与 run 队列（不开 UI，另开一个终端）
	@test -x $(DAGSTER_DAEMON) || (echo "先 make env"; exit 1)
	@# 和 make dagster 的关系是**二选一**，不是叠加：dagster dev 自己就在后台起了一个 daemon，
	@# 再手工起一个，同一个整点会被 tick 两次（两个 daemon 看的是同一份 PG 里的 schedule 状态）。
	@# 需要 UI 就用 make dagster；只想让它按点跑、不占端口，就用这个。
	@$(WITH_ENV) cd $(ORCHESTRATION) && DAGSTER_HOME=$(DAGSTER_HOME) $(DAGSTER_DAEMON) run

daemon-status:   ## 调度活着没：查 PG 里的心跳与 tick，不看进程名
	@$(WITH_ENV) cd $(ORCHESTRATION) && DAGSTER_HOME=$(DAGSTER_HOME) $(PY) daemon_status.py

# 常驻服务：容器化（见 docker-compose.yml 的 dagster-daemon）。
# 为什么不是 launchd：launchd 是 macOS 上更合适的答案，但这台机器的 launchd 域被环境
# 限制了 —— launchctl bootstrap / load / submit 全报 EIO，只有读操作正常。装不上又验不了，
# 就不能算做完。容器这条路能装、能重启、能被 DoD 验，代价是多一份镜像。
DAEMON_SVC := dagster-daemon

daemon-up:       ## 起编排层常驻服务（容器，restart: unless-stopped；改了依赖要 --build）
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) up -d --build $(DAEMON_SVC)

daemon-down:     ## 停掉常驻服务（手动 stop 之后不会被自动拉回来，这是刻意的）
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) stop $(DAEMON_SVC)

daemon-restart:  ## 重启常驻服务（改完 definitions / 配置后用；代码是挂载的，不用重建镜像）
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) restart $(DAEMON_SVC)

daemon-logs:     ## 跟常驻服务的日志
	@docker compose -f $(COMPOSE) --env-file $(ENV_FILE) logs -f --tail=100 $(DAEMON_SVC)

schedule-off:    ## 关掉定时（状态改成 STOPPED，daemon 重新起来也不会跑）
	@$(WITH_ENV) cd $(ORCHESTRATION) && DAGSTER_HOME=$(DAGSTER_HOME) $(DAGSTER) schedule stop ingest_all_hourly

schedule-on:     ## 重新打开定时
	@$(WITH_ENV) cd $(ORCHESTRATION) && DAGSTER_HOME=$(DAGSTER_HOME) $(DAGSTER) schedule start ingest_all_hourly

orchestrate: dagster-home  ## 跑一次编排链（raw → bronze → silver）：make orchestrate [SRC=seed_verify] [FULL=1]
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@# WITH_ENV 必须有：编排层调 SQLMesh 是 subprocess，state 密码从环境继承。
	@# DAGSTER_HOME 里没有 dagster.yaml 的话 Dagster 会静默退回 SQLite run storage，
	@# 所以依赖 dagster-home，而不是靠"我记得那个目录还在"。
	@$(WITH_ENV) DAGSTER_HOME=$(DAGSTER_HOME) $(PY) $(ORCHESTRATION)/run.py \
		--source $(or $(SRC),seed_s3_apac) $(if $(FULL),--ignore-cursor,)

orchestrate-flex: dagster-home  ## 跑一次 flex 业务线（CDC → raw change → Spark 当前态）
	@test -x $(PY) || (echo "先 make env"; exit 1)
	@$(WITH_ENV) DAGSTER_HOME=$(DAGSTER_HOME) $(PY) $(ORCHESTRATION)/run.py --flex

verify-orchestration: $(STACK_PREREQS)  ## DoD：依赖真 / 落库即触发 / 失败不下传 / 空转被拦住 / 传播不重算
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/m4_orchestration.py

verify-multi:    ## DoD：多源（共存不覆盖/水位隔离/缺省按源/跨源同内容不互吃/下游不改 SQL）
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m6_multi_source.py

verify-record:   ## DoD：加一张表（结构/门禁/业务键幂等/bronze 对齐/旧表不动）
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m7_record.py

verify-record-silver: compose-sqlmesh  ## DoD：记录事实表（平台生命周期 fixture + 模型当前态口径）
	@$(WITH_MODEL_ENV) $(PY) $(PLATFORM)/verify/data/m8_record_silver.py
	@$(WITH_MODEL_ENV) CONTEXTA_SQLMESH_PROJECT=$(RUNTIME_SQLMESH) $(PY) $(DATA_MODEL)/tests/model/record_current.py

verify-state:    ## DoD：state 介质（在 PG 的独立库/跨进程记得住/双向权限边界/不混库）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m8_state_backend.py

verify-run-storage:  ## DoD：run storage 在 PG / CLI 的 run 进库 / 本地 SQLite 已退休 / 四向权限
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m9_run_storage.py

verify-schedule: dagster-home  ## DoD：定时真会跑（定义/配置不退化/心跳进 PG/tick 产生 run/asset 集合对/不改坏数据）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m10_schedule.py

verify-isolation:  ## DoD：回归不改变生产状态（数据版本退得回去 / ready 翻得回去 / 收尾一致）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m33_isolation.py

verify-retry-alert:  ## DoD：失败之后会怎样（重试真发生/失败产告警/成功不产/webhook 真发出/通道挂了不炸）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m11_retry_alert.py

verify-daemon:   ## DoD：常驻真常驻（容器在跑/kill 后自己回来/心跳进 PG/容器没退回 SQLite）
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/m12_daemon_persist.py

race-probe:      ## 取证（不是 DoD）：多个 plan 同时跑会怎样；跑在 state 克隆库上，不碰真库
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/race_probe.py

## ── 回归：全量 / 日常两档 ──────────────────────────────────────────────
## 全量三十项里有三笔开销**改了代码也不会变**：等真实 cron tick（m10，最多 180s）、
## 真清空重建索引（m17）、灌 1 万条建 HNSW（m15 ⑨）。日常改代码只需要知道
## 「我碰的那层坏没坏」，所以拆两档：
##   · make verify-quick —— 服务层十几项，分钟级，改完就敲
##   · make verify       —— 全量三十项，含上面三笔慢账，收工/夜间跑
## 两条都不是「宽松版 / 严格版」：quick 少的项在最后一行**报出名字**，不假装全绿。
QUICK = purge-verify refresh-index verify-parse verify-anchor verify-index \
        verify-vector verify-hybrid verify-rag verify-eval verify-gate \
        verify-trace verify-labelkit verify-retire verify-state \
        verify-release-state verify-checklist verify-refgc verify-split \
        verify-judge verify-fixture verify-observability verify-query

VERIFY_ALL = purge-verify refresh-index verify-pg verify-raw verify-ingest verify-bronze \
             verify-silver verify-flex verify-cdc verify-record-activity verify-shell verify-audit verify-parse verify-anchor verify-index verify-vector verify-hybrid \
             verify-rebuild verify-release verify-release-state verify-checklist \
             verify-eval verify-ledger \
             verify-gate verify-trace \
             verify-labelkit verify-retire verify-rollback verify-recycle verify-refgc \
             verify-split verify-judge verify-rag \
             verify-orchestration verify-multi verify-record verify-record-silver verify-state \
             verify-run-storage verify-schedule verify-isolation verify-retry-alert verify-daemon verify-query

verify:          ## 四十项 DoD 都跑（含 SLOW=1 / EVAL=1 两笔慢账）；跑完把生产状态退回去
	@$(WITH_ENV) $(PY) $(PLATFORM)/verify/_suite.py guard -- \
		$(MAKE) --no-print-directory DOD_FULL=1 $(VERIFY_ALL)

verify-quick:    ## 日常回归：服务层十几项（跳过 dagster 四兄弟 / 全量重建 / 1 万条基准）
	@echo "── quick：$(words $(QUICK)) 项；未跑的见上面 VERIFY_ALL 的差集（make verify 跑全量）──"
	@$(MAKE) --no-print-directory $(QUICK)

runtime-image:	## 构建 contexta-runtime 运行时镜像：make runtime-image [TAG=latest]
	@docker build -f $(INFRA)/Dockerfile.runtime -t contexta-runtime:$(or $(TAG),latest) $(PLATFORM)

runtime-image-push:	## 推送 contexta-runtime 到 GHCR：make runtime-image-push TAG=latest
	@test -n "$(TAG)" || { echo "用法：make runtime-image-push TAG=<tag>"; exit 1; }
	@docker tag contexta-runtime:$(TAG) ghcr.io/1magic/contexta-runtime:$(TAG)
	@docker push ghcr.io/1magic/contexta-runtime:$(TAG)

tag:		## 给 main 打 tag（回滚前 / 发版 / 想回看某点）：make tag NAME=release_2026_12_03
	@test -n "$(NAME)" || { echo "用法：make tag NAME=release_2026_12_03"; exit 1; }
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m lakehouse.refs tag $(NAME)

refs:            ## 列出所有 branch / tag
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m lakehouse.refs list

refs-log:        ## 看 commit log：make refs-log 或 make refs-log N=20
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m lakehouse.refs log -n $(or $(N),10)

rollback:        ## ⚠️ 分支级回退（该分支全表生效）：make rollback HASH=<hash> YES=1
	@test -n "$(HASH)" || { echo "用法：make rollback HASH=<commit hash> [BRANCH=main] YES=1"; exit 1; }
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m lakehouse.refs rollback $(or $(BRANCH),main) $(HASH) $(if $(YES),-y,)

refs-delete:     ## 删引用：make refs-delete KIND=tag NAME=old_tag
	@$(WITH_MODEL_ENV) cd $(PLATFORM) && $(PY) -m lakehouse.refs delete $(KIND) $(NAME)

logs:            ## 跟一个服务的日志：make logs s=nessie
	docker compose -f $(COMPOSE) --env-file $(ENV_FILE) logs -f --tail=100 $(s)

down:            ## 停容器（保留数据卷）
	docker compose -f $(COMPOSE) --env-file $(ENV_FILE) down

clean:           ## 停容器 + 删数据卷（⚠️ 数据全没）
	docker compose -f $(COMPOSE) --env-file $(ENV_FILE) down -v
