#!/bin/bash
# 常驻 daemon 的启动入口。**为什么要这一层，而不是让容器直接跑 dagster-daemon**：
#
# dagster-daemon 需要的三样东西全在环境变量里：
#   · PG 密码（.env → pg-init 同步过，容器和宿主机必须是同一份）
#   · SQLMESH__GATEWAYS__TRINO__STATE_CONNECTION__PASSWORD（.env 里叫 SQLMESH_DB_PASSWORD，
#     名字不一样，得桥接 —— 这就是 Makefile 里 WITH_ENV 干的那件事）
#   · DAGSTER_HOME（绝对路径，Dagster 不认相对路径）+ 里面那两份配置
#
# 容器也能用 environment: 写死这些，但那样每加一个变量就要改两处（.env 和 compose），
# 而漏改的那一处不会报错，只会让 daemon 跑在旧密码上 —— 症状是
# 「本地 make orchestrate 好好的，容器里的 run 全红」。
# 所以这里 source 同一份 .env：**唯一真相只有一处**。
#
# 谁在用这个脚本：
#   · 容器：docker-compose.yml 里 dagster-daemon 的 CMD
#   · 排障：`bash orchestration/run-daemon.sh` 手动前台跑一次（Ctrl-C 就停）
# 早先还有一条 launchd 的路，已经删了 —— 这台机器的 launchd 域被环境限制（bootstrap 报 EIO），
# 留着一份装不上、验不了的配置，只会让人以为有第二个选择。

set -euo pipefail

SELF_DIR=$(cd "$(dirname "$0")" && pwd)
PLATFORM=$(cd "$SELF_DIR/.." && pwd)
CTX=$(cd "$PLATFORM/.." && pwd)
# 哪一份 env 文件由调用方指定：compose 里是 CONTEXTA_ENV_FILE（测试栈 → .env.test），
# 宿主机上默认 .env。写死 .env 的话，测试栈容器会把**生产**那份默认值 source 进来 ——
# 虽然下面的「补缺不覆盖」会挡住大部分串台，但那属于「靠第二道防线兜底」。
ENV_FILE="${CONTEXTA_ENV_FILE:-$PLATFORM/infra/.env}"

# PATH 和「用哪个 dagster-daemon」要分两种环境处理，判据是 /.dockerenv（Docker 建它）。
#
# 容器里：代码是**宿主机挂进来的**，所以 /ctx/.venv 是宿主机那个 venv —— 它的脚本
#   shebang 指着 /Users/.../python3.13，在 Linux 容器里存在与否全看路径，实际表现是
#   `cannot execute: required file not found`（只说「找不到文件」，不说「找的是 python」，
#   足够让人去怀疑挂载）。容器里正确的解释器是镜像里 pip 装的 /usr/local/bin 那一套。
# 宿主机上：用 venv 里的，**不去 PATH 里捞** —— PATH 里那个 dagster 未必是同一个版本，
#   版本不同 = state 不兼容（这是 state 换 PG 那轮踩过的）。
if [ -f /.dockerenv ]; then
  export PATH="/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
  DAEMON_BIN=$(command -v dagster-daemon || true)
else
  export PATH="$CTX/.venv/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
  DAEMON_BIN="$CTX/.venv/bin/dagster-daemon"
fi

# DAGSTER_HOME 默认指仓里的 .dagster，但**尊重外部已设的值**：
# 容器里那是 /dagster-home（一个命名卷），宿主机上是 data-platform/.dagster。
# 早先这里无条件覆盖，等于把容器里的设置踩掉，于是容器的运行态写进了只读挂载的代码目录。
export DAGSTER_HOME="${DAGSTER_HOME:-$PLATFORM/.dagster}"
mkdir -p "$DAGSTER_HOME"
# Dagster 的 heartbeat/telemetry 会往 $DAGSTER_HOME/logs/event.log 追加；目录不在时
# 每个 daemon 每轮都报 "Failed to add heartbeat: FileNotFoundError"，但功能不受影响，
# 很容易被误读成 daemon 没活。命名卷是空的，所以这里补建。
mkdir -p "$DAGSTER_HOME/logs"

# 两份配置必须在 dagster-daemon **启动之前**就位：Dagster 只在 DAGSTER_HOME 里找它们，
# 找不到时它不报错 —— 静默退回 SQLite run storage、静默不加载 schedule（一个 tick 都不跑）。
# 所以这一步不能依赖 definitions.py 里那份兜底（那时进程已经在加载配置了，晚了）。
# 和 `make dagster-home` 做的事完全一样，只是换成了容器也能跑的形式。
for _f in dagster.yaml workspace.yaml; do
  [ -e "$DAGSTER_HOME/$_f" ] || ln -s "$SELF_DIR/$_f" "$DAGSTER_HOME/$_f"
done

if [ -f "$ENV_FILE" ]; then
  # `.env` 的语义是**补缺，不是覆盖** —— 这一条是被坑出来的：
  # 容器里 compose 已经把 DAGSTER_PG_HOST 设成 host.docker.internal，
  # 而 .env 里那一行是 localhost（宿主机默认值）。`set -a; . .env` 是**无条件赋值**，
  # 于是 daemon 转头去连容器自己的 5432，报「Connection refused」——
  # 看起来像 PG 没起，实际是地址被一份「默认值文件」覆盖了。
  # （同一个坑在 SQLMesh state 密码那轮也踩过，当时是靠改 .env 绕的，绕不是解法。）
  #
  # 做法：source 之前拍一张环境快照，source 之后把调用方**原本就有**的变量还原回去。
  # 结果就是 .env 里那些「本机默认值」只在没人给的时候生效。
  _saved=$(mktemp)
  env > "$_saved"
  set -a
  # shellcheck disable=SC1090
  . "$ENV_FILE"
  set +a
  while IFS= read -r _line; do
    case "$_line" in
      *=*)
        _key=${_line%%=*}
        case "$_key" in
          PWD|OLDPWD|SHLVL|_|HOME|PATH|TERM|HOSTNAME) continue ;;
          # bash 的 export 只认合法标识符。名字里带点或横线的（docker 的 environment
          # 可以写，例如把 SparkConf 键直接当变量名）会报 `not a valid identifier`，
          # 在 set -e 下把整个脚本带走 —— 现象是 daemon 一起就退出、日志里刷同一条报错。
          # 跳过它们是**安全的**：这种名字只有在 docker 的 environment 里才写得出来，
          # .env 那一侧（source 的唯一动作）根本赋不进去，所以还原它对它们本就无意义，
          # 而它们在进程环境里一直原样待着，没被谁动过。
          *[!A-Za-z0-9_]*|""|[0-9]*) continue ;;
        esac
        export "$_line"
        ;;
    esac
  done < "$_saved"
  rm -f "$_saved"
else
  echo "[warn] 没有 $ENV_FILE —— 密码会退回开发默认值，只在全新 checkout 时正常" >&2
fi

# 连接/state 由 transforms/config.py 从 TRINO_* / PG_* / SQLMESH_DB_PASSWORD 计算。
# 不要再导出 SQLMESH__GATEWAYS__TRINO__*：env 覆盖会整体替换 connection 字典，
# 把 config.py 里的 user/catalog/type 丢掉，SQLMesh 会报 Missing/Invalid connection。
export DAGSTER_PG_PORT="${DAGSTER_PG_PORT:-${PG_PORT:-5432}}"

if [ -z "${DAEMON_BIN:-}" ] || [ ! -x "$DAEMON_BIN" ]; then
  echo "[FATAL] 找不到可执行的 dagster-daemon（宿主机先 make env；容器里是镜像没装全）" >&2
  echo "        查到的：${DAEMON_BIN:-（空）}" >&2
  exit 78   # EX_CONFIG：配置错，和「跑起来以后崩了」区分开
fi

cd "$PLATFORM"

# `-w` 必须显式给，不能靠 cwd。
# `dagster-daemon run` 不带 `-w` 时不去 DAGSTER_HOME 里找 workspace，而是在**当前目录**
# 找 workspace.yaml，找不到就去读 pyproject.toml 的 [tool.dagster]，最后报
# 「No arguments given and no [tool.dagster] block in pyproject.toml found」——
# 这句话会把人引向「是不是少了配置文件」，实际是「少了 -w」。
# 宿主机上之所以一直没暴露：`make dagster-daemon` 会先 cd 进 orchestration，正好撞上。
exec "$DAEMON_BIN" run -w "$DAGSTER_HOME/workspace.yaml"
