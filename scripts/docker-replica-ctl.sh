#!/usr/bin/env bash
# e2e 脚本在 Docker Compose 运行时下控制备库容器，验证授权闸门 / 主库兜底。
# 用法：docker-replica-ctl.sh stop|start
set -euo pipefail
ACTION="${1:?usage: docker-replica-ctl.sh stop|start}"
CONTAINER="${REPLICA_CONTAINER:-dle-replica}"
docker "$ACTION" "$CONTAINER"
echo "replica container $ACTION done"
