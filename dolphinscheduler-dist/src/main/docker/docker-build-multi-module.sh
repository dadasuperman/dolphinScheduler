#!/bin/bash
set -xeo pipefail

CURRENT_HOME=$(dirname $(readlink -f "$0"))
PROJECT_ROOT="$(cd ${CURRENT_HOME}/../../../.. && pwd)"

DOCKER_HUB=$1
DOCKER_TAG=$2

DOCKER_REPO_BASE=dolphinscheduler

# 在项目根目录执行 Docker 构建
cd ${PROJECT_ROOT}
docker buildx build --no-cache --load -t $DOCKER_HUB/$DOCKER_REPO_BASE-all:$DOCKER_TAG -f dolphinscheduler-dist/src/main/docker/multi-module.dockerfile .
