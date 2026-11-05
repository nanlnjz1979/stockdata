#!/bin/bash

# 后端启动脚本 - 禁用代理
cd /Users/nan/git/stockdata/backend
source venv/bin/activate

# 本地凭证（Helix 远端数据集同步用）。文件不存在时静默跳过。
source /Users/nan/git/stockdata/scripts/load_env.sh
load_stockdata_env

export no_proxy=127.0.0.1,localhost,0.0.0.0
export NO_PROXY=127.0.0.1,localhost,0.0.0.0
export http_proxy=
export https_proxy=
export HTTP_PROXY=
export HTTPS_PROXY=

# 默认只绑本机回环地址，避免接入共享网络时端口被局域网访问。
# 需要局域网访问时：STOCKDATA_BIND=0.0.0.0 ./start_backend.sh
# （同时需设 STOCKDATA_ALLOWED_HOSTS 允许对应主机名，否则会被 Django 拒绝）
BIND_ADDR="${STOCKDATA_BIND:-127.0.0.1}"
BIND_PORT="${STOCKDATA_PORT:-8000}"

echo "启动后端服务 (禁用代理)..."
echo "后端地址: http://${BIND_ADDR}:${BIND_PORT}"
python manage.py runserver --noreload "${BIND_ADDR}:${BIND_PORT}"
