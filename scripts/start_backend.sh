#!/bin/bash

# 后端启动脚本 - 禁用代理
#
# 用法:
#   ./start_backend.sh              启动（默认 --noreload）
#   ./start_backend.sh stop         停止占用后端端口的进程
#   ./start_backend.sh restart      安全重启（先 TERM，等 5 秒，必要时 KILL）
#   ./start_backend.sh status       查看后端端口占用
#   ./start_backend.sh help         显示帮助
#
# 为什么默认 --noreload：轻量调度器（stocks/scheduler_light.py）内嵌在
# Django 进程里，autoreload 会在每次 .py 文件变动时杀掉正在执行的采集 /
# 发布 / 巡检任务。所以常驻服务保持不自动重载，代码改动用 restart 生效。
#
# 开发时想自动重载：STOCKDATA_RELOAD=1 ./start_backend.sh
#   （autoreload 会起父子两个进程，stop 只能停掉监听端口的那个，终端里
#     Ctrl-C 才是完整退出方式）
#
# 环境变量:
#   STOCKDATA_BIND    绑定地址，默认 127.0.0.1（局域网访问需同时设 ALLOWED_HOSTS）
#   STOCKDATA_PORT    端口，默认 8000
#   STOCKDATA_RELOAD  设为 1 时去掉 --noreload

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
BACKEND_DIR="$PROJECT_DIR/backend"

# 默认只绑本机回环地址，避免接入共享网络时端口被局域网访问。
# 需要局域网访问时：STOCKDATA_BIND=0.0.0.0 ./start_backend.sh
# （同时需设 STOCKDATA_ALLOWED_HOSTS 允许对应主机名，否则会被 Django 拒绝）
BIND_ADDR="${STOCKDATA_BIND:-127.0.0.1}"
BIND_PORT="${STOCKDATA_PORT:-8000}"

# 只有真正启动 Django 才需要 venv / 凭证 / 代理设置；status 与 stop 只按端口
# 操作，venv 缺失时也能查状态、停进程。
prepare_runtime() {
    cd "$BACKEND_DIR" || exit 1
    source venv/bin/activate

    # 本地凭证（Helix 远端数据集同步用）。文件不存在时静默跳过。
    source "$SCRIPT_DIR/load_env.sh"
    load_stockdata_env

    export no_proxy=127.0.0.1,localhost,0.0.0.0
    export NO_PROXY=127.0.0.1,localhost,0.0.0.0
    export http_proxy=
    export https_proxy=
    export HTTP_PROXY=
    export HTTPS_PROXY=
}

require_lsof() {
    if ! command -v lsof >/dev/null 2>&1; then
        echo "缺少 lsof，无法按端口查找后端进程" >&2
        exit 1
    fi
}

# 只取 LISTEN 状态的 PID，避免把访问该端口的客户端一起杀掉
port_pids() {
    lsof -nP -tiTCP:"${BIND_PORT}" -sTCP:LISTEN 2>/dev/null | sort -u
}

start_backend() {
    prepare_runtime
    if command -v lsof >/dev/null 2>&1 && [ -n "$(port_pids)" ]; then
        echo "端口 ${BIND_PORT} 已被占用，请先执行: $0 restart" >&2
        exit 1
    fi

    echo "启动后端服务 (禁用代理)..."
    echo "后端地址: http://${BIND_ADDR}:${BIND_PORT}"
    local flags=()
    if [ "${STOCKDATA_RELOAD:-0}" = "1" ]; then
        echo "模式: autoreload（文件变动会自动重启，会中断正在执行的调度任务）"
    else
        echo "模式: --noreload（Python 代码改动需执行 $0 restart 才生效）"
        flags=(--noreload)
    fi
    exec python manage.py runserver "${flags[@]}" "${BIND_ADDR}:${BIND_PORT}"
}

stop_backend() {
    local pids
    pids="$(port_pids)"
    if [ -z "$pids" ]; then
        echo "后端服务未运行（端口 ${BIND_PORT} 无监听）"
        return 0
    fi

    echo "停止后端服务，PID: $(echo "$pids" | tr '\n' ' ')"
    echo "$pids" | xargs kill 2>/dev/null || true

    local waited=0
    while [ "$waited" -lt 5 ]; do
        sleep 1
        waited=$((waited + 1))
        pids="$(port_pids)"
        [ -z "$pids" ] && break
    done

    pids="$(port_pids)"
    if [ -n "$pids" ]; then
        echo "进程未优雅退出，强制关闭: $(echo "$pids" | tr '\n' ' ')"
        echo "$pids" | xargs kill -9 2>/dev/null || true
    fi
    echo "后端服务已停止"
}

status_backend() {
    local pids
    pids="$(port_pids)"
    if [ -z "$pids" ]; then
        echo "后端服务未运行（端口 ${BIND_PORT}）"
        return 1
    fi
    echo "后端服务运行中（端口 ${BIND_PORT}），PID: $(echo "$pids" | tr '\n' ' ')"
    return 0
}

show_help() {
    echo "用法: $0 [start|stop|restart|status|help]"
    echo ""
    echo "  start     启动后端（默认；端口被占用时拒绝启动）"
    echo "  stop      停止占用 ${BIND_PORT} 的后端进程（先 TERM 后 KILL）"
    echo "  restart   stop + start，用于让 Python 代码改动生效"
    echo "  status    查看端口占用"
    echo ""
    echo "  STOCKDATA_RELOAD=1 $0   启用 Django autoreload（开发用，会中断调度任务）"
    echo "  STOCKDATA_PORT=8001 $0  换端口启动 / 停止"
    echo ""
    echo "注意: 默认 --noreload 是刻意的，调度器内嵌在 Django 进程里。"
    echo "      改了 .py 之后用 '$0 restart'，不要直接 start。"
}

case "${1:-start}" in
    start)
        start_backend
        ;;
    stop)
        require_lsof
        stop_backend
        ;;
    restart)
        require_lsof
        stop_backend
        start_backend
        ;;
    status)
        require_lsof
        status_backend
        ;;
    help|-h|--help)
        show_help
        ;;
    *)
        echo "未知命令: $1" >&2
        show_help
        exit 1
        ;;
esac
