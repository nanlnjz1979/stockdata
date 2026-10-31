#!/bin/bash
# stockdata 依赖检查公共函数（由 start_project.sh / start_services_with_logs.sh 引用）
#
# 背景：启动脚本原先每次 start 都执行 `pip install --upgrade pip` 和
# `pip install -r requirements.txt`，pip 会访问 PyPI 索引检查新版本。当本机
# 注入了不可用的 HTTP(S)_PROXY 时代理连接被重置，pip 默认重试 5 次，
# 刷出一串 ProxyError 警告并拖慢启动。
#
# 策略：
#   1. 优先本地校验（--no-index，完全不联网），依赖齐全就直接跳过；
#   2. requirements.txt 内容未变时用标记文件快速跳过，连校验都省掉；
#   3. 只有依赖确实缺失时才联网安装，--retries 1 快速失败；
#   4. 代理不通时自动去掉代理直连重试一次；
#   5. 联网失败但离线校验仍通过（依赖本就齐全）时不阻断启动。
# 依赖下方的 log_info / log_warning / log_error 由调用方定义。

DEPS_MARKER="$VENV_DIR/.deps-ok"

# requirements.txt 的内容指纹
_stockdata_req_hash() {
    shasum -a 256 "$BACKEND_DIR/requirements.txt" 2>/dev/null | awk '{print $1}'
}

# 纯离线校验：--no-index 不访问网络，不受 HTTP(S)_PROXY 影响
_stockdata_deps_satisfied() {
    # pip >= 22.2 支持 --dry-run，可精确校验 requirements.txt 的所有约束
    if pip install --dry-run --help >/dev/null 2>&1; then
        pip install --dry-run --no-index --disable-pip-version-check \
            -r "$BACKEND_DIR/requirements.txt" >/dev/null 2>&1
        return $?
    fi
    # 老版本 pip（如新建 venv 时系统自带）退化为基础完整性检查：
    # 依赖缺失会在随后的联网安装步骤处理，成功后写标记文件供下次快速跳过
    pip check >/dev/null 2>&1
}

# 联网安装：失败快速返回；代理不通时自动去掉代理直连重试一次
_stockdata_pip_install_online() {
    local pip_log="$1"
    local opts="--retries 1 --timeout 10 --disable-pip-version-check"
    pip install $opts -r "$BACKEND_DIR/requirements.txt" >"$pip_log" 2>&1 && return 0
    env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy \
        pip install $opts -r "$BACKEND_DIR/requirements.txt" >"$pip_log" 2>&1
}

# 按需安装依赖。
#   $1 = 1 时跳过缓存，执行完整在线安装（供手动 install 命令使用）
#   STOCKDATA_SKIP_PIP=1 时完全跳过依赖检查与安装
stockdata_ensure_dependencies() {
    local force="${1:-0}"
    local req_hash
    req_hash=$(_stockdata_req_hash)

    if [ "${STOCKDATA_SKIP_PIP:-0}" = "1" ]; then
        log_info "已设置 STOCKDATA_SKIP_PIP=1，跳过依赖检查与安装"
        return 0
    fi

    if [ "$force" != "1" ]; then
        # 标记命中：requirements.txt 自上次成功以来未变更
        if [ -n "$req_hash" ] && [ -f "$DEPS_MARKER" ] && \
           [ "$(cat "$DEPS_MARKER" 2>/dev/null)" = "$req_hash" ]; then
            log_info "依赖已满足（requirements.txt 未变更），跳过联网检查"
            return 0
        fi
        # 离线校验通过：完全不联网，避免代理报警
        if _stockdata_deps_satisfied; then
            log_info "依赖校验通过（离线，无需联网）"
            [ -n "$req_hash" ] && echo "$req_hash" > "$DEPS_MARKER"
            return 0
        fi
        log_warning "检测到依赖缺失，尝试联网安装..."
    else
        log_info "手动安装依赖（跳过缓存）..."
    fi

    local pip_log
    pip_log=$(mktemp) || pip_log="/tmp/stockdata_pip_install.log"
    if _stockdata_pip_install_online "$pip_log"; then
        rm -f "$pip_log"
        log_info "依赖安装成功"
        [ -n "$req_hash" ] && echo "$req_hash" > "$DEPS_MARKER"
        return 0
    fi

    log_warning "联网安装失败：$(tail -n 1 "$pip_log")"
    rm -f "$pip_log"
    # 兜底：依赖本身齐全、只是索引探测/代理失败时，不阻断启动
    if _stockdata_deps_satisfied; then
        log_warning "本地依赖已齐全，忽略联网失败，继续启动"
        [ -n "$req_hash" ] && echo "$req_hash" > "$DEPS_MARKER"
        return 0
    fi

    log_error "安装依赖失败，请检查网络/代理后重试（或执行 install 命令手动安装）"
    return 1
}
