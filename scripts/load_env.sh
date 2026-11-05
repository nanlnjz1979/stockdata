#!/bin/bash

# 加载本地凭证（Helix 远端数据集同步用）。
#
# 凭证放在 scripts/.env（已被 .gitignore 忽略），启动脚本 source 本文件即可注入
# 到后端进程环境。不配也不影响启动——远端同步会返回 blocked 并保留本地发布。
#
# .env 格式：每行 KEY=VALUE，支持 # 注释；值里的引号会被去掉。

load_stockdata_env() {
    local env_file="${STOCKDATA_ENV_FILE:-$SCRIPT_DIR/.env}"

    if [ ! -f "$env_file" ]; then
        return 0
    fi

    while IFS= read -r line || [ -n "$line" ]; do
        # 跳过空行与注释
        case "$line" in
            ''|'#'*) continue ;;
        esac
        # 只认 KEY=VALUE 形式
        case "$line" in
            *=*) ;;
            *) continue ;;
        esac

        local key="${line%%=*}"
        local value="${line#*=}"

        # 去掉首尾空白与包裹引号
        key="$(echo "$key" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
        value="$(echo "$value" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'$/\1/")"

        # 不覆盖调用方已显式设置的环境变量
        if [ -z "${!key:-}" ]; then
            export "$key=$value"
        fi
    done < "$env_file"
}
