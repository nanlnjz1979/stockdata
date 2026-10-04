# 环境变量说明

stockdata 后端通过环境变量控制运行行为。全部可选——不设时使用安全默认值。

## 安全相关

| 变量 | 默认 | 说明 |
|---|---|---|
| `STOCKDATA_DEBUG` | 关 | 设为 `1` 开启 Django DEBUG（保留 traceback 与静态文件服务）。**仅本地开发时开启**——开启后异常页会泄露源码与配置。 |
| `STOCKDATA_ALLOWED_HOSTS` | `localhost,127.0.0.1,[::1]` | 允许的 Host 头，逗号分隔。需要局域网访问时填写实际主机名/IP。 |
| `STOCKDATA_CORS_ORIGINS` | 本地前端端口 | 允许的跨域来源，逗号分隔。 |
| `STOCKDATA_CORS_ALLOW_ALL` | 关 | 设为 `1` 放开所有跨域来源。仅临时调试使用。 |
| `SECRET_KEY` | 开发占位值 | Django 密钥。生产环境必须设置。 |

## 运行相关

| 变量 | 默认 | 说明 |
|---|---|---|
| `STOCKDATA_BIND` | `127.0.0.1` | 后端监听地址。设为 `0.0.0.0` 开放局域网访问，此时需同时设置 `STOCKDATA_ALLOWED_HOSTS`。 |
| `STOCKDATA_PORT` | `8000` | 后端监听端口。 |
| `STOCKDATA_LOG_DIR` | `backend/logs` | 日志目录。 |
| `STOCKDATA_DISABLE_SCHEDULER` | 关 | 设为 `1` 不启动内置调度线程（测试环境用）。 |
| `STOCKDATA_ALERT_WEBHOOK` | 空 | 交易日历到期等告警的 webhook 地址。留空则只记日志。企业微信/钉钉/Server酱/自建接口均可。 |

## 本地开发示例

```bash
# 保留 traceback，便于排查
export STOCKDATA_DEBUG=1

# 需要局域网访问（例如用手机连本机页面）
export STOCKDATA_BIND=0.0.0.0
export STOCKDATA_ALLOWED_HOSTS=192.168.1.100,localhost,127.0.0.1
```

## 注意

- `STOCKDATA_BIND=0.0.0.0` 会让同网络内其他人访问到后端。当前接口**没有鉴权**
  （`DEFAULT_PERMISSION_CLASSES = AllowAny`，前端亦无登录逻辑），因此请勿在
  不可信网络中开放。
- `backend/global_config/config.json` 内含 ClickHouse 明文口令与第三方 token，
  该文件已被 git 跟踪。如需清理需另行处理密钥轮换与历史重写。
