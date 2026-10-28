# stockdata

A 股数据侧服务：行情、指数、财务、申万行业与 ETF 的采集、清洗、入库、质量巡检与数据集发布。
回测与策略执行在 Helix + QWeSDK，本仓库不参与交易决策。

## 目录

```
backend/            Django 4.2 + DRF 后端
  db/               数据库基础设施：ClickHouse 连接池（db_pool）
    sql/            ClickHouse 建表与视图 SQL
  stocks/           采集器、调度器、数据集 Manifest、巡检
    data/           数据访问层（CSV 读取、各业务查询）
  views/            HTTP 接口
  data/             采集暂存（CSV），不纳入版本控制
frontend/           单页前端（index.html + 6 个 js，无构建步骤）
doc/                设计文档（单文件 HTML）
scripts/            启停脚本
shell/              ClickHouse / ETF 初始化脚本
```

存储分工：ClickHouse 存行情与元数据，SQLite 存应用元数据（调度定义、任务队列、执行日志、巡检记录）。
详见 [设计文档](doc/系统设计说明.html)（浏览器直接打开，按选项卡分节）。

## 快速开始

需要 Python 3.9+（当前 venv 为 3.9.6）。`backend/venv` 不进版本库，新克隆要先建：

```bash
cd backend
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python manage.py migrate
python manage.py runserver 127.0.0.1:8000
```

后端启动时会自动注册定时计划并拉起调度线程（`stocks/scheduler_light.py`），**不需要**额外起
qcluster 之类的进程。测试或只跑管理命令时可用 `STOCKDATA_DISABLE_SCHEDULER=1` 关掉调度线程。

前端是静态页，另开一个终端：

```bash
cd frontend
python -m http.server 5500
```

也可以用脚本：`scripts/start_backend.sh`、`scripts/start_frontend.sh`、`scripts/start_project.sh`、
`scripts/start_services_with_logs.sh`（带日志）。

## 建库

ClickHouse 需先建表。表清单见设计文档的「ClickHouse 数据字典」选项卡，逐个执行 `backend/db/sql/`
下对应的 SQL：

```bash
cd backend
clickhouse-client -n < db/sql/stock_daily.sql
# …其余表按需执行；stock_daily_all.sql 是特定集群的 ATTACH/分布式表脚本，
# 单机环境不要执行
```

个别表还依赖一次性迁移（申万 44 列 → 14 列、ETF 首次回填），命令见设计文档的「运维手册」选项卡。

## 测试

```bash
cd backend
source venv/bin/activate
STOCKDATA_DISABLE_SCHEDULER=1 python manage.py test stocks.tests
```

当前 824 个用例，运行时不要求 ClickHouse 实例在线。

## 常用命令

```bash
python manage.py publish_dataset --dataset-id cn-stock-daily \
    --dataset-version 2026-10-19 --coverage-start 2010-01-01 --coverage-end 2026-10-19
python manage.py backfill_sw_index --start 2021-01-01
python manage.py backfill_etf --start 2015-01-01
python manage.py sync_trading_calendar
python manage.py prune_integrity_runs --days 90
```

## 配置

全部通过环境变量控制，不设时使用安全默认值（监听 127.0.0.1、关闭 DEBUG、允许本机 Host）。
完整清单见设计文档的「环境变量」选项卡，常用的几个：

| 变量 | 默认 | 说明 |
|---|---|---|
| `STOCKDATA_DEBUG` | 关 | 设为 `1` 开启 DEBUG，**仅本地开发** |
| `STOCKDATA_BIND` / `STOCKDATA_PORT` | `127.0.0.1` / `8000` | 监听地址与端口 |
| `STOCKDATA_DISABLE_SCHEDULER` | 关 | 设为 `1` 不启动调度线程 |
| `STOCKDATA_ALERT_WEBHOOK` | 空 | 告警 webhook，留空只记日志 |
| `STOCKDATA_STOCK_CACHE_MAX_ENTRIES` | `512` | 股票 DataFrame 缓存最多保留的条目数 |
| `STOCKDATA_STOCK_CACHE_MAX_BYTES` | `268435456`（256 MiB） | DataFrame 缓存估算字节上限，超出后按 LRU 淘汰 |
| `STOCKDATA_MAX_PENDING_LOAD_JOBS` | `32` | 等待执行的装载任务上限，满队列返回 HTTP 429 |

> 接口目前没有鉴权（`AllowAny`），不要暴露到不可信网络。

## 文档

只有一份：[doc/系统设计说明.html](doc/系统设计说明.html)。左侧按选项卡分节：

| 选项卡 | 内容 |
|---|---|
| 概览 / 总体架构 | 系统定位、四类存储分工 |
| ClickHouse 数据字典 | 13 张表、11 个视图的字段与口径 |
| 数据链路 | 个股、复权财务、指数、申万、ETF、交易日历 |
| 任务队列与调度 | SQLite 任务队列、调度器与内置计划表 |
| 数据集 Manifest | 契约字段、hash 算法、质量门禁、发布流程 |
| 数据巡检 | 检查维度、历史与导出、告警、修复 |
| 接口与页面 | 79 条路由分组、12 个页面 |
| 运维手册 / 已知限制 | 常用命令、部署脚本、排障入口、口径陷阱 |
| 财务指标说明 / 环境变量 | `stock_fin` 指标释义、可配置的环境变量 |

改文档直接编辑 HTML 里对应的 `<section class="panel">`。

## 免责声明

个人研究用项目，未包含生产环境所需的安全、权限与监控能力。
