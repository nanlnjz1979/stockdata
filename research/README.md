# 离线研究脚本

这里放的是**不参与服务启动、不被 backend/frontend 引用**的离线回测与数据研究脚本。
它们直接只读连接 ClickHouse（或本地 CSV / SQLite），结果写到 `backtest_output/`，
用于在本地快速验证策略假设，避免每次都经过 Helix/QWeSDK 的提交与排队链路。

启动/运维脚本仍在 `../scripts/`（`start_backend.sh`、`start_project.sh`、
`load_env.sh` 等）。新加研究脚本请放本目录，不要再往 `scripts/` 里塞。

## 运行方式

```bash
cd stockdata/backend
./venv/bin/python ../research/backtest_d1_reversal.py
```

多数脚本默认连接本机 ClickHouse（`localhost:9000`，`default/123456`），
只读、不写库。`congestion_cycle_study.py` 可用 `--source csv` 在无 ClickHouse 时
走本地指数行情代理口径。

## 文件分组

### 申万二级拥挤度：方向实验（d1–d10）

`backtest_common.py` 是公共引擎：数据加载、T+1 raw 开盘撮合、佣金/印花税/
过户费/滑点、净值与绩效，财务字段按 `visible_date` 做 PIT as-of 合并。

- `backtest_d1_reversal.py`：拥挤度反转（追低不追高）
- `backtest_d2_dual_factor.py`：低拥挤 + 高动量双因子
- `backtest_d3_turnover.py`：拉长持有期 + 换手缓冲
- `backtest_d4_walkforward.py`：样本外检验 + 前视偏差对照
- `backtest_d5_overheat.py`：行业过热退出
- `backtest_d6_position.py`：动态仓位
- `backtest_d7_pool.py`：股票池扩容 × 仓位校准
- `backtest_d7_lab.py`：方向⑦独立实验台（不依赖 `backtest_common`）
- `backtest_d8_navweight.py`：nav_weight 仓位模式
- `backtest_d9_robust.py`：成本敏感性 + walk-forward
- `backtest_d10_decompose.py`：乐观偏差拆解（过拟合 vs 市场状态）
- `backtest_congestion_reversal.py`：追高 / 追低 / 低拥挤+高动量三方向对比

### 拥挤度口径与周期研究

- `compare_congestion_lookahead.py`：量化全样本分位相对 as-of 分位的前视偏差代价
- `compare_congestion_asof.py`：已废弃，保留仅作历史对照，请用上一个
- `congestion_cycle_study.py`：IC 分解 + 六相位事件研究
- `run_congestion_cycle_study.sh`：上述脚本的 venv 包装器

### 申万 31 行业轮动 v7：离线复刻与优化

- `ablate_sw31.py`：复刻 v6ctl/v7 交易逻辑并逐组件消融
- `analyze_sw31_factors.py`：因子诊断
- `sweep_sw31.py`：单参数扫描
- `verify_sw31_opt.py`：多参数组合 + 样本外 + 参数邻域稳定性
- `sw31_universe_test.py`：人工 93 只代表股 vs 真实申万一级成分
- `sw31_widepool_test.py`：宽股票池实验

### 数据运维

- `export_clean_suspensions.py`：导出干净停牌事实 CSV 并与本地 `stock_suspension`
  对账；产物作为 `manage.py backfill_suspensions --csv` 的输入

## 约定

- 只读数据源；需要写库的修正走 backend 的管理命令或恢复页，不在研究脚本里做。
- 财务字段一律按 `visible_date` 做 as-of；不要用最新报告期回填历史。
- 输出放 `backtest_output/`（已 gitignore）。需要长期保留的结论写进 `docs/`，
  不要依赖 CSV 文件名。
- 这些脚本是 QWeSDK 策略的离线复刻，改动时先对齐对应 `QWeSDK/example/` 源码口径。
