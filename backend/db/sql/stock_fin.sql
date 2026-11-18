-- 股票财务数据：按报告期一条记录（季度频率），不是日频时序。
--
-- 指标列全部为 Nullable(Float64)：缺失值必须表达为 NULL，而不是 0。
-- 早期实现在 CSV 装载阶段把空值落成了 0（列类型非 Nullable 所致），
-- 导致「没有披露数据」与「数值为零」无法区分，横截面排序会被污染。
--
-- 报告期不等于可见时点。visible_date 记录该期报告最早可用于交易日信号的日期，
-- 回测必须按 visible_date <= trade_date 做 as-of join，否则就是前视偏差。
--
-- 依赖：backend/stocks/financial_pit.py（可见时点计算）、
--       backend/stocks/financial_fetcher.py（抓取限流与退避）。
CREATE TABLE default.stock_fin
(
    `code` String,
    `date` Date,
    `CM_NPAS` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_TOR` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_OC` Nullable(Float64) CODEC(ZSTD(1)),
    -- 营业收入：与营业成本(CM_OC)分列，避免混淆两个口径
    `CM_OC_REVENUE` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_NP` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_NRNP` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_TSE_NA` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_GW` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_NOCF` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_BEPS` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_NAPS` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_CFPS` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_ROE` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_ROA` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_GM` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_NPM` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_PER` Nullable(Float64) CODEC(ZSTD(1)),
    `CM_ALR` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_BEPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_DEPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_DEPS_LSC` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_DNAPS_PSC` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_ANAPS_PSC` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_NAPS_LSC` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_OCFPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_NCFPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_FCFFPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_FCFEPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_UPPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_CRPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_SRPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_REPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_ORPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_TORPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PSI_EBITPS` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_ROE` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_DROE` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_AROE` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_AROE_ENR` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_DROE_ENR` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_EBITM` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_ROA` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_ROTC` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_ROIC` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_AROAAt_EI` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_GM` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_NPM` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_CEPR` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_OPM` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_ANPMTA` Nullable(Float64) CODEC(ZSTD(1)),
    `PCP_ANPMTA_IMI` Nullable(Float64) CODEC(ZSTD(1)),
    `GCP_NPAS` Nullable(Float64) CODEC(ZSTD(1)),
    `GCP_TOR` Nullable(Float64) CODEC(ZSTD(1)),
    `GCP_NP` Nullable(Float64) CODEC(ZSTD(1)),
    `GCP_NRNP` Nullable(Float64) CODEC(ZSTD(1)),
    `GCP_TORGR` Nullable(Float64) CODEC(ZSTD(1)),
    `GCP_GRNPAPC` Nullable(Float64) CODEC(ZSTD(1)),
    `EQL_NOCF_SR` Nullable(Float64) CODEC(ZSTD(1)),
    `EQL_NOCF_TOR` Nullable(Float64) CODEC(ZSTD(1)),
    `EQL_CER` Nullable(Float64) CODEC(ZSTD(1)),
    `EQL_PER` Nullable(Float64) CODEC(ZSTD(1)),
    `EQL_CSR` Nullable(Float64) CODEC(ZSTD(1)),
    `EQL_NOCF_NPAPC` Nullable(Float64) CODEC(ZSTD(1)),
    `EQL_IT_TP` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_CR` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_QR` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_CQR` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_ALR` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_EM` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_EM_IMINA` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_DER` Nullable(Float64) CODEC(ZSTD(1)),
    `FR_CashR` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_ART` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_ARTD` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_IT` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_ITD` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_TAT` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_TATD` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_CAT` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_CATD` Nullable(Float64) CODEC(ZSTD(1)),
    `OCP_APT` Nullable(Float64) CODEC(ZSTD(1)),
    -- 该报告期可用于交易信号的最早交易日。严格晚于报告期（报告期末）。
    -- 计算口径见 backend/stocks/financial_pit.py：取「法定最后披露日」与
    -- 「年差修正后的新浪更新日期」中更早者，再顺延到下一个交易日。
    -- 三大报表原始科目（资产负债表）。与 CM_ 系列**同名不同义**，
    -- 故另立 raw_ 前缀列：CM_NPAS 是「归母净利润」、CM_GW 是「商誉」，
    -- 都不是这里的「资产总计」「所有者权益合计」。
    `raw_total_assets` Nullable(Float64) CODEC(ZSTD(1)),
    `raw_total_liabilities` Nullable(Float64) CODEC(ZSTD(1)),
    `raw_equity_total` Nullable(Float64) CODEC(ZSTD(1)),
    `raw_equity_parent` Nullable(Float64) CODEC(ZSTD(1)),
    -- 股本数据：新浪资产负债表「实收资本(或股本)」即总股本（单位：股）。
    -- 三大报表按报告期一行一行返回，因此这是「报告期末股本」，属于 point_in_time
    -- 时点值；消费方按 visible_date 做 as-of 合并即可取当时股本。
    -- 流通股本新浪三表不直接提供，本期不落地，需用市值/股本结构类接口另补。
    `total_shares` Nullable(Float64) CODEC(ZSTD(1)),
    `visible_date` Nullable(Date),
    -- 可见时点可信度：verified（可信）/ approx（回退法定窗口，偏保守）/
    -- unverifiable（落在新浪批量导入期，可见日不可信，仅供研究）。
    `pit_status` LowCardinality(String),
    -- 新浪原始字段，仅作审计：source_updated_at 是可见时点的计算依据，
    -- source_publish_date 已知按财年循环错位，不参与可见性计算。
    `source_updated_at` Nullable(DateTime),
    `source_publish_date` Nullable(Date),
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
PRIMARY KEY (code, date)
ORDER BY (code, date)
TTL date + toIntervalYear(40)
-- 后台合并调度：ReplacingMergeTree 的去重是异步的。新写入的小 part 默认
-- 不满足 SimpleMergeSelector 的评分门槛（sum_size/max_size < 2.0），会长期
-- 与旧 part 并存，导致物理重复行持续累积。此设置让超过 60 秒的 part 强制
-- 参与合并，使物理行尽快收敛到业务键唯一。
-- 注：合并会物理删除被取代的旧版本行，因此依赖 `_version` 截止点冻结
-- 历史视图（qv_* / *_v）的数据集必须保证冻结视图可由当前基表重算得到。
SETTINGS index_granularity = 8192,
    min_age_to_force_merge_seconds = 60
