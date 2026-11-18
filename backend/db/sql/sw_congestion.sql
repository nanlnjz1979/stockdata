-- 申万行业拥挤度日频数据（申万1级 + 申万2级）。
--
-- 口径与乐咕乐股「行业拥挤度」一致：
--   指标1 等权换手率分位 = 行业成分股换手率算术平均（等权）在历史序列中的分位
--   指标2 成交额占比分位   = 行业成交额 ÷ 全市场成交额 在历史序列中的分位
--
-- 关键口径说明（与 akshare sw_index 的字段不同，不能直接用）：
--   1. akshare 的 turnoverRate 是市值加权的行业指数换手率，本表的 turnoverRate
--      是成分股换手率的算术平均。用 akshare 口径复算与乐咕的误差是一到四倍。
--   2. 分位数取「当前值在历史序列中的百分位」，历史起点 2010-01-01。
--   3. 成分股取 sw_industry_stocks 当前快照（无历史版本），因此用本表回溯历史
--      隐含「用今天的成分股回溯」的偏差。Level1/Level2 都受此影响。
--
-- 一级行业用 'L1:' + 一级行业名 编码，二级用 'L2:' + 申万指数代码，二者
-- 共用同一张表，通过 IndustryLevel 区分，避免两套表的重复逻辑。

CREATE TABLE IF NOT EXISTS default.sw_congestion
(
    `IndustryCode`     String,     -- L1:<一级行业名> 或 L2:<申万指数代码，如 801011.SI>
    `IndustryName`     String,     -- 行业中文名
    `IndustryLevel`    LowCardinality(String),  -- '1' 一级 / '2' 二级
    `ParentIndustry`   String,     -- 二级所属一级行业名；一级为空
    `date`             DateTime,
    `turnoverRate`     Float64,    -- 指标1 原始值：等权换手率（小数比，0.01 = 1%）
    `amountRatio`      Float64,    -- 指标2 原始值：成交额占全市场比重（%）
    `turnoverRateFQuantile`    Float64,  -- 指标1 分位（0-100）
    `amountCongestionQuantile` Float64,  -- 指标2 分位（0-100）
    `ConstituentCount` UInt32,    -- 当日有行情的成分股数
    `_version`         UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
PRIMARY KEY (IndustryCode, date)
ORDER BY (IndustryCode, date)
TTL date + toIntervalYear(40)
-- ReplacingMergeTree 的去重是异步的。新写入的小 part 默认不满足 SimpleMergeSelector
-- 的评分门槛，会长期与旧 part 并存，导致物理重复行持续累积。此设置让超过 60 秒的
-- part 强制参与合并，使物理行尽快收敛到业务键唯一。
SETTINGS index_granularity = 8192,
    min_age_to_force_merge_seconds = 60;
