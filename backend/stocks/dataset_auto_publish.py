"""数据集 Manifest 的自动发布入口。

供轻量调度器每日调用：按当前数据状态构建并发布一个新版本的 Manifest。

## 为什么需要单独一层

命令行工具 publish_dataset 需要人工指定版本号与覆盖范围。定时任务则应当自行
推导这些值，否则「每天自动发布」就失去意义。

## 设计取舍

**版本号取最新完整交易日**（YYYY-MM-DD）。同一交易日已有 v2 时只幂等同步
远端；已有 v1 时不能原地改写，而发布同日的 `YYYY-MM-DD-v2` 迁移版本。版本
发布后始终不可变，重复运行只同步，不覆盖。

**质量不达标则拒绝发布**。定时任务无人值守，不应使用 --allow-failed 这类
强制开关；坏数据宁可不发布，由日志与告警暴露。

**依赖不可用时安静退出**。ClickHouse 或交易日历未就绪时返回 skipped 而非抛错——
定时任务失败会产生告警噪音，而「数据还没准备好」是正常状态。
"""

import copy
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from typing import Optional

from stocks.dataset_bundle import (
    BUNDLE_STORAGE_MODE,
    REQUIRED_BUNDLE_MEMBERS,
    build_dataset_bundle,
    dataset_bundle_hash,
)
from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_publish import (
    PublishError,
    VersionAlreadyPublished,
    find_published,
    list_published,
    publish_dataset_bundle,
    publish_manifest,
    read_published_bundle,
    read_published_manifest,
)
from stocks.dataset_publish_progress import (
    COMPOSITE_DATASET_ID,
    DATASET_STEPS,
    PublishProgressReporter,
    composite_progress_spec,
)
from stocks.dataset_quality import (
    QualityCheckError,
    _require_identifier,
    assert_publishable,
    check_catalog_component_quality,
    check_dataset_quality,
)
from stocks.dataset_versioned_views import (
    base_adjustment_sources,
    base_execution_mappings,
)
from stocks.ddl_introspection import DdlIntrospectionError, collect_structure_catalog
from stocks.manifest_hash import ManifestError
from stocks.helix_dataset_client import sync_manifest
from stocks.job_context import current_task_run_id

logger = logging.getLogger(__name__)

# 自动发布的默认数据集配置。与 publish_dataset 命令保持一致。
DEFAULT_DATASET_ID = "cn-stock-daily"
DEFAULT_TABLES = {
    "none": "stock_daily_v",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}
DEFAULT_COVERAGE_START = date(2010, 1, 1)

# ETF 数据集：none 指向原始视图，qfq/hfq 指向按 etf_fq_factor 换算的复权视图。
# 因子表为空时质量门禁会因空表拒绝发布——这是对的：声明了复权方式就必须有数据。
ETF_DATASET_ID = "cn-etf-daily"
ETF_TABLES = {
    "none": "etf_daily_v",
    "qfq": "etf_daily_qfq_v",
    "hfq": "etf_daily_hfq_v",
}
# ETF 历史行情的真实起点是 2016-11-10：etf_daily 及 etf_daily_v /
# etf_daily_qfq_v / etf_daily_hfq_v 四张表的 min(date) 实测都是这一天，
# 且当日只有 117 只 ETF（更早的数据源本来就没有）。原先写 2016-10-31
# 比真实数据早 10 个自然日，超过质量门禁 _START_TOLERANCE_DAYS=7，
# 2026-11-09 的发布被 coverage_start_gap 判为 blocking。
# 对齐到 2016-11-09（比真实起点早 1 天，落在容差内），也与当天已通过
# 质量门禁的 cn-etf-daily@2026-11-06-verify 保持一致，避免同日两个版本
# 声明不同的 coverage.start。
ETF_COVERAGE_START = date(2016, 11, 9)

# 辅助数据没有统一的 date 列，不能被回测执行器当作日线行情使用；它们仍作为
# 版本化数据集登记，以获得授权、质量门禁、不可变快照和完整结构目录。
STOCK_DIMENSIONS_DATASET_ID = "cn-stock-dimensions"
STOCK_DIMENSIONS_TABLES = (
    "stock_info", "stock_info_v", "stock_data",
    "fq_factor", "fq_factor_v",
    "etf_info", "etf_info_v", "etf_fq_factor",
    "cn_trade_calendar", "cn_trade_calendar_snapshots",
)
# 覆盖终点只取可观测的业务时间序列。交易日历含未来投影，维表本身是当前快照，
# 都不能单独证明数据实际覆盖到哪一天；多个序列同时存在时取最早的终点，形成共同
# 可声明区间。
STOCK_DIMENSIONS_COVERAGE_TABLES = ("stock_daily", "fq_factor", "etf_fq_factor")

SW_INDUSTRY_DATASET_ID = "cn-sw-industry"
SW_INDUSTRY_TABLES = (
    "sw_index", "sw_index_v",
    "sw_industry_data", "sw_industry_data_v",
    "sw_industry_stocks", "sw_industry_stocks_v",
)
SW_INDUSTRY_COVERAGE_TABLES = ("sw_index",)

# 申万行业拥挤度：等权换手率分位 + 成交额占比分位，日频。
# 单独成一个数据集而不是并入 cn-sw-industry，因为它的口径（等权、分位）、
# 更新节奏（每日 18:20 随行情重算）和回测用法都与行业分类/指数行情不同。
SW_CONGESTION_DATASET_ID = "cn-sw-congestion"
SW_CONGESTION_TABLES = ("sw_congestion", "sw_congestion_v")
SW_CONGESTION_COVERAGE_TABLES = ("sw_congestion",)

INDEX_DATASET_ID = "cn-index-daily"
INDEX_DATASET_TABLES = ("index_daily", "stock_index", "stock_index_v")
INDEX_COVERAGE_TABLES = ("index_daily",)

FINANCIAL_DATASET_ID = "cn-stock-financials"
# 财务：物理基表 + sourceCutoffs。QWeSDK 在 _version 截止点内冻结每个报告期
# 当时可见的修订版本，并带上 visible_date 做 as-of 合并；新发布不再创建执行视图。
FINANCIAL_DATASET_TABLES = ("stock_fin", "stock_fin_v",)
FINANCIAL_COVERAGE_TABLES = ("stock_fin",)

# 交易日历只能说明“市场已经收盘”，不能证明所有代码都已入库。发布候选日至少
# 要保留上一完整日 95% 的证券数；新股/退市带来的正常变化远小于采集未完成的缺口。
_COMPLETENESS_LOOKBACK_DAYS = 31
_MIN_COMPLETE_DAY_RATIO = 0.95

# 每次自动发布依次处理的数据集。ETF 表为空时安静跳过（首次回填前不该报警）。
AUTO_PUBLISH_DATASETS = (
    {
        "dataset_id": DEFAULT_DATASET_ID,
        "tables": DEFAULT_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": True,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": ETF_DATASET_ID,
        "tables": ETF_TABLES,
        "coverage_start": ETF_COVERAGE_START,
        "market": "CN_A_ETF",
        "skip_when_empty": True,
        "backtest_daily_execution": True,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": STOCK_DIMENSIONS_DATASET_ID,
        "component_tables": {"dimensions": STOCK_DIMENSIONS_TABLES},
        "coverage_end_tables": STOCK_DIMENSIONS_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": SW_INDUSTRY_DATASET_ID,
        "component_tables": {"industry": SW_INDUSTRY_TABLES},
        "coverage_end_tables": SW_INDUSTRY_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": SW_CONGESTION_DATASET_ID,
        "component_tables": {"congestion": SW_CONGESTION_TABLES},
        "coverage_end_tables": SW_CONGESTION_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": True,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": INDEX_DATASET_ID,
        "component_tables": {"timeseries": INDEX_DATASET_TABLES},
        "coverage_end_tables": INDEX_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": FINANCIAL_DATASET_ID,
        "component_tables": {"financial": FINANCIAL_DATASET_TABLES},
        "coverage_end_tables": FINANCIAL_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": True, "indexConstituents": False},
    },
)

# 每个数据集使用独立 ClickHouse 连接与 Manifest 目录。限制为两个并发，既能
# 隐藏一台数据集的网络等待，又避免同时对多张稳定视图做质量检查拖慢 ClickHouse。
AUTO_PUBLISH_MAX_WORKERS = 2


# cutoff 变化不一定意味着业务内容变化：同一业务行被重复采集时，只有
# ``_version`` 会增长。发布端按 QWeSDK 实际冻结数据的方式计算业务内容摘要，
# 避免无意义地生成新 release。键必须与执行侧的 GROUP BY / LIMIT BY 保持一致。
_CONTENT_FINGERPRINT_KEYS = {
    "stock_daily": ("code", "date"),
    "fq_factor": ("code", "date"),
    "etf_daily": ("code", "date"),
    "etf_fq_factor": ("code", "date"),
    "stock_fin": ("code", "date"),
    "index_daily": ("code", "date"),
    "stock_index": ("code", "index_code"),
    "sw_index": ("IndustryCode", "date"),
    "sw_industry_data": ("industry_code",),
    "sw_industry_stocks": ("code",),
    "sw_congestion": ("IndustryCode", "date"),
    "stock_info": ("code", "market"),
    "etf_info": ("code",),
}


class AutoPublishSkipped(RuntimeError):
    """本次无需发布（非错误）。"""


# 目录说明由后端统一维护，前端只负责渲染。事实来源：各数据集的 tables /
# component_tables 配置、dataset-info.js 的采集说明与发布链路注释。
# 八个 key 对所有条目（含组合）都必须存在，界面才能用同一套字段渲染。
_NO_POINT_IN_TIME = {"financials": False, "indexConstituents": False}

DATASET_CATALOG_METADATA = {
    DEFAULT_DATASET_ID: {
        "label": "A股日线",
        "description": "A 股全市场日线行情与复权执行映射",
        "kind": "primary",
        "capability": "backtest_primary",
        "details": {
            "purpose": "作为 A 股策略回测的主行情数据集，提供逐日开高低收、成交量额与换手率。",
            "contents": [
                "不复权 / 前复权 / 后复权日线视图",
                "覆盖区间、行数与质量状态",
                "数据库结构目录与 DDL 摘要",
            ],
            "updateCadence": "每日 07:00 自动发布；采集在 15:45 全市场快照、16:30 逐股增量之后完成。",
            "coverageRule": "起点 2010-01-01；终点取交易日历与 none/qfq/hfq 三张视图共同的最近完整交易日。",
            "adjustmentModes": ["none", "qfq", "hfq"],
            "pointInTime": dict(_NO_POINT_IN_TIME),
            "helixUsage": "登记后置为 ready，创建 A 股回测时选为主行情；复权方式按 Helix 登记记录选择。",
            "limitations": [
                "current_view 指向滚动视图，版本冻结的是表结构与覆盖声明，不冻结每一行数据。",
                "不能作为 ETF 策略的主行情。",
            ],
        },
    },
    ETF_DATASET_ID: {
        "label": "ETF 日线",
        "description": "ETF 日线行情、复权因子与执行映射",
        "kind": "primary",
        "capability": "backtest_primary",
        "details": {
            "purpose": "作为 ETF 策略回测的主行情数据集。",
            "contents": [
                "不复权 / 前复权 / 后复权 ETF 日线视图",
                "ETF 复权因子表",
                "覆盖区间、行数与质量状态",
            ],
            "updateCadence": "每日 07:00 自动发布；ETF 增量在 18:30 生成，回填前若表为空会安静跳过。",
            "coverageRule": "起点 2016-11-09（ETF 历史行情实际始于 2016-11-10，落在质量门禁 7 天容差内）；终点取三张复权视图共同的最近完整交易日。",
            "adjustmentModes": ["none", "qfq", "hfq"],
            "pointInTime": dict(_NO_POINT_IN_TIME),
            "helixUsage": "登记后置为 ready，创建 ETF 回测时选为主行情；与 A 股日线按市场二选一。",
            "limitations": [
                "ETF 行情表为空时不发布新版本。",
                "不能作为 A 股个股策略的主行情。",
            ],
        },
    },
    STOCK_DIMENSIONS_DATASET_ID: {
        "label": "股票基础维度",
        "description": "股票、ETF、复权因子和交易日历等基础维度",
        "kind": "auxiliary",
        "capability": "backtest_auxiliary",
        "details": {
            "purpose": "为回测提供证券主数据、复权因子与交易日历等基础维度。",
            "contents": [
                "股票与 ETF 基础信息",
                "股票 / ETF 复权因子",
                "交易日历及其发布快照",
            ],
            "updateCadence": "每日 07:00 随自动发布检查；维表与因子按各自采集任务更新。",
            "coverageRule": "起点 2010-01-01；终点取 stock_daily / fq_factor / etf_fq_factor 三张业务序列中最早的 max(date)。",
            "adjustmentModes": [],
            "pointInTime": dict(_NO_POINT_IN_TIME),
            "helixUsage": "作为辅助数据集登记，Helix 按 executionMappings 的角色映射到执行表。",
            "limitations": [
                "交易日历含未来投影，不能单独证明数据覆盖到哪一天。",
                "目录型数据集不提供日线执行能力，不能当作主行情。",
            ],
        },
    },
    SW_CONGESTION_DATASET_ID: {
        "label": "申万行业拥挤度",
        "description": "申万一级/二级行业的交易拥挤度分位数",
        "kind": "auxiliary",
        "capability": "backtest_auxiliary",
        "details": {
            "purpose": "刻画各行业的交易拥挤程度，用于行业轮动择时与拥挤度因子研究。",
            "contents": [
                "申万一级行业（31 个）拥挤度日频",
                "申万二级行业（131 个）拥挤度日频",
                "等权换手率分位与成交额占比分位",
            ],
            "updateCadence": "每日 18:20 随股票日线落库后重算；分位数按当日可见历史计算，新数据不会改写历史分位。",
            "coverageRule": "起点 2010-01-01（分位数回看起点）；终点取 sw_congestion 的最近业务日期。",
            "adjustmentModes": [],
            "pointInTime": dict(_NO_POINT_IN_TIME),
            "helixUsage": "作为辅助数据集登记并供 Helix 只读接口展示；回测因子使用需先扩展版本化因子研究契约。",
            "limitations": [
                "历史分位按扩张窗口计算：每个交易日只使用截至当日的数据，不含未来信息。",
                "成分股取 sw_industry_stocks 当前快照（无历史版本），回溯历史隐含「用今天的成分股回溯」的前视偏差。",
                "指标1 为成分股换手率的等权算术平均，与市值加权的行业指数换手率不同，不可互换。",
                "目录型数据集不提供日线执行能力。",
            ],
        },
    },
    SW_INDUSTRY_DATASET_ID: {
        "label": "申万行业",
        "description": "申万行业指数、行业成分与行业属性",
        "kind": "auxiliary",
        "capability": "backtest_auxiliary",
        "details": {
            "purpose": "为行业轮动、行业中性化处理提供申万行业分类与行业指数。",
            "contents": [
                "申万行业指数日线",
                "行业成分股与行业属性",
                "行业分类映射视图",
            ],
            "updateCadence": "每日 07:00 随自动发布检查；行业成分按补缺任务更新。",
            "coverageRule": "起点 2010-01-01；终点取 sw_index 的最近业务日期。",
            "adjustmentModes": [],
            "pointInTime": dict(_NO_POINT_IN_TIME),
            "helixUsage": "作为辅助数据集登记，按 industryClassification / industryConstituents 角色参与回测。",
            "limitations": [
                "不声明指数成份的历史时点正确性。",
                "目录型数据集不提供日线执行能力。",
            ],
        },
    },
    INDEX_DATASET_ID: {
        "label": "指数日线",
        "description": "沪深指数及外围指数日线行情",
        "kind": "auxiliary",
        "capability": "backtest_auxiliary",
        "details": {
            "purpose": "提供市场基准与择时信号所需的指数日线。",
            "contents": [
                "沪深及外围市场指数日线",
                "指数目录与成份映射",
            ],
            "updateCadence": "每日 07:00 随自动发布检查；指数增量在 16:40 生成。",
            "coverageRule": "起点 2010-01-01；终点取 index_daily 的最近业务日期。",
            "adjustmentModes": [],
            "pointInTime": dict(_NO_POINT_IN_TIME),
            "helixUsage": "作为辅助数据集登记，按 marketIndexDaily / indexConstituents 角色参与回测。",
            "limitations": [
                "这里的指数是交易所市场指数，不是申万行业指数。",
                "不声明指数成份的历史时点正确性。",
            ],
        },
    },
    FINANCIAL_DATASET_ID: {
        "label": "财务数据",
        "description": "A 股财务报表与 point-in-time 可见性信息",
        "kind": "auxiliary",
        "capability": "backtest_auxiliary",
        "details": {
            "purpose": "提供因子与基本面策略所需的财务指标，并避免未来函数。",
            "contents": [
                "三大报表与关键指标摘要",
                "报告可见日 visible_date 与 pit_status",
                "按报告期冻结的 sourceCutoffs",
            ],
            "updateCadence": "财务数据按季度手动刷新；每日 07:00 只检查并发布已入库的最新报告期。",
            "coverageRule": "起点 2010-01-01；终点取 stock_fin 的 max(visible_date)，即最近一期报告开始可用的交易日，不是报告期。财务按 as-of 前向结转，回测终点可以晚于该日期。",
            "adjustmentModes": [],
            "pointInTime": {"financials": True, "indexConstituents": False},
            "helixUsage": "作为辅助数据集登记，QWeSDK 按可见日做 as-of 合并，防止使用尚未披露的报告。",
            "limitations": [
                "未披露指标为 NULL 而不是 0。",
                "pit_status 为 approx / unverifiable 时可见日只是估计值。",
            ],
        },
    },
}

COMPOSITE_METADATA = {
    "label": "全部数据集",
    "description": "六个数据集版本的不可变组合引用，供 Helix 自动展开",
    "kind": "composite",
    "capability": "backtest_composite",
    "componentDatasetIds": [spec["dataset_id"] for spec in AUTO_PUBLISH_DATASETS],
    "details": {
        "purpose": "用一个入口引用全部行情和辅助数据，避免逐个登记与逐个选择。",
        "contents": [spec["dataset_id"] for spec in AUTO_PUBLISH_DATASETS],
        "updateCadence": "六个成员发布完成后生成；成员版本与 hash 未变化时复用旧组合版本。",
        "coverageRule": "开始取成员最晚开始日，结束取成员最早结束日。",
        "adjustmentModes": ["none", "qfq", "hfq"],
        "pointInTime": {"financials": True, "indexConstituents": False},
        "helixUsage": "在 Helix 登记组合包，创建回测时根据策略股票池自动展开为 A 股或 ETF 主数据集，并冻结辅助数据集版本。",
        "limitations": [
            "不会把六份数据物理复制成一张表，只冻结成员的 ID / 版本 / hash。",
            "任一成员发布失败或只做了部分数据集发布时，不生成新的组合版本。",
            "组合覆盖区间是六个成员的共同区间，可能短于任一单独数据集。",
        ],
    },
}

PUBLISHED_DATASET_SOURCES = {
    DEFAULT_DATASET_ID: ("stock_daily", "fq_factor"),
    ETF_DATASET_ID: ("etf_daily", "etf_fq_factor"),
    STOCK_DIMENSIONS_DATASET_ID: (
        "stock_daily", "fq_factor", "etf_fq_factor",
    ),
    SW_INDUSTRY_DATASET_ID: ("sw_index",),
    SW_CONGESTION_DATASET_ID: ("sw_congestion",),
    INDEX_DATASET_ID: ("index_daily", "stock_index"),
    FINANCIAL_DATASET_ID: ("stock_fin",),
}


def published_dataset_catalog():
    """Return safe display metadata for every externally published dataset.

    组合项排在第一，七个叶子保持 ``AUTO_PUBLISH_DATASETS`` 的既有顺序。
    ``details`` 的深度拷贝避免界面层改动污染模块级常量；组合项的 ``members``
    由视图层用已发布 bundle 的冻结成员版本填充，目录本身不带运行时状态。
    """
    catalog = [{
        "dataset_id": COMPOSITE_DATASET_ID,
        "label": COMPOSITE_METADATA["label"],
        "description": COMPOSITE_METADATA["description"],
        "kind": COMPOSITE_METADATA["kind"],
        "capability": COMPOSITE_METADATA["capability"],
        "details": copy.deepcopy(COMPOSITE_METADATA["details"]),
        "componentDatasetIds": list(COMPOSITE_METADATA["componentDatasetIds"]),
        "members": [],
        "sourceDatasetIds": [],
        "tables": [],
        "schedule": "每日 07:00",
    }]
    for spec in AUTO_PUBLISH_DATASETS:
        dataset_id = spec["dataset_id"]
        metadata = DATASET_CATALOG_METADATA[dataset_id]
        if spec.get("component_tables"):
            tables = [
                table
                for names in spec["component_tables"].values()
                for table in names
            ]
        else:
            tables = list((spec.get("tables") or {}).values())
        catalog.append({
            "dataset_id": dataset_id,
            "label": metadata["label"],
            "description": metadata["description"],
            "kind": metadata["kind"],
            "capability": metadata["capability"],
            "details": copy.deepcopy(metadata["details"]),
            "sourceDatasetIds": list(
                PUBLISHED_DATASET_SOURCES.get(dataset_id, ())
            ),
            "tables": tables,
            "schedule": "每日 07:00",
        })
    return catalog


def _publish_error(code, stage, message, *, retryable, dataset_id=None,
                   hint=""):
    error = {
        "code": code,
        "stage": stage,
        "message": str(message or "发布失败")[:500],
        "detail": str(message or "")[:4000],
        "hint": hint,
        "retryable": bool(retryable),
    }
    if dataset_id:
        error["datasetId"] = dataset_id
    return error


def classify_publish_error(exc, *, dataset_id=None, stage=None):
    """Convert publication exceptions into safe, user-facing classifications."""
    message = str(exc)
    lowered = message.lower()
    if isinstance(exc, QualityCheckError):
        if "交易日历" in message or "calendar" in lowered:
            return _publish_error(
                "CALENDAR_UNAVAILABLE", "coverage", message,
                retryable=True, dataset_id=dataset_id,
                hint="先同步并发布交易日历，再重试该数据集",
            )
        if "尚无数据" in message or "没有可观测" in message:
            return _publish_error(
                "DATA_EMPTY", "coverage", message,
                retryable=True, dataset_id=dataset_id,
                hint="先完成对应原始数据更新，再重试该数据集",
            )
        if "未覆盖" in message:
            return _publish_error(
                "COVERAGE_FAILED", "quality", message,
                retryable=True, dataset_id=dataset_id,
                hint="先补齐覆盖日期，再重试该数据集",
            )
        return _publish_error(
            "QUALITY_FAILED", "quality", message,
            retryable=True, dataset_id=dataset_id,
            hint="修复阻断质量项后，只重试失败的数据集",
        )
    if isinstance(exc, PublishError):
        if "修订版本已到" in message or "不兼容" in message:
            return _publish_error(
                "VERSION_CONFLICT", "version", message,
                retryable=False, dataset_id=dataset_id,
                hint="检查同一天历史版本与当前配置，确认后再发布新修订",
            )
        return _publish_error(
            "MANIFEST_FAILED", "manifest", message,
            retryable=False, dataset_id=dataset_id,
            hint="检查本地 Manifest 目录、权限与版本登记",
        )
    if isinstance(exc, ConnectionError) or "clickhouse" in lowered:
        return _publish_error(
            "CLICKHOUSE_UNAVAILABLE", stage or "coverage", message,
            retryable=True, dataset_id=dataset_id,
            hint="确认 ClickHouse 可连接后重试",
        )
    if isinstance(exc, ManifestError):
        return _publish_error(
            "MANIFEST_FAILED", "manifest", message,
            retryable=False, dataset_id=dataset_id,
            hint="检查 Manifest 内容与历史版本文件",
        )
    return _publish_error(
        "UNKNOWN", stage or "result", message,
        retryable=True, dataset_id=dataset_id,
        hint="查看服务端日志定位失败原因后重试",
    )


def classify_publish_result_error(result, dataset_id):
    """Classify a failed/blocked/conflict result returned by the publisher."""
    if isinstance(result.get("error"), dict):
        return result["error"]
    status = str(result.get("status", "failed"))
    reason = str(result.get("reason", ""))
    if status == "blocked":
        return _publish_error(
            "HELIX_BLOCKED", "helix_sync", reason,
            retryable=False, dataset_id=dataset_id,
            hint="配置 Helix 管理员凭据或完成 MFA 后重新同步",
        )
    if status == "conflict":
        return _publish_error(
            "HELIX_CONFLICT", "helix_sync", reason,
            retryable=False, dataset_id=dataset_id,
            hint="远端存在同版本不同 hash 的记录，需要人工确认",
        )
    return _publish_error(
        "HELIX_FAILED", "helix_sync", reason or "Helix 同步失败",
        retryable=True, dataset_id=dataset_id,
        hint="检查 Helix 服务与网络后在数据集中心只重试失败项",
    )


def _finish_progress_dataset(progress, dataset_id, result, error=None):
    """Finish any untouched stages and persist one final dataset result."""
    if progress is None:
        return result
    snapshot = progress.snapshot()
    dataset = next(
        (item for item in snapshot.get("datasets", [])
         if item.get("datasetId") == dataset_id),
        None,
    )
    if dataset is None or dataset["steps"]["result"]["status"] not in {
        "pending", "running",
    }:
        return result

    result_status = str(result.get("status", "failed"))
    failed = result_status in {"failed", "blocked", "conflict"}
    progress.set_dataset_version(dataset_id, version=result.get("version"))
    for step in DATASET_STEPS:
        if step == "result":
            continue
        current = progress.snapshot()["datasets"]
        dataset_now = next(
            item for item in current if item["datasetId"] == dataset_id
        )
        step_status = dataset_now["steps"][step]["status"]
        if step_status == "running":
            step_final = (
                "failed"
                if failed and (error or {}).get("stage") == step
                else ("skipped" if failed else "success")
            )
            progress.finish_dataset(
                dataset_id, step, status=step_final,
                message=result.get("reason") or result_status,
            )
        elif step_status == "pending":
            progress.finish_dataset(
                dataset_id, step, status="skipped",
                message="该数据集已结束，本阶段未执行",
            )

    if error is None and failed:
        error = classify_publish_result_error(result, dataset_id)
    progress.finish_dataset(
        dataset_id,
        "result",
        status="failed" if failed else "success",
        message=result.get("reason") or result_status,
        detail={"resultStatus": result_status},
        error=error,
    )
    return result


def _persistent_catalog_objects(catalog: dict) -> Optional[tuple]:
    """Return the structural identity used to decide whether a release is reusable.

    Every Manifest stores the complete database snapshot. Legacy
    ``versioned_view`` releases may include generated ``qv_*`` execution views;
    those views are release artifacts, and one dataset publishing a new view
    must not force every other dataset to create another revision. Current
    ``versioned_base`` releases point directly at physical tables and do not
    create them. Persistent tables/views, including every column and DDL field,
    remain part of the comparison.
    """
    if not isinstance(catalog, dict):
        return None
    objects = catalog.get("objects")
    if not isinstance(objects, list):
        return None
    if any(
        not isinstance(item, dict) or not isinstance(item.get("name"), str)
        for item in objects
    ):
        return None
    persistent = [item for item in objects if not item["name"].startswith("qv_")]
    return catalog.get("database"), persistent


def _catalog_object_names(catalog: dict) -> Optional[set]:
    if not isinstance(catalog, dict):
        return None
    objects = catalog.get("objects")
    if not isinstance(objects, list):
        return None
    if any(
        not isinstance(item, dict) or not isinstance(item.get("name"), str)
        for item in objects
    ):
        return None
    return {item["name"] for item in objects}


def _content_fingerprint(conn, table: str, cutoff: str) -> Optional[tuple]:
    """返回一个物理基表在 cutoff 下冻结后的业务内容摘要。

    先按执行侧相同的业务键选取 ``_version`` 最大的行，再排除版本列做聚合。
    这里刻意不用 ``FINAL``：历史 cutoff 下 ``FINAL`` 会拿当前 part 覆盖旧版本，
    与 QWeSDK 的 ``argMax(..., _version)`` 语义不同。
    """
    keys = _CONTENT_FINGERPRINT_KEYS.get(table)
    if keys is None and table.endswith("_history"):
        keys = _CONTENT_FINGERPRINT_KEYS.get(table[:-len("_history")])
    if keys is None:
        return None
    if not isinstance(cutoff, str) or not cutoff.isascii() or not cutoff.isdigit():
        return None

    quoted_keys = ", ".join(f"`{key}`" for key in keys)
    order_keys = ", ".join([*(f"`{key}`" for key in keys), "`_version` DESC"])
    query = (
        "SELECT count(), hex(groupBitXor(cityHash64(tuple(*)))) "
        "FROM ("
        "SELECT * EXCEPT `_version` "
        f"FROM default.`{table}` "
        f"WHERE `_version` <= {cutoff} "
        f"ORDER BY {order_keys} "
        f"LIMIT 1 BY {quoted_keys}"
        ")"
    )
    try:
        rows = conn.execute(query) or []
    except Exception as exc:
        logger.warning("[自动发布] 计算 %s@%s 内容摘要失败: %s", table, cutoff, exc)
        return None

    if len(rows) != 1 or len(rows[0]) < 2:
        return None
    count, digest = rows[0][0], rows[0][1]
    try:
        count = int(count)
    except (TypeError, ValueError):
        return None
    if count <= 0 or not isinstance(digest, str) or not digest:
        return None
    return count, digest.upper()


def _source_cutoffs_content_equivalent(conn, old_cutoffs, new_cutoffs) -> bool:
    """判断两个 cutoff 快照在执行语义下是否包含相同业务内容。

    只有源表集合完全一致、所有源表都在白名单内，且每个变化 cutoff 的新旧摘要
    都成功计算并相等时才返回 ``True``。任一失败都保守地要求生成新 release。
    """
    if not isinstance(old_cutoffs, dict) or not isinstance(new_cutoffs, dict):
        return False
    if set(old_cutoffs) != set(new_cutoffs):
        return False
    if old_cutoffs == new_cutoffs:
        return True
    def has_fingerprint_keys(table):
        return (
            table in _CONTENT_FINGERPRINT_KEYS
            or (
                table.endswith("_history")
                and table[:-len("_history")] in _CONTENT_FINGERPRINT_KEYS
            )
        )

    if any(not has_fingerprint_keys(table) for table in old_cutoffs):
        return False

    for table in sorted(old_cutoffs):
        old_cutoff = old_cutoffs[table]
        new_cutoff = new_cutoffs[table]
        if old_cutoff == new_cutoff:
            continue
        old_fingerprint = _content_fingerprint(conn, table, old_cutoff)
        new_fingerprint = _content_fingerprint(conn, table, new_cutoff)
        if old_fingerprint is None or new_fingerprint is None:
            return False
        if old_fingerprint != new_fingerprint:
            return False
    return True


def _manifest_matches_release(
    manifest: dict,
    *,
    current_structure_catalog: dict,
    dataset_id: str,
    release_version: str,
    tables: Optional[dict],
    coverage_start: date,
    coverage_end: date,
    market: str,
    component_tables: Optional[dict],
    backtest_daily_execution: bool,
    execution_mappings: dict,
    point_in_time: Optional[dict] = None,
) -> bool:
    """判断已发布 Manifest 是否仍与当前发布配置一致。

    版本不可变，因此不能只凭 schemaVersion=v2 就认定同日的旧版本仍可复用。
    表映射、覆盖区间或能力发生变化时，必须发布新的修订版本。这里只比较冻结在
    Manifest 中的配置；持久表/视图的名称、列和 DDL 也必须与当前结构完全一致。
    """
    if manifest.get("schemaVersion") != "v2":
        return False
    if manifest.get("datasetId") != dataset_id:
        return False
    if manifest.get("releaseVersion") != release_version:
        return False
    if manifest.get("market") != market:
        return False
    if manifest.get("storageMode") != "current_view":
        return False

    coverage = manifest.get("coverage") or {}
    if coverage.get("start") != coverage_start.isoformat():
        return False
    if coverage.get("end") != coverage_end.isoformat():
        return False

    capabilities = manifest.get("capabilities") or {}
    if capabilities.get("backtestDailyExecution") is not backtest_daily_execution:
        return False
    if capabilities.get("catalogOnly") is backtest_daily_execution:
        return False
    if manifest.get("executionMappings") != execution_mappings:
        return False
    # adjustmentSources 是 versioned_base 专属字段；本函数只接受 current_view。
    # 若拿它和调用方传入的 versioned_base 定义比较，会让每个已发布的日线版本
    # 永远判为不兼容，并在每次发布时继续追号 v2、v3……。
    if manifest.get("adjustmentSources") is not None:
        return False

    components = manifest.get("components") or {}
    if backtest_daily_execution:
        daily = components.get("daily") or {}
        components_match = daily.get("tables") == tables
        expected_tables = set((tables or {}).values())
    else:
        expected_components = component_tables or {}
        if set(components) != set(expected_components):
            return False
        for name, expected_tables_for_component in expected_components.items():
            component = components.get(name) or {}
            if tuple(component.get("tables") or ()) != tuple(expected_tables_for_component):
                return False
        components_match = True
        expected_tables = {
            table
            for table_names in expected_components.values()
            for table in table_names
        }

    if not components_match:
        return False

    expected_point_in_time = dict(point_in_time or {
        "financials": False,
        "indexConstituents": False,
    })
    if manifest.get("pointInTime") != expected_point_in_time:
        return False

    released_catalog = manifest.get("structureCatalog") or {}
    released_objects = _persistent_catalog_objects(released_catalog)
    current_objects = _persistent_catalog_objects(current_structure_catalog)
    if released_objects is None or current_objects is None:
        return False
    if released_objects != current_objects:
        return False

    required_execution_tables = {
        table
        for values in execution_mappings.values()
        for table in values.values()
    }

    object_names = {item["name"] for item in current_objects[1]}
    return (
        expected_tables.issubset(object_names)
        and required_execution_tables.issubset(object_names)
    )


def _select_release_version(
    conn,
    *,
    dataset_id: str,
    base_version: str,
    tables: Optional[dict],
    coverage_start: date,
    coverage_end: date,
    market: str,
    component_tables: Optional[dict],
    backtest_daily_execution: bool,
    structure_catalog: dict,
    point_in_time: Optional[dict] = None,
    execution_mappings: Optional[dict] = None,
):
    """复用语义兼容的冻结版本，否则返回同日下一个修订版本号。"""
    def matches(manifest, version):
        mappings = execution_mappings or base_execution_mappings(
            tables=tables,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
        )
        return _manifest_matches_release(
            manifest,
            current_structure_catalog=structure_catalog,
            dataset_id=dataset_id,
            release_version=version,
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            market=market,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            execution_mappings=mappings,
            point_in_time=point_in_time,
        )

    existing = find_published(conn, dataset_id, base_version)
    if existing is None:
        return base_version, None, None

    def read_reusable_manifest(record):
        """历史版本校验失败时继续找新修订号，不修改或覆盖原版本。"""
        try:
            return read_published_manifest(record)
        except ManifestError as exc:
            logger.warning(
                "[自动发布] 忽略无法通过当前校验的历史版本 %s@%s: %s",
                record.dataset_id, record.version, exc,
            )
            return None

    manifest = read_reusable_manifest(existing)
    if manifest is not None:
        schema_version = manifest.get("schemaVersion", "v1")
        if schema_version not in {"v1", "v2"}:
            raise PublishError(
                f"{dataset_id}@{base_version} 的 schemaVersion={schema_version!r} 不受支持；"
                "版本不可变，不能覆盖或猜测迁移方式"
            )
        if matches(manifest, base_version):
            return base_version, existing, manifest

    # v1 迁移为 v2；已有 v2 但配置已变化时继续生成 v3、v4……。
    # 上限只用于防止历史坏链导致无限追号，正常修复一次即可命中新版本。
    for revision in range(2, 10):
        version = f"{base_version}-v{revision}"
        existing = find_published(conn, dataset_id, version)
        if existing is None:
            return version, None, None
        manifest = read_reusable_manifest(existing)
        if manifest is None:
            continue
        if manifest.get("schemaVersion") != "v2":
            raise PublishError(
                f"{dataset_id}@{version} 已存在但不是 v2；版本不可变，拒绝覆盖"
            )
        if matches(manifest, version):
            return version, existing, manifest
    raise PublishError(
        f"{dataset_id}@{base_version} 的修订版本已到 v9 仍与当前配置不兼容，拒绝继续追号"
    )


def _coerce_trading_date(value) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _latest_complete_table_date(conn, table: str, ceiling: date) -> Optional[date]:
    """返回视图最近一个行数未明显骤降的日期。

    stable view 的 ``count()`` 只限定最近 31 天，避免全历史 GROUP BY。一个日期
    只有在行数达到其后三个观测日最大值的 95% 时才视为完整；这样可以把刚采到
    少量代码的当日排除掉，同时容忍正常的新增、退市和停牌变化。
    """
    table = _require_identifier(table, "table")
    start = ceiling - timedelta(days=_COMPLETENESS_LOOKBACK_DAYS)
    rows = conn.execute(
        f"""
        SELECT toDate(date) AS trade_date, count() AS row_count
        FROM default.{table}
        WHERE date >= toDate('{start.isoformat()}')
          AND date <= toDate('{ceiling.isoformat()}')
        GROUP BY trade_date
        ORDER BY trade_date DESC
        LIMIT 5
        """
    ) or []
    observations = []
    for row in rows:
        if len(row) < 2:
            raise QualityCheckError(f"{table} 的完整性探测返回了不完整结果")
        row_count = int(row[1] or 0)
        if row_count > 0:
            observations.append((_coerce_trading_date(row[0]), row_count))
    if not observations:
        return None

    for index, (trade_date, row_count) in enumerate(observations[:-1]):
        baseline = max(count for _, count in observations[index + 1:index + 4])
        if row_count >= baseline * _MIN_COMPLETE_DAY_RATIO:
            return trade_date
    # 只有一天数据时无从比较；保留最老观测日作为可发布日，而不是静默丢弃。
    return observations[-1][0]


def _latest_complete_trading_date(
    conn,
    *,
    tables: Optional[dict] = None,
) -> Optional[date]:
    """取最近一个日历已收盘且行情表实际完整的交易日。

    日历只提供理论上限；日线数据集还必须检查 none/qfq/hfq 三张表最近的实际
    行数，避免把收盘后仍在分批入库的当日发布成完整版本。调用方不传 ``tables``
    时保留纯日历语义，供目录型数据集使用。
    """
    from stocks.trading_calendar import (
        DATA_UPDATE_TIME,
        get_projected_days,
        get_published_calendar,
    )

    calendar = get_published_calendar()
    if not calendar:
        return None
    projected = get_projected_days()
    open_days = [
        day for day, is_open in calendar.items() if is_open and day not in projected
    ]
    if not open_days:
        return None

    now = datetime.now()
    candidate = now.date()
    if now.time() < DATA_UPDATE_TIME:
        candidate -= timedelta(days=1)
    eligible = [day for day in open_days if day <= candidate]
    if not eligible:
        return None
    calendar_latest = max(eligible)
    if not tables:
        return calendar_latest

    table_latest = [
        _latest_complete_table_date(conn, table, calendar_latest)
        for table in tables.values()
    ]
    if any(day is None for day in table_latest):
        return None
    latest = min(day for day in table_latest if day is not None)
    if latest < calendar_latest:
        logger.info(
            "[自动发布] 行情尚未完整，发布日期由 %s 回退到 %s（tables=%s）",
            calendar_latest, latest, list(tables.values()),
        )
    return latest


def _catalog_coverage_end(conn, tables: tuple, *, column: str = "date") -> date:
    """返回目录型数据集各业务时间序列的共同覆盖终点。

    目录型数据集包含维表、财务和行业等不同粒度。交易日历的 latest 只代表
    “市场理论上已经收盘”，不能证明每张业务表都已更新到那天。这里逐表读取真实
    ``max(column)``，再取最小值，保证顶层 coverage.end 对所有被声明的序列都成立。
    没有任何可观测日期的组件不能发布，避免把空表或纯快照冒充有覆盖的数据集。

    财务要传 ``column="visible_date"``：报告期 date 只说明报表覆盖到哪一期，
    真正能用于回测的是“这期报告从哪天起可见”。用 date 会把 coverage.end
    虚报早一个季度，让消费方误以为回测只能跑到上一季度末。
    """
    if not tables:
        raise QualityCheckError("目录型数据集必须声明 coverage_end_tables")
    column = _require_identifier(column, "coverage column")

    latest_dates = []
    for table in tables:
        table = _require_identifier(table, "coverage table")
        rows = conn.execute(f"SELECT max({column}) FROM default.{table}") or []
        if not rows or len(rows[0]) < 1 or rows[0][0] is None:
            raise QualityCheckError(f"{table} 没有可观测的业务日期，无法声明覆盖终点")
        latest_dates.append(_coerce_trading_date(rows[0][0]))
    return min(latest_dates)


def _progress_has_dataset(progress, dataset_id: str) -> bool:
    """只在 reporter 已登记该数据集时更新进度。

    旧快照/旧调用方只有叶子进度项，组合包是后加的一项；直接调用
    ``start_dataset`` 会因 ``_dataset()`` 抛 KeyError，把整轮发布拖垮。
    """
    if progress is None:
        return False
    try:
        return any(
            item.get("datasetId") == dataset_id
            for item in progress.snapshot().get("datasets", [])
        )
    except Exception:
        logger.debug("[自动发布] 进度快照不可读，跳过 %s 的阶段更新", dataset_id,
                     exc_info=True)
        return False


def _sync_published(record, manifest: dict, *, reason: str = "",
                    reused: bool = False,
                    progress=None) -> dict:
    """同步 Helix，并让顶层状态如实反映远端是否已经 ready。"""
    active_progress = (
        progress if _progress_has_dataset(progress, record.dataset_id) else None
    )
    if active_progress is not None:
        active_progress.start_dataset(
            record.dataset_id, "helix_sync", "正在登记并发布到 Helix",
        )
    try:
        registration = sync_manifest(manifest)
    except Exception as exc:  # local immutable publication remains authoritative
        logger.warning("[自动发布] %s@%s 远端同步异常: %s",
                       record.dataset_id, record.version, exc)
        registration = {"status": "failed", "reason": "远端同步异常，已保留本地发布"}

    registration_status = str(registration.get("status", "failed"))
    if registration_status in {"published", "already_published"}:
        status = "unchanged" if reused else "published"
    elif registration_status in {"blocked", "failed", "conflict"}:
        status = registration_status
    else:
        status = "failed"

    payload = {
        "status": status,
        "localStatus": "published",
        "version": record.version,
        "manifestHash": record.manifest_hash,
        "manifestPath": record.manifest_path,
        "registration": registration,
    }
    effective_reason = reason
    if status in {"blocked", "failed", "conflict"} and registration.get("reason"):
        effective_reason = registration["reason"]
    if effective_reason:
        payload["reason"] = effective_reason
    if active_progress is not None:
        remote_progress_status = (
            "success"
            if registration_status in {"published", "already_published"}
            else "failed"
        )
        active_progress.finish_dataset(
            record.dataset_id,
            "helix_sync",
            status=remote_progress_status,
            message=registration.get("reason") or registration_status,
            detail={"registrationStatus": registration_status},
        )
        active_progress.set_dataset_version(
            record.dataset_id,
            version=record.version,
        )
    return payload


# 组合包的发布口径：只有这三类结果代表「成员本轮不可用」。
# skipped 且本地已有已发布版本时仍可冻结旧版本，但不会产生新的组合版本。
COMPOSITE_FAILURE_STATUSES = {"failed", "blocked", "conflict"}


def _composite_skip_reason(failed, missing, required_ids) -> str:
    parts = []
    if failed:
        parts.append(f"组成数据集失败: {sorted(failed)}")
    if missing:
        parts.append(
            "本轮未覆盖全部成员，需要 "
            + ", ".join(sorted(required_ids))
            + f"；缺少 {sorted(missing)}"
        )
    return "；".join(parts) or "组合数据集未发布"


def _latest_required_member_manifests(conn, component_results):
    """按本轮版本优先、否则取本地最新叶子版本，读回六个成员 Manifest。

    只读已发布的不可变原文，不重建 Manifest：hash 覆盖 generatedAt，重建会
    得到不同 hash，组合包就会冻结一个根本不存在的成员版本。
    """
    manifests = []
    missing = []
    for dataset_id in sorted(REQUIRED_BUNDLE_MEMBERS):
        version = str(
            (component_results.get(dataset_id) or {}).get("version") or ""
        ).strip()
        record = find_published(conn, dataset_id, version) if version else None
        if record is None:
            candidates = [
                item for item in list_published(conn, dataset_id)
                if item.storage_mode != BUNDLE_STORAGE_MODE
            ]
            record = candidates[0] if candidates else None
        if record is None:
            missing.append(dataset_id)
            continue
        manifest = read_published_manifest(record)
        if manifest.get("datasetId") != dataset_id:
            raise PublishError(
                f"组合成员版本表与 Manifest 不一致: {dataset_id}@{record.version}"
            )
        manifests.append(manifest)
    if missing:
        raise PublishError(f"组合数据集缺少已发布成员: {sorted(missing)}")
    return manifests


def _member_signature(members) -> tuple:
    """组合身份 = 六个成员的 (ID, 版本, hash)，与生成时间无关。

    叶 Manifest 用 ``releaseVersion``，组合成员条目用 ``version``，两种来源
    都要能算出同一个签名，否则「成员未变则复用」会失效。
    """
    return tuple(sorted(
        (
            str(item.get("datasetId", "")),
            str(item.get("version") or item.get("releaseVersion") or ""),
            str(item.get("manifestHash", "")),
        )
        for item in members
    ))


def find_matching_bundle(conn, manifests):
    """找到成员身份完全一致的历史组合版本；返回 (record, bundle) 或 (None, None)。"""
    expected = _member_signature(manifests)
    for record in list_published(conn, COMPOSITE_DATASET_ID):
        if record.storage_mode != BUNDLE_STORAGE_MODE:
            continue
        try:
            bundle = read_published_bundle(record)
        except (PublishError, ManifestError) as exc:
            logger.warning(
                "[自动发布] 忽略不可读的历史组合版本 %s: %s", record.version, exc,
            )
            continue
        if _member_signature(bundle.get("members", [])) == expected:
            return record, bundle
    return None, None


def _available_bundle(conn, manifests):
    """生成一份尚未占用版本的组合清单；成员同日变化时追 -v2、-v3……。

    ``build_dataset_bundle`` 固定产出 ``YYYY-MM-DD-b1``，而版本不可变。若同日
    已有不同成员集合的组合版本，直接发布会撞 VersionAlreadyPublished 并把整轮
    发布判为失败；这里改写 releaseVersion 并重算 bundleHash，绝不覆盖旧文件。
    """
    bundle = build_dataset_bundle(manifests)
    # 修订号从已生成 bundle 的版本号派生，保证同一份产物的日期前缀一致
    base_version = bundle["releaseVersion"].rsplit("-b1", 1)[0]
    for revision in range(2, 10):
        existing = find_published(
            conn, COMPOSITE_DATASET_ID, bundle["releaseVersion"],
        )
        if existing is None:
            return bundle
        if existing.manifest_hash == bundle["bundleHash"]:
            # 完全相同：交给 find_matching_bundle 复用，不新建版本
            return None
        bundle["releaseVersion"] = f"{base_version}-b{revision}"
        bundle["bundleHash"] = dataset_bundle_hash(bundle)
    raise PublishError("组合数据集同日修订版本已到 b9，拒绝继续追号")


def publish_composite_dataset(component_results, progress=None) -> dict:
    """叶子数据集发布结束后生成/复用不可变组合清单，并同步 Helix。

    组合包不复制任何行情表，只冻结各成员的 datasetId + version + hash。
    成员失败、被阻断、冲突，或本轮只发布了部分数据集时，一律不生成新版本。
    """
    from db.db_pool import get_conn, put_conn

    component_results = component_results or {}
    failed = sorted(
        dataset_id for dataset_id, result in component_results.items()
        if (result or {}).get("status") in COMPOSITE_FAILURE_STATUSES
    )
    required_ids = set(REQUIRED_BUNDLE_MEMBERS)
    missing = sorted(required_ids - set(component_results))
    if failed or missing:
        return _finish_progress_dataset(
            progress,
            COMPOSITE_DATASET_ID,
            {
                "status": "skipped",
                "reason": _composite_skip_reason(failed, missing, required_ids),
            },
        )

    try:
        conn = get_conn()
    except Exception as exc:
        return _finish_progress_dataset(
            progress,
            COMPOSITE_DATASET_ID,
            {"status": "skipped", "reason": f"无法连接 ClickHouse: {exc}"},
        )

    active_progress = (
        progress
        if _progress_has_dataset(progress, COMPOSITE_DATASET_ID) else None
    )
    try:
        if active_progress is not None:
            active_progress.start_dataset(
                COMPOSITE_DATASET_ID, "manifest", "正在构建并登记组合数据包",
            )
        manifests = _latest_required_member_manifests(conn, component_results)
        record, existing_bundle = find_matching_bundle(conn, manifests)
        reused = record is not None
        if reused:
            bundle = existing_bundle
            reason = f"六个成员版本未变化，复用组合版本 {record.version}"
        else:
            bundle = _available_bundle(conn, manifests)
            if bundle is None:
                # 与并发发布者产出的版本完全一致，再查一次即可复用
                record, bundle = find_matching_bundle(conn, manifests)
                reused = record is not None
                reason = "六个成员版本未变化，复用组合版本"
                if record is None:
                    raise PublishError("组合版本已存在但无法读回，拒绝覆盖")
            else:
                record = publish_dataset_bundle(conn, bundle)
                reason = ""
        if active_progress is not None:
            active_progress.finish_dataset(
                COMPOSITE_DATASET_ID, "manifest", status="success",
                message=f"组合清单 {record.version} 已落盘",
                detail={
                    "bundleHash": record.manifest_hash,
                    "manifestPath": record.manifest_path,
                    "reused": reused,
                },
            )
        result = _sync_published(
            record, bundle, reason=reason, reused=reused, progress=progress,
        )
        result["artifactType"] = "dataset_bundle"
        result["memberCount"] = len(bundle["members"])
        return _finish_progress_dataset(progress, COMPOSITE_DATASET_ID, result)
    except VersionAlreadyPublished as exc:
        # 并发发布：不覆盖对方产物，本轮安静跳过，下一轮会复用它。
        logger.info("[自动发布] 组合版本已被并发发布: %s", exc)
        return _finish_progress_dataset(
            progress,
            COMPOSITE_DATASET_ID,
            {"status": "skipped", "reason": str(exc)},
        )
    except Exception as exc:
        logger.exception("[自动发布] 组合数据集发布失败")
        error = classify_publish_error(
            exc, dataset_id=COMPOSITE_DATASET_ID, stage="manifest",
        )
        return _finish_progress_dataset(
            progress,
            COMPOSITE_DATASET_ID,
            {"status": "failed", "reason": str(exc), "error": error},
            error=error,
        )
    finally:
        put_conn(conn)


def auto_publish_dataset(dataset_id: str = DEFAULT_DATASET_ID,
                         tables: Optional[dict] = None,
                         coverage_start: date = DEFAULT_COVERAGE_START,
                         market: str = "CN_A_SHARE",
                         skip_when_empty: bool = False,
                         component_tables: Optional[dict] = None,
                         coverage_end_tables: Optional[tuple] = None,
                         backtest_daily_execution: bool = True,
                         point_in_time: Optional[dict] = None,
                         structure_catalog: Optional[dict] = None,
                         progress=None) -> dict:
    """构建并发布一个新版本的 Manifest。

    Returns:
        {"status": "published"|"unchanged"|"blocked"|"failed"|"conflict"|"skipped", ...}

    Raises:
        PublishError / QualityCheckError: 质量不达标或发布失败（需人工介入）
    """
    from db.db_pool import get_conn, put_conn

    if backtest_daily_execution:
        tables = dict(tables or DEFAULT_TABLES)
        component_tables = None
        coverage_end_tables = None
    else:
        if tables is not None:
            raise ValueError("非回测数据集不能提供 tables，请使用 component_tables")
        if not component_tables:
            raise ValueError("非回测数据集必须提供 component_tables")
        if not coverage_end_tables:
            raise ValueError("非回测数据集必须提供 coverage_end_tables")
        tables = None

    if progress is not None:
        progress.start_dataset(
            dataset_id, "coverage", "正在检查连接、交易日历和覆盖日期",
        )

    # 取连接本身也可能失败（ClickHouse 未启动）。数据源不可用属正常状态，
    # 不应让每日任务报错——否则会产生无意义的失败记录与告警噪音。
    try:
        conn = get_conn()
    except Exception as exc:
        reason = f"无法连接 ClickHouse: {exc}"
        logger.info("[自动发布] 跳过: %s", reason)
        return _finish_progress_dataset(
            progress, dataset_id, {"status": "skipped", "reason": reason},
        )

    try:
        # 空表（如 ETF 首次回填前）属「数据未就绪」，安静跳过而不是报失败
        if skip_when_empty and backtest_daily_execution:
            try:
                rows = conn.execute(f"SELECT count() FROM default.{tables['none']}")
                if not rows or not rows[0][0]:
                    reason = f"{tables['none']} 尚无数据"
                    logger.info("[自动发布] %s 跳过: %s", dataset_id, reason)
                    return _finish_progress_dataset(
                        progress, dataset_id,
                        {"status": "skipped", "reason": reason},
                    )
            except Exception:
                # 判断不了是否为空就继续，交给质量检查兜底
                logger.debug("[自动发布] %s 空表检查失败", dataset_id, exc_info=True)

        try:
            latest = _latest_complete_trading_date(conn, tables=tables)
        except Exception as exc:
            # 日历未就绪属正常状态（如尚未首次同步），安静跳过
            reason = f"交易日历不可用: {exc}"
            logger.info("[自动发布] 跳过: %s", reason)
            return _finish_progress_dataset(
                progress, dataset_id, {"status": "skipped", "reason": reason},
            )

        if latest is None:
            reason = "交易日历无已发布快照"
            logger.info("[自动发布] 跳过: %s", reason)
            return _finish_progress_dataset(
                progress, dataset_id, {"status": "skipped", "reason": reason},
            )

        if backtest_daily_execution:
            coverage_end = latest
        elif dataset_id == FINANCIAL_DATASET_ID:
            # 财务终点取可见日而非报告期：报告期只到 9/30 时，10 月底披露的
            # 三季报其实已经可用。visible_date 可能已指向下一交易日（盘后
            # 披露），所以再用 latest 夹一次，避免声明未来覆盖。
            coverage_end = min(
                latest,
                _catalog_coverage_end(conn, coverage_end_tables, column="visible_date"),
            )
        else:
            coverage_end = _catalog_coverage_end(conn, coverage_end_tables)
        if progress is not None:
            progress.set_dataset_version(
                dataset_id, coverage_end=coverage_end,
            )
            progress.finish_dataset(
                dataset_id, "coverage", status="success",
                message=f"覆盖区间 {coverage_start.isoformat()} ~ {coverage_end.isoformat()}",
                detail={
                    "coverageStart": coverage_start.isoformat(),
                    "coverageEnd": coverage_end.isoformat(),
                },
            )
        if structure_catalog is None:
            structure_catalog = collect_structure_catalog(conn)
        elif not isinstance(structure_catalog, dict):
            raise DdlIntrospectionError("structure_catalog 必须是结构目录对象")
        elif structure_catalog.get("database") != "default":
            raise DdlIntrospectionError(
                "structure_catalog 的数据库与自动发布目标 default 不一致"
            )
        base_version = latest.isoformat()
        # 不做版本冻结：执行角色直接映射到物理基表，回测读当前滚动视图。
        execution_mappings = base_execution_mappings(
            tables=tables,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
        )
        adjustment_sources = (
            base_adjustment_sources(tables) if backtest_daily_execution else None
        )
        if progress is not None:
            progress.start_dataset(
                dataset_id, "version", "正在选择不可变发布版本",
            )
        version, existing, existing_manifest = _select_release_version(
            conn,
            dataset_id=dataset_id,
            base_version=base_version,
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            market=market,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            structure_catalog=structure_catalog,
            point_in_time=point_in_time,
            execution_mappings=execution_mappings,
        )
        if progress is not None:
            progress.set_dataset_version(dataset_id, version=version)
            progress.finish_dataset(
                dataset_id,
                "version",
                status="success",
                message=(
                    f"复用已有版本 {version}"
                    if existing is not None else f"计划发布 {version}"
                ),
                detail={
                    "version": version,
                    "reused": existing is not None,
                },
            )
        if existing is not None:
            reason = f"{dataset_id}@{version} 本地已发布且与当前配置一致，仅同步 Helix"
            logger.info("[自动发布] %s", reason)
            return _finish_progress_dataset(
                progress,
                dataset_id,
                _sync_published(
                    existing,
                    existing_manifest,
                    reason=reason,
                    reused=True,
                    progress=progress,
                ),
            )

        # 不做版本冻结：只记录表名、覆盖日期与 hash。回测读当前滚动视图，
        # 已发布版本不承诺严格可重放（数据被 merge 后旧版本本就查不回来）。
        spec = DatasetSpec(
            dataset_id=dataset_id,
            release_version=version,
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            market=market,
            storage_mode="current_view",
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            point_in_time=point_in_time,
            execution_mappings=execution_mappings,
            adjustment_sources=adjustment_sources,
        )

        if progress is not None:
            progress.start_dataset(dataset_id, "quality", "正在执行质量门禁")
        if backtest_daily_execution:
            report = check_dataset_quality(
                conn, spec.tables, spec.coverage_start, spec.coverage_end,
                database=spec.database,
            )
        else:
            component_names = [
                table
                for names in spec.component_tables.values()
                for table in names
            ]
            report = check_catalog_component_quality(
                conn, component_names, database=spec.database,
            )
        # 定时任务无人值守，质量不达标一律拒绝（不提供强制发布开关）
        assert_publishable(report, allow_failed=False)
        if progress is not None:
            progress.finish_dataset(
                dataset_id,
                "quality",
                status="success" if report.status == "passed" else "warning",
                message=f"质量状态 {report.status}",
                detail={
                    "status": report.status,
                    "tableCount": len(report.row_counts or {}),
                    "issueCount": len(report.issues or []),
                },
            )

        if progress is not None:
            progress.start_dataset(dataset_id, "manifest", "正在构建并落盘 Manifest")
        manifest = build_manifest(
            conn,
            spec,
            quality_report=report,
            structure_catalog=structure_catalog,
        )
        record = publish_manifest(conn, manifest)
        if progress is not None:
            progress.finish_dataset(
                dataset_id,
                "manifest",
                status="success",
                message="Manifest 已写入不可变版本目录",
                detail={
                    "manifestHash": record.manifest_hash,
                    "manifestPath": record.manifest_path,
                },
            )
    except VersionAlreadyPublished as exc:
        # 并发情况下另一进程刚发布同版本：读取其不可变原文并继续远端同步。
        existing = find_published(conn, dataset_id, version)
        if existing is None:
            logger.info("[自动发布] 并发发布后仍查不到版本: %s", exc)
            return _finish_progress_dataset(
                progress, dataset_id,
                {"status": "skipped", "reason": str(exc)},
            )
        manifest = read_published_manifest(existing)
        if progress is not None:
            progress.finish_dataset(
                dataset_id,
                "manifest",
                status="warning",
                message="并发发布已存在，复用不可变版本",
            )
        return _finish_progress_dataset(
            progress,
            dataset_id,
            _sync_published(
                existing, manifest, reason=str(exc), progress=progress,
            ),
        )
    except (QualityCheckError, DdlIntrospectionError, PublishError) as exc:
        logger.error("[自动发布] 失败: %s", exc)
        raise
    finally:
        put_conn(conn)

    published_manifest = read_published_manifest(record)
    logger.info("[自动发布] 已发布 %s@%s hash=%s",
                record.dataset_id, record.version, record.manifest_hash)
    return _finish_progress_dataset(
        progress,
        dataset_id,
        _sync_published(record, published_manifest, progress=progress),
    )


def auto_publish_all(dataset_ids=None, progress=None) -> dict:
    """并发发布所有登记的数据集，单个失败不影响其它。

    Returns:
        {dataset_id: auto_publish_dataset() 的返回值}
    """
    from db.db_pool import get_conn, put_conn

    allowed_ids = {spec["dataset_id"] for spec in AUTO_PUBLISH_DATASETS}
    if dataset_ids is None:
        selected_ids = set(allowed_ids)
    else:
        selected_ids = set(dataset_ids)
        unknown = selected_ids - allowed_ids
        if unknown:
            raise ValueError(f"未知数据集: {sorted(unknown)}")
    selected_specs = [
        spec for spec in AUTO_PUBLISH_DATASETS
        if spec["dataset_id"] in selected_ids
    ]

    if progress is not None:
        progress.start_global("prepare", "正在准备发布配置与 ClickHouse 目标")
        progress.finish_global(
            "prepare",
            status="success",
            message=f"已选择 {len(selected_specs)} 个发布数据集",
            detail={"datasetIds": [
                spec["dataset_id"] for spec in selected_specs
            ]},
        )

    # 六个 Manifest 必须记录同一次发布时刻的库结构。这里只取一次完整快照，
    # 后续由各数据集复用；快照失败时退回各数据集自行获取，保持原有可服务性。
    shared_catalog = None
    conn = None
    if progress is not None:
        progress.start_global("structure_snapshot", "正在读取共享数据库结构")
    try:
        conn = get_conn()
        shared_catalog = collect_structure_catalog(conn)
    except Exception as exc:
        logger.warning("[自动发布] 共享结构目录快照失败，将按数据集重试: %s", exc)
        if progress is not None:
            progress.finish_global(
                "structure_snapshot",
                status="warning",
                message="共享结构快照失败，数据集将各自读取",
            )
    finally:
        if conn is not None:
            put_conn(conn)
    if progress is not None and shared_catalog is not None:
        progress.finish_global(
            "structure_snapshot",
            status="success",
            message=f"已读取 {len(shared_catalog.get('objects', []))} 个结构对象",
            detail={"objectCount": len(shared_catalog.get("objects", []))},
        )

    def run_dataset(spec):
        kwargs = dict(spec)
        kwargs["structure_catalog"] = shared_catalog
        kwargs["progress"] = progress
        try:
            result = auto_publish_dataset(**kwargs)
            return _finish_progress_dataset(
                progress, spec["dataset_id"], result,
            )
        except Exception as exc:
            # 单个数据集失败（质量不达标等）不应阻断另一个数据集的发布；
            # 失败原因在 auto_publish_job 里汇总成 failed 状态。
            logger.exception("[自动发布] %s 失败", spec["dataset_id"])
            error = classify_publish_error(
                exc, dataset_id=spec["dataset_id"],
            )
            result = {
                "status": "failed",
                "reason": str(exc),
                "error": error,
            }
            return _finish_progress_dataset(
                progress, spec["dataset_id"], result, error=error,
            )

    results = {}
    started = time.perf_counter()
    worker_count = min(AUTO_PUBLISH_MAX_WORKERS, max(1, len(selected_specs)))
    with ThreadPoolExecutor(
        max_workers=worker_count,
        thread_name_prefix="dataset-publish",
    ) as executor:
        futures = [
            (spec["dataset_id"], executor.submit(run_dataset, spec))
            for spec in selected_specs
        ]
        for dataset_id, future in futures:
            result = future.result()
            results[dataset_id] = result
            logger.info(
                "[自动发布] 数据域完成 dataset=%s status=%s",
                dataset_id,
                result.get("status"),
            )
    # 组合包必须等所有叶子都结束才能冻结成员版本；并发阶段仍在写版本表时
    # 读到的会是上一轮版本。它是派生产物，任何异常都不能把叶子数据集的成功
    # 结果改判成整轮失败，但仍要在进度里留下第七项结果。
    try:
        results[COMPOSITE_DATASET_ID] = publish_composite_dataset(
            results, progress=progress,
        )
    except Exception as exc:
        logger.exception("[自动发布] 组合数据集步骤异常")
        results[COMPOSITE_DATASET_ID] = _finish_progress_dataset(
            progress,
            COMPOSITE_DATASET_ID,
            {"status": "skipped", "reason": f"组合数据集步骤异常: {exc}"},
        )
    logger.info(
        "[自动发布] 本轮完成 datasets=%s elapsed=%.2fs",
        len(results),
        time.perf_counter() - started,
    )
    if progress is not None:
        progress.start_global("summary", "正在汇总本轮发布结果")
        failed_statuses = {"failed", "blocked", "conflict"}
        success_statuses = {"published", "unchanged", "skipped"}
        failed_count = sum(
            result.get("status") in failed_statuses
            for result in results.values()
        )
        success_count = sum(
            result.get("status") in success_statuses
            for result in results.values()
        )
        if failed_count and success_count:
            overall_status = "partial_failure"
        elif failed_count:
            overall_status = "failed"
        elif results and all(
            result.get("status") == "skipped" for result in results.values()
        ):
            overall_status = "skipped"
        else:
            overall_status = "success"
        progress.finish_global(
            "summary",
            status="success" if not failed_count else "warning",
            message=(
                f"本轮完成：成功 {success_count}，失败 {failed_count}"
            ),
            detail={
                "successCount": success_count,
                "failedCount": failed_count,
                "overallStatus": overall_status,
            },
        )
        progress.finish(overall_status, "数据集发布完成")
    return results


def auto_publish_job(dataset_ids=None):
    """调度器任务入口：执行自动发布，异常不外抛。

    调度器会把异常记为任务失败，但「数据未就绪」不应表现为失败，故此处统一
    捕获并返回说明；真正的发布失败（质量不达标等）记录为 error 日志。
    """
    selected_specs = [
        spec for spec in AUTO_PUBLISH_DATASETS
        if dataset_ids is None or spec["dataset_id"] in set(dataset_ids)
    ]
    # 组合包是本轮最后一个逻辑进度项，但不加入 AUTO_PUBLISH_DATASETS：
    # 它没有自己的 ClickHouse 质量门禁，只在叶子数据集结束后汇总。
    reporter_specs = list(selected_specs) + [composite_progress_spec()]
    reporter = PublishProgressReporter(
        current_task_run_id.get(),
        reporter_specs,
        persist=current_task_run_id.get() is not None,
    )
    results = auto_publish_all(
        dataset_ids=dataset_ids,
        progress=reporter,
    )
    failed = [
        f"{dataset_id}={result.get('status')}: {result.get('reason')}"
        for dataset_id, result in results.items()
        if result.get("status") in {"failed", "blocked", "conflict"}
    ]
    if failed:
        return f"failed: {'; '.join(failed)}"
    return "; ".join(
        f"{dataset_id}={result.get('status')}:{result.get('version') or result.get('reason') or ''}"
        for dataset_id, result in results.items()
    )

# 注：本模块只提供「如何发布」，不负责「何时发布」的注册。
# 每日 07:00 的调度注册统一在 stocks/tasks/scheduler.py 的
# register_schedules 中（与交易日历同步并列），
# 避免两处各自注册导致名称/时间漂移。
