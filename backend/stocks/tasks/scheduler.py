"""轻量调度配置：把内置计划注册到 scheduler_light，并执行配置型计划。

## 两层职责

- ``register_schedules`` 在启动时（stocks/apps.py）调用，把**内置固定计划**
  （交易日历同步、数据集发布、数据巡检、巡检清理、申万指数、ETF 日线）写进
  ScheduledJob 表，并确保默认的配置型计划存在。
- ``run_config_job`` 由调度器按计划调用，按配置 ID 生成对应的数据更新任务。

## 存储边界

调度定义只有一处真相源：SQLite 的 ``scheduled_jobs`` 表。配置型计划（CFG_*）
原先定义在 MongoDB 的 schedule_configs 集合，启动时复制一份到这里，于是
「计划任务」页读 Mongo、「任务状态」页读本表，两边可以对不上；现在统一到本表，
读写逻辑见 ``stocks/schedule_configs.py``。MongoDB 已于 2026-10-20 整体下线，
任务队列也迁到了 SQLite 的 ``tasks`` 表。
"""
import logging
from datetime import datetime

from db.db_pool import get_conn, put_conn

logger = logging.getLogger(__name__)

# 内置固定计划：(名称, 函数路径, 每日触发时刻)
#
# 这些计划没有配置型计划的参数，注册时即写死；顺序即注册顺序，日志里便于对照。
# 时间点的先后都有依赖关系，不要随手调整：
#   03:00 清理巡检旧记录，赶在当天巡检之前腾空间；
#   06:00 同步交易日历，后续所有「是否交易日」判断都依赖它；
#   06:30 同步股票基础信息，选股器读的 stock_info_v 靠它；
#   07:00 发布数据集 Manifest，必须排在日历同步之后；
#   15:20 停牌名单，赶在 16:30 逐股兜底之前，跳过当日停牌的股票；
#   15:40 停牌历史回填，用行情缺口补齐没有观测覆盖的历史日期；
#   17:00 数据巡检，排在行情更新（16:30）之后，才拿得到当日数据；
#   18:00 申万指数、18:20 申万行业拥挤度、19:30 ETF 复权因子、21:00 申万行业分类
#         （后两者仅周六真跑），错开彼此，避免同一时段打满数据源。
#   18:30 ETF、19:00 复权因子、20:00 财务数据、20:30 指数成份是**配置型**计划
#         （CFG_*，见 stocks/schedule_configs.py），不在这张表里：它们到点只生成
#         任务入队，由任务队列消费。
BUILTIN_SCHEDULES = (
    ("INTEGRITY_PRUNE", "stocks.tasks.IntegrityScanTask:integrity_prune_job", "03:00:00"),
    # 归档/装载工作目录回收：只删终态且过保留期的 job 目录，防止
    # backup_exports 无限增长（2026-11-18 曾堆到 234 个目录约 101 GiB）。
    ("ARCHIVE_WORKSPACE_PRUNE", "stocks.archive_workspace_cleanup:archive_workspace_cleanup_job", "03:30:00"),
    ("TRADING_CALENDAR_SYNC", "stocks.tasks.trading_calendar.sync_trading_calendar_job", "06:00:00"),
    # 股票基础信息：QWeSDK 选股器读 stock_info_v，之前只在缓存未命中时才写库
    ("STOCK_INFO_SYNC", "stocks.tasks.stock_info_sync:stock_info_sync_job", "06:30:00"),
    ("DATASET_AUTO_PUBLISH", "stocks.dataset_auto_publish:auto_publish_job", "07:00:00"),
    ("INTEGRITY_SCAN", "stocks.tasks.IntegrityScanTask:integrity_scan_job", "17:00:00"),
    # 无成交名单：收盘后采集当日全市场事实，作为停牌与真缺口的判定依据
    ("SYNC_STOCK_NO_TRADE", "stocks.tasks.stock_no_trade:sync_stock_no_trade_job", "15:10:00"),
    # 停牌名单：新浪实时行情识别「当天零成交」的股票，并拉东财在册事件做
    # 交叉校验与字段补充。排在 16:30 逐股兜底之前，好让那一轮一开始就跳过
    # 停牌股，不再产生注定失败的任务。
    ("SYNC_STOCK_SUSPENSION", "stocks.tasks.stock_suspension:sync_stock_suspension_job", "15:20:00"),
    # 停牌历史回填：东财停复牌公告是权威事件源，但 T+1 滞后，只补到昨天；
    # 当天由 15:20 的新浪观测负责。排在 15:20 之后、17:00 巡检之前。
    ("BACKFILL_STOCK_SUSPENSION", "stocks.eastmoney_suspension:backfill_suspension_job", "15:40:00"),
    # 全市场快照的装载恢复：只重提 ready/load_failed 批次，不重新取数。
    # 排在快照（15:45）与 16:30 逐股兜底之间，让没提交成功的批次还有机会入库。
    ("SPOT_SNAPSHOT_RECOVER", "stocks.tasks.spot_snapshot_update:recover_job", "16:20:00"),
    ("SW_INDEX_SYNC", "stocks.tasks.sw_akshare_update:sw_akshare_job", "18:00:00"),
    # 申万行业拥挤度：依赖当日 stock_daily 已落库，排在 18:00 申万指数之后，
    # 避免与指数抓取同时打满 ClickHouse。全量重算约 8 秒，幂等可重跑。
    ("SW_CONGESTION_UPDATE", "stocks.tasks.sw_congestion_update:sw_congestion_job", "18:20:00"),
    # ETF 复权因子：依赖 etf_daily 的收盘价，排在 ETF 日线更新之后；同样周六为主
    ("ETF_FACTOR_SYNC", "stocks.tasks.etf_factors:etf_factor_sync_job", "19:30:00"),
    # 申万行业分类与三级成分股：成分半年调样、分类偶尔调整，任务内部只在周六真跑
    ("SW_CLASSIFICATION_SYNC", "stocks.tasks.maintenance_jobs:sw_classification_job", "21:00:00"),
)

# 集中存放所有配置型任务对象，便于后续扩展与维护
from stocks.tasks.incremental_update import IncrementalUpdateTask
from stocks.tasks.index_daily import IndexUpdateTask
from stocks.tasks.etf_update import EtfUpdateTask
from stocks.tasks.adjust_factor_update import AdjustFactorTask
from stocks.tasks.financial_update import FinancialDataTask
from stocks.tasks.index_components_update import IndexComponentsTask
from stocks.tasks.spot_snapshot_update import SpotSnapshotTask
tasks = {
    'STOCK_Update': IncrementalUpdateTask,
    'INDEX_Update': IndexUpdateTask,
    'ETF_Update': EtfUpdateTask,
    'ADJUST_FACTOR_Update': AdjustFactorTask,
    'FINANCIAL_DATA_Update': FinancialDataTask,
    'INDEX_COMPONENTS_Update': IndexComponentsTask,
    'SPOT_SNAPSHOT_Update': SpotSnapshotTask,
}


def _compute_next_run_for_daily(hhmmss: str) -> datetime:
    """根据 HH:MM:SS 计算下一次运行时间（本地时区）。

    实现已移至 stocks/scheduler_light.compute_next_run_for_daily，此处保留
    同名薄封装以兼容既有调用点。
    """
    from stocks.scheduler_light import compute_next_run_for_daily
    return compute_next_run_for_daily(hhmmss)


def run_config_job(config_id) -> bool:
    """轻量调度器执行函数：按配置 ID 生成对应的任务记录（入队，不直接执行）。

    参数与描述从 ScheduledJob 读——调度定义的唯一真相源是 SQLite，执行路径不再
    回查 MongoDB。
    """
    # 确保config_id是字符串类型，处理可能传入的列表情况
    if isinstance(config_id, list) and len(config_id) == 1:
        config_id = config_id[0]
    config_id = str(config_id)
    logger.info("[调度任务] 开始 config_id=%s", config_id)

    from stocks.schedule_configs import execution_context

    context = execution_context(config_id)
    if context is None:
        logger.warning("[调度任务] 配置不存在 config_id=%s（scheduled_jobs 表里没有 CFG_%s）",
                       config_id, config_id)
        return False
    params, task_desc = context

    if config_id not in tasks:
        logger.warning("[调度任务] 未知配置 config_id=%s params=%s", config_id, params)
        return False

    try:
        # 避免循环依赖，按需导入具体任务实现
        from stocks.tasks import QtasksOrm
    except Exception as e:
        logger.exception("[调度任务] 导入任务失败 config_id=%s error=%s", config_id, e)
        return False

    conn = None
    try:
        conn = get_conn()
        orm = QtasksOrm()
        task = tasks[config_id](orm)
        result = task.generate(task_type=config_id, task_desc=task_desc, params=params, conn=conn)
        generated = result.get("generated", 0) if isinstance(result, dict) else 0
        logger.info("[调度任务] 已生成任务 config_id=%s task_type=%s generated=%s",
                    config_id, config_id, generated)
        if generated:
            # 只入队不消费等于没更新：此前队列要人工在数据更新页启动，16:30 的计划
            # 每天只是把任务堆进表里。生成成功就顺手把消费线程拉起来（已在跑会跳过）。
            _ensure_queue_running(config_id, generated)
        return True
    except Exception as e:
        logger.exception("[调度任务] 执行失败 config_id=%s error=%s", config_id, e)
        return False
    finally:
        try:
            if conn:
                put_conn(conn)
        except Exception:
            pass


def _ensure_queue_running(config_id: str, generated: int) -> None:
    """生成任务后确保队列消费线程在跑。

    失败只记日志：任务已经入队，下次调度或人工启动仍能消费，不应因此把本次
    调度判为失败。
    """
    try:
        from stocks.tasks.QueueUpdateTask import _start_queue_update_thread

        result = _start_queue_update_thread()
        logger.info("[调度任务] 自动启动队列 config_id=%s generated=%d result=%s",
                    config_id, generated, result)
    except Exception:
        logger.exception("[调度任务] 自动启动队列失败 config_id=%s", config_id)


def register_schedules() -> int:
    """把内置计划与默认配置型计划写入 ScheduledJob 表，返回启用中的计划数。

    启动时调用一次（stocks/apps.py）。默认配置由
    ``stocks.schedule_configs.seed_defaults`` 保证存在，已存在的行保持用户改过
    的调度时间与启停状态不动。

    单个计划注册失败只记日志、不影响其余计划——否则一个坏配置会让整批定时任务
    静默缺席。
    """
    from stocks.scheduler_light import log_overdue_jobs, register_job
    from stocks.schedule_configs import seed_defaults
    from stocks.models import ScheduledJob

    seed_defaults()

    for name, func, hhmmss in BUILTIN_SCHEDULES:
        try:
            register_job(
                name=name,
                func=func,
                schedule_type="daily",
                next_run=_compute_next_run_for_daily(hhmmss),
                schedule_time=hhmmss,
                repeats=-1,
                enabled=True,
            )
        except Exception:
            logger.exception("[调度器] 注册内置计划失败 name=%s", name)

    count = ScheduledJob.objects.filter(enabled=True).count()
    logger.info("[调度器] 计划注册完成 enabled=%d", count)
    # 注册之后再检查：错过整轮的计划（进程停机、循环报错、next_run 被重算到
    # 下一时刻）在启动日志里留痕，避免又一次「静默跳过」。
    log_overdue_jobs()
    return count
