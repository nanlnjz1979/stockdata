from datetime import datetime, timedelta
from typing import Optional

from django.utils import timezone

from pathlib import Path
from django.conf import settings
import sys
import logging
from db.db_pool import get_conn, put_conn
# 动态引入项目根外的模块（data_pipeline, global_config）
project_root = Path(settings.BASE_DIR).parent
if str(project_root) not in sys.path:
    sys.path.append(str(project_root))

from backend.global_config import GlobalConfig

logger = logging.getLogger(__name__)

def _compute_next_run_for_daily(hhmmss: str) -> datetime:
    """根据 HH:MM:SS 计算下一次运行时间（本地时区）。

    实现已移至 stocks/scheduler_light.compute_next_run_for_daily，此处保留
    同名薄封装以兼容既有调用点。
    """
    from stocks.scheduler_light import compute_next_run_for_daily
    return compute_next_run_for_daily(hhmmss)


def _parse_schedule_time(val) -> tuple[datetime, str, int]:
    """
    解析 schedule_time，返回 (next_run, schedule_type, repeats)

    schedule_type 使用轻量调度器的取值（'daily' / 'once'），不再用 django-q 的
    单字符常量。

    - 每日固定时间（'1970-01-01 HH:MM:SS' 或 'HH:MM[:SS]'）-> daily, repeats=-1
    - 具体 datetime（一次性）-> once, repeats=1
    """
    if val is None:
        return (timezone.now() + timedelta(minutes=1), "once", 1)
    # datetime
    if hasattr(val, 'strftime'):
        dt = timezone.make_aware(val) if timezone.is_naive(val) else val
        # 如果是 1970-01-01，视为每日固定时间
        if dt.date() == datetime(1970, 1, 1).date():
            hhmmss = dt.strftime('%H:%M:%S')
            return (_compute_next_run_for_daily(hhmmss), "daily", -1)
        return (dt, "once", 1)

    s = str(val).strip()
    # 1970-01-01 HH:MM:SS 视为每日固定时间
    if s.startswith('1970-01-01 '):
        hhmmss = s.split(' ')[1]
        return (_compute_next_run_for_daily(hhmmss), "daily", -1)
    # HH:MM 或 HH:MM:SS
    if ':' in s and len(s) in (5, 8):
        if len(s) == 5:
            s = s + ':00'
        return (_compute_next_run_for_daily(s), "daily", -1)
    # 兜底：立即执行一次
    return (timezone.now() + timedelta(minutes=1), "once", 1)

# 集中存放所有任务对象，便于后续扩展与维护
from stocks.tasks.incremental_update import IncrementalUpdateTask
from stocks.tasks.DTBInstTradingTracker import DTBInstTradingTrackerTask
from stocks.tasks.index_daily import IndexUpdateTask
tasks = {
    'STOCK_Update': IncrementalUpdateTask,
    'LHB_InstituteTrack': DTBInstTradingTrackerTask,
    'INDEX_Update': IndexUpdateTask,
}
def run_config_job(config_id) -> bool:
    """django-q 执行函数：根据配置ID触发对应任务。"""
    # 确保config_id是字符串类型，处理可能传入的列表情况
    if isinstance(config_id, list) and len(config_id) == 1:
        config_id = config_id[0]
    config_id = str(config_id)
    logger.info("[调度任务] 开始 config_id=%s", config_id)
    import json
    try:
        # 避免循环依赖，按需导入具体任务实现
        from stocks.tasks import DownloadDailyTask, QtasksOrm, DTBInstTradingTrackerTask
        from db import get_mongo_conn, put_mongo_conn
    except Exception as e:
        logger.exception("[调度任务] 导入任务失败 config_id=%s error=%s", config_id, e)
        return False
    conn = None
    mongo_conn = None
    try:
        conn = get_conn()
        # 使用MongoDB连接初始化GlobalConfig
        mongo_conn = get_mongo_conn()
        gc = GlobalConfig(mongo_conn)
        cfg = gc.get_schedule_config(config_id) or {}
        params_raw = cfg.get('params')
        try:
            params = json.loads(params_raw) if isinstance(params_raw, str) else (params_raw or {})
        except Exception:
            params = {}
        task_desc = cfg.get('task_desc') or cfg.get('name') or config_id

        # 将任务写入 MongoDB 的 tasks 表，并执行实际逻辑
        orm = QtasksOrm()
        if config_id in tasks:
            task = tasks[config_id](orm)
            task.generate(task_type=config_id, task_desc=task_desc, params=params, conn=conn)
            logger.info("[调度任务] 已生成任务 config_id=%s task_type=%s", config_id, config_id)
            return True
        else:
            # 未知配置ID：仅记录日志
            logger.warning("[调度任务] 未知配置 config_id=%s params=%s", config_id, params)
            return False
    except Exception as e:
        logger.exception("[调度任务] 执行失败 config_id=%s error=%s", config_id, e)
        return False
    finally:
        try:
            if conn:
                put_conn(conn)
            if mongo_conn:
                put_mongo_conn(mongo_conn)
        except Exception:
            pass


def build_schedules_from_global_config() -> int:
    """读取 MongoDB 的 schedule_configs，注册到轻量调度器。返回处理的数量。

    原先注册到 django-q；改为写入 ScheduledJob 表，由 stocks/scheduler_light.py
    的调度线程执行。已停用的配置会被标记 enabled=False 而非删除，便于排查。
    """
    from stocks.scheduler_light import register_job

    mongo_conn = None
    try:
        from db import get_mongo_conn, put_mongo_conn
        mongo_conn = get_mongo_conn()
        gc = GlobalConfig(mongo_conn)
        cfgs = getattr(gc, '_schedule_configs', {}) or {}
        count = 0
        disabled_count = 0
        seen_names = set()
        for cfg_id, cfg in cfgs.items():
            enabled = cfg.get('enabled') in (1, '1', True, 'true', 't', 'yes', 'y')
            name = f"CFG_{cfg_id}"
            seen_names.add(name)
            if not enabled:
                disabled_count += 1
                try:
                    from stocks.models import ScheduledJob
                    ScheduledJob.objects.filter(name=name).update(enabled=False)
                except Exception:
                    logger.exception("[调度器] 停用计划失败 name=%s", name)
                continue

            schedule_time = cfg.get('schedule_time')
            next_run, schedule_type, repeats = _parse_schedule_time(schedule_time)
            try:
                register_job(
                    name=name,
                    func="stocks.tasks.scheduler.run_config_job",
                    schedule_type=schedule_type,
                    next_run=next_run,
                    repeats=repeats,
                    args=[cfg_id],
                    enabled=True,
                )
                logger.debug("[调度器] 已注册计划 name=%s", name)
            except Exception:
                logger.exception("[调度器] 注册计划失败 name=%s", name)
            count += 1

        # 交易日历每日同步
        calendar_name = "TRADING_CALENDAR_SYNC"
        seen_names.add(calendar_name)
        try:
            register_job(
                name=calendar_name,
                func="stocks.tasks.trading_calendar.sync_trading_calendar_job",
                schedule_type="daily",
                next_run=_compute_next_run_for_daily("06:00:00"),
                repeats=-1,
                enabled=True,
            )
            count += 1
        except Exception:
            logger.exception("[调度器] 注册交易日历同步失败")

        # 数据集 Manifest 自动发布。排在日历同步之后，确保日历已更新；
        # 已有同版本时任务自身会跳过，因此重复注册无副作用。
        publish_name = "DATASET_AUTO_PUBLISH"
        seen_names.add(publish_name)
        try:
            register_job(
                name=publish_name,
                func="stocks.dataset_auto_publish:auto_publish_job",
                schedule_type="daily",
                next_run=_compute_next_run_for_daily("07:00:00"),
                repeats=-1,
                enabled=True,
            )
            count += 1
        except Exception:
            logger.exception("[调度器] 注册数据集自动发布失败")

        logger.info("[调度器] 配置同步完成 enabled=%d disabled=%d", count, disabled_count)
        return count
    finally:
        try:
            if mongo_conn:
                put_mongo_conn(mongo_conn)
        except Exception:
            pass
