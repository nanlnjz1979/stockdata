"""stocks.tasks 包入口：统一导出任务基类、具体任务实现与轻量调度入口 run_config_job。"""
import logging

from .base import BaseTask
from .download_daily import DownloadDailyTask
from .tasksOrm import QtasksOrm
from .DTBInstTradingTracker import DTBInstTradingTrackerTask
from .incremental_update import IncrementalUpdateTask
from .index_daily import IndexDownloadTask, IndexUpdateTask
from .scheduler import run_config_job

logger = logging.getLogger(__name__)

# 任务监控函数原先在 task_monitor.py，与 views/taskview.py 是完全重复的实现；
# 已删除 task_monitor.py，统一以 views/taskview.py 为准（它才是路由实际调用的）。
__all__ = [
    "BaseTask",
    "DownloadDailyTask",
    "QtasksOrm",
    "DTBInstTradingTrackerTask",
    "IncrementalUpdateTask",
    "IndexDownloadTask",
    "IndexUpdateTask",
    'run_config_job',
]
