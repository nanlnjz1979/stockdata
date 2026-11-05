"""stocks.tasks 包入口：统一导出任务基类、具体任务实现与轻量调度入口 run_config_job。"""
import logging

from .base import BaseTask
from .download_daily import DownloadDailyTask
from .tasksOrm import QtasksOrm
from .incremental_update import IncrementalUpdateTask
from .index_daily import IndexDownloadTask, IndexUpdateTask
from .etf_update import EtfUpdateTask
from .adjust_factor_update import AdjustFactorTask
from .financial_update import FinancialDataTask
from .index_components_update import IndexComponentsTask
from .spot_snapshot_update import SpotSnapshotTask
from .scheduler import run_config_job
from .CsvInspectionTask import CsvInspectionTask

logger = logging.getLogger(__name__)

# 任务监控函数原先在 task_monitor.py，与 views/taskview.py 是完全重复的实现；
# 已删除 task_monitor.py，统一以 views/taskview.py 为准（它才是路由实际调用的）。
__all__ = [
    "BaseTask",
    "DownloadDailyTask",
    "QtasksOrm",
    "IncrementalUpdateTask",
    "IndexDownloadTask",
    "IndexUpdateTask",
    "EtfUpdateTask",
    "AdjustFactorTask",
    "FinancialDataTask",
    "IndexComponentsTask",
    'run_config_job',
    'CsvInspectionTask',
    "SpotSnapshotTask",
]

# 队列消费端按 task_type 构造任务对象。集中在这里而不是 QueueUpdateTask 里写
# 一串 if/elif：新增一种任务只要在这里登记一行，消费端不用改。
TASK_CLASSES = {
    DownloadDailyTask.taskID(): DownloadDailyTask,
    IncrementalUpdateTask.taskID(): IncrementalUpdateTask,
    IndexDownloadTask.taskID(): IndexDownloadTask,
    IndexUpdateTask.taskID(): IndexUpdateTask,
    EtfUpdateTask.taskID(): EtfUpdateTask,
    AdjustFactorTask.taskID(): AdjustFactorTask,
    FinancialDataTask.taskID(): FinancialDataTask,
    IndexComponentsTask.taskID(): IndexComponentsTask,
    SpotSnapshotTask.taskID(): SpotSnapshotTask,
}
