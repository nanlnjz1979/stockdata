"""stocks 应用的路由表。

路径同时服务前端页面与外部调用方（QWeSDK 数据接口、Helix 数据集登记）。
注意若干 path 复用同一个 View，靠 HTTP 方法与路径参数区分行为
（如 TaskListView、TaskItemView、DatasetVersion* 等）。
"""

from django.urls import path
from views.views import DataStatusView, UpdateStatusView, UpdateFullView, IncrementalTaskGenerateView, IndexFullGenerateView, IndexIncrementalGenerateView, QueueUpdatePauseView, QueueUpdateResumeView, QueueUpdateStopView
from stocks.tasks.QueueUpdateTask import QueueUpdateStartView
from views.task_list_view import TaskListView, TaskItemView
from views.sw_industry_api import SWIndustryDataAPI, SWIndustryClassificationAPI, SWThirdLevelIndustryCodesAPI, SWIndustryStocksSyncAPI
from views.integrity_views import DataIntegrityCheckView, CSVStdCheck, StockFormatStandardizationView
from views.integrity_scan_views import (
    IntegrityScanStartView,
    IntegrityScanStatusView,
    IntegrityScanCurrentView,
    IntegrityScanStopView,
    IntegrityRunsView,
    IntegrityRunDetailView,
    IntegrityRunExportView,
    IntegrityRunRepairView,
    IntegrityTrendView,
)
from views.taskview import TaskMonitorView, QTaskListView, ScheduleListView, RecentTasksView
from views.sw_index_api import SWIndexUpdateStartView, SWIndexUpdateStatusView, SWIndexUpdateStopView
from .data.daily import DailyDataView
from .data.index_daily import IndexDailyDataView, IndexDailySummaryView
from views.analysis_views import MarketOverviewView, IndustryRankingView, IndustryStocksView, StockFinancialsView
from .data.basic import StocksSHView, StocksSZView, StocksBJView
from .data.dragon_tiger import DragonTigerView
from views.heatmap import HeatmapDataView
from views.config_views import ScheduleConfigView, ScheduleApplyView
from views.restore_backup import GetRestoreStockFiles, RestoreStockData, RestoreStockAllData, MergeStockItem, MergeStockMergeStatus, RunDailyLoadPipeline
from views.adjust_factor_views import AdjustFactorUpdateView, AdjustFactorStatusView, AdjustFactorPauseView, AdjustFactorResumeView
from views.financial_data_views import FinancialDataUpdateView, FinancialDataStatusView, FinancialDataPauseView, FinancialDataResumeView
from views.index_components_views import IndexComponentsUpdateView, IndexComponentsStatusView, IndexComponentsPauseView, IndexComponentsResumeView, GetAllIndicesView
from views.trading_calendar_views import TradingCalendarView
from views.dataset_manifest_views import (
    DatasetRegistrationView,
    DatasetVersionDetailView,
    DatasetVersionListView,
)
# DefaultRouter 已移除：原注册的 stocks/basic、stocks/finance 随 StockBasic /
# StockFinance 模型一并删除，路由器已无任何注册项。
urlpatterns = [
    # 实时行情API已移除
    path('stocks/status', DataStatusView.as_view()),
    path('stocks/update/status', UpdateStatusView.as_view()),
    # UpdateRunView已移除
    path('stocks/update/full', UpdateFullView.as_view()),
    path('stocks/update/incremental/generate', IncrementalTaskGenerateView.as_view()),
    path('stocks/update/index/full', IndexFullGenerateView.as_view()),
    path('stocks/update/index/incremental', IndexIncrementalGenerateView.as_view()),

    path('stocks/update/queue/pause', QueueUpdatePauseView.as_view()),
    path('stocks/update/queue/resume', QueueUpdateResumeView.as_view()),
    path('stocks/update/queue/stop', QueueUpdateStopView.as_view()),
    path('stocks/update/queue/start', QueueUpdateStartView.as_view()),
    path('stocks/tasks/list', TaskListView.as_view()),
    path('stocks/tasks/retry', TaskListView.as_view()),
    path('stocks/tasks', TaskListView.as_view()),                       # 删除全部/按筛选(DELETE)
    path('stocks/tasks/<str:task_id>/retry', TaskItemView.as_view()),   # 单任务重试
    path('stocks/tasks/<str:task_id>', TaskItemView.as_view()),         # 单任务删除(DELETE)
    path('configs/schedule', ScheduleConfigView.as_view()),
    path('configs/schedule/apply', ScheduleApplyView.as_view()),  # 立即生效API
    
    #  任务监控相关API
    path('tasks/monitor', TaskMonitorView.as_view()),           # 任务统计
    path('tasks/list', QTaskListView.as_view()),                 # 任务列表
    path('tasks/schedules', ScheduleListView.as_view()),        # 调度任务列表
    path('tasks/recent', RecentTasksView.as_view()),            # 最近任务
    
    # 数据完整性检查相关API
    path('stocks/integrity/check', DataIntegrityCheckView.as_view()),  # 完整性检查统计和单股票检查
    path('stocks/format/standardization',  StockFormatStandardizationView.as_view() ),    # 这个替换成原来的

    path('stocks/integrity/csv_check', CSVStdCheck.as_view() ),    # CSV文件数据的格式标准化检查

    # 数据巡检（批量）：启动/进度/历史/趋势/导出
    path('stocks/integrity/scan/start', IntegrityScanStartView.as_view()),
    path('stocks/integrity/scan/status', IntegrityScanStatusView.as_view()),
    path('stocks/integrity/scan/current', IntegrityScanCurrentView.as_view()),
    path('stocks/integrity/scan/stop', IntegrityScanStopView.as_view()),
    path('stocks/integrity/runs', IntegrityRunsView.as_view()),
    path('stocks/integrity/runs/<int:run_id>', IntegrityRunDetailView.as_view()),
    path('stocks/integrity/runs/<int:run_id>/export', IntegrityRunExportView.as_view()),
    path('stocks/integrity/runs/<int:run_id>/repair', IntegrityRunRepairView.as_view()),
    path('stocks/integrity/trend', IntegrityTrendView.as_view()),
    
    #股票数据相关API，用来给qweshare的接口调用
    path('stocks/data/daily', DailyDataView.as_view()),# 日线数据
    path('stocks/trading-calendar', TradingCalendarView.as_view()),
    path('stocks/data/index/daily', IndexDailyDataView.as_view()),
    path('stocks/data/index/summary', IndexDailySummaryView.as_view()),
    path('stocks/data/basic/sh', StocksSHView.as_view()),# 上证基础数据
    path('stocks/data/basic/sz', StocksSZView.as_view()),# 深证基础数据
    path('stocks/data/basic/bj', StocksBJView.as_view()),# 北京基础数据
    # 龙虎榜数据相关API
    path('stocks/data/dragon_tiger', DragonTigerView.as_view()),# 龙虎榜列表数据
    path('stocks/data/heatmap', HeatmapDataView.as_view()),# 热力图数据
    path('stocks/analysis/market-overview', MarketOverviewView.as_view()),
    path('stocks/analysis/industries', IndustryRankingView.as_view()),
    path('stocks/analysis/industries/<str:industry_code>/stocks', IndustryStocksView.as_view()),
    path('stocks/analysis/stocks/<str:code>/financials', StockFinancialsView.as_view()),
    # 龙虎榜详细数据API已移除
    # 申万行业数据API
    path('stocks/sw/generate', SWIndustryDataAPI.as_view()),# 生成申万行业分类数据
    path('stocks/sw/classification', SWIndustryClassificationAPI.as_view()),# 查询申万行业分类数据
    path('stocks/sw/third_level_industry_codes', SWThirdLevelIndustryCodesAPI.as_view()),# 获取三级行业成分股
    path('stocks/sw/sync_industry_stocks', SWIndustryStocksSyncAPI.as_view()),# 同步申万三级股票分类

    # 申万指数数据抓取（akshare）
    path('stocks/sw/index/update', SWIndexUpdateStartView.as_view()),
    path('stocks/sw/index/status', SWIndexUpdateStatusView.as_view()),
    path('stocks/sw/index/stop', SWIndexUpdateStopView.as_view()),
    
      # 股票文件处理相关API

    path('restore/get_stock_files/', GetRestoreStockFiles.as_view()),
    path('restore/process/', RestoreStockData.as_view()),
    path('restore/process_all/', RestoreStockAllData.as_view()),

    path('restore/mergeItem/', MergeStockItem.as_view()),

    # 日线装载全链路：合并 daily_append -> 生成 all.csv -> 导入 ClickHouse
    path('restore/run_pipeline/', RunDailyLoadPipeline.as_view()),
    path('restore/pipeline/status', MergeStockMergeStatus.as_view()),

    # 复权因子更新API
    path('stocks/update/adjust_factor/start', AdjustFactorUpdateView.as_view()),# 更新复权因子
    path('stocks/update/adjust_factor/status', AdjustFactorStatusView.as_view()),# 获取复权因子更新状态
    path('stocks/update/adjust_factor/pause', AdjustFactorPauseView.as_view()),# 暂停复权因子更新
    path('stocks/update/adjust_factor/resume', AdjustFactorResumeView.as_view()),# 恢复复权因子更新
    
    # 金融数据更新API
    path('stocks/update/financial_data/start', FinancialDataUpdateView.as_view()),# 更新金融数据
    path('stocks/update/financial_data/status', FinancialDataStatusView.as_view()),# 获取金融数据更新状态
    path('stocks/update/financial_data/pause', FinancialDataPauseView.as_view()),# 暂停金融数据更新
    path('stocks/update/financial_data/resume', FinancialDataResumeView.as_view()),# 恢复金融数据更新
    
    # 指数成份更新API
    path('stocks/update/index_components/start', IndexComponentsUpdateView.as_view()),# 更新指数成份
    path('stocks/update/index_components/status', IndexComponentsStatusView.as_view()),# 获取指数成份更新状态
    path('stocks/update/index_components/pause', IndexComponentsPauseView.as_view()),# 暂停指数成份更新
    path('stocks/update/index_components/resume', IndexComponentsResumeView.as_view()),# 恢复指数成份更新
    path('stocks/update/index_components/all', GetAllIndicesView.as_view()),# 获取所有指数列表

    # 数据集 Manifest 只读接口（发布走管理命令 publish_dataset）
    path('datasets/versions', DatasetVersionListView.as_view()),# 列出已发布版本
    path('datasets/versions/<str:dataset_id>/<str:version>', DatasetVersionDetailView.as_view()),
    path('datasets/versions/<str:dataset_id>/<str:version>/registration', DatasetRegistrationView.as_view()),
]
