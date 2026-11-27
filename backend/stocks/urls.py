"""stocks 应用的路由表。

路径同时服务前端页面与外部调用方（QWeSDK 数据接口、Helix 数据集登记）。
注意若干 path 复用同一个 View，靠 HTTP 方法与路径参数区分行为
（如 TaskListView、TaskItemView、DatasetVersion* 等）。
"""

from django.urls import path
from views.views import DataStatusView, UpdateStatusView, IncrementalStatusView, UpdateFullView, IncrementalTaskGenerateView, IndexFullGenerateView, IndexIncrementalGenerateView, QueueUpdatePauseView, QueueUpdateResumeView, QueueUpdateStopView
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
from views.csv_inspection_views import (
    CsvInspectionStartView,
    CsvInspectionCurrentView,
    CsvInspectionStopView,
    CsvInspectionRunsView,
    CsvInspectionRunDetailView,
    CsvInspectionRunExportView,
)
from views.taskview import TaskMonitorView, QTaskListView, ScheduleListView, RecentTasksView
from views.sw_index_api import SWIndexUpdateStartView, SWIndexUpdateStatusView, SWIndexUpdateStopView
from views.sw_congestion_api import SwCongestionRefreshView, SwCongestionView
from views.sw_constituents_api import SwConstituentsView
from views.sw_constituent_daily_api import SwConstituentDailyView
from views.sw_cycle_api import SwCycleView
from views.sw_candidates_api import SwCandidatesView
from views.etf_api import EtfListView, EtfDailyView, EtfGenerateView, EtfFactorSyncView
from views.freshness_view import DataFreshnessView
from .data.daily import DailyDataView
from .data.index_daily import IndexDailyDataView, IndexDailySummaryView
from views.analysis_views import (
    MarketOverviewView,
    IndustryRankingView,
    IndustryStocksView,
    StockFinancialsView,
    StyleIndexListView,
    StyleIndexProxyView,
    StyleIndexSeriesView,
)
from .data.basic import StocksSHView, StocksSZView, StocksBJView
from views.heatmap import HeatmapDataView
from views.suspension_api import SuspensionListView, SuspensionSyncView
from views.core_incremental_api import CoreIncrementalGenerateView
from views.delisted_api import (
    DelistedCandidatesView,
    DelistedConfirmView,
    DelistedDeleteView,
    DelistedEventsView,
    DelistedIgnoreView,
    DelistedListView,
    DelistedRevokeView,
    DelistedSummaryView,
)
from views.config_views import ScheduleConfigView
from views.spot_snapshot_api import (
    SpotSnapshotBatchListView,
    SpotSnapshotBatchDetailView,
    SpotSnapshotBatchResetView,
    SpotSnapshotGenerateView,
)
from views.restore_backup import GetRestoreStockFiles, RestoreStockData, RestoreStockAllData, MergeStockItem, MergeStockMergeStatus, RunDailyLoadPipeline, PendingLoadView
from views.adjust_factor_views import AdjustFactorGenerateView
from views.financial_data_views import FinancialDataGenerateView, FinancialDataStatusView
from views.index_components_views import IndexComponentsGenerateView
from views.trading_calendar_views import TradingCalendarView
from views.trading_calendar_views import TradingCalendarDaysView
from views.dataset_manifest_views import (
    DatasetOverviewView,
    DatasetPublishView,
    DatasetPublishHistoryView,
    DatasetRegistrationView,
    DatasetVersionDetailView,
    DatasetVersionListView,
)
from views.backup_api import (
    BackupDeleteView,
    BackupDownloadView,
    BackupListView,
    BackupRunView,
)
from views.data_archive_api import (
    ArchiveDatasetListView,
    ArchiveJobCleanupView,
    ArchiveJobDetailView,
    ArchiveJobListCreateView,
    ArchiveJobManifestView,
    ArchiveJobRetryView,
    ArchiveWorkspaceCleanupView,
)
# DefaultRouter 已移除：原注册的 stocks/basic、stocks/finance 随 StockBasic /
# StockFinance 模型一并删除，路由器已无任何注册项。
urlpatterns = [
    # 实时行情API已移除
    path('stocks/status', DataStatusView.as_view()),
    path('stocks/update/status', UpdateStatusView.as_view()),
    path('stocks/update/incremental/status', IncrementalStatusView.as_view()),
    # UpdateRunView已移除
    path('stocks/update/full', UpdateFullView.as_view()),
    path('stocks/update/incremental/generate', IncrementalTaskGenerateView.as_view()),
    path('stocks/update/core-incremental/generate', CoreIncrementalGenerateView.as_view()),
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

    # 全市场日终快照：按批次展示，不复用「今日增量闭环」的逐股口径
    path('stocks/spot-snapshot/batches', SpotSnapshotBatchListView.as_view()),
    path('stocks/spot-snapshot/batches/<str:batch_id>', SpotSnapshotBatchDetailView.as_view()),
    path('stocks/spot-snapshot/batches/<str:batch_id>/reset', SpotSnapshotBatchResetView.as_view()),
    path('stocks/spot-snapshot/generate', SpotSnapshotGenerateView.as_view()),
    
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
    path('stocks/integrity/csv/start', CsvInspectionStartView.as_view()),
    path('stocks/integrity/csv/current', CsvInspectionCurrentView.as_view()),
    path('stocks/integrity/csv/stop', CsvInspectionStopView.as_view()),
    path('stocks/integrity/csv/runs', CsvInspectionRunsView.as_view()),
    path('stocks/integrity/csv/runs/<int:run_id>', CsvInspectionRunDetailView.as_view()),
    path('stocks/integrity/csv/runs/<int:run_id>/export', CsvInspectionRunExportView.as_view()),
    path('stocks/integrity/runs', IntegrityRunsView.as_view()),
    path('stocks/integrity/runs/<int:run_id>', IntegrityRunDetailView.as_view()),
    path('stocks/integrity/runs/<int:run_id>/export', IntegrityRunExportView.as_view()),
    path('stocks/integrity/runs/<int:run_id>/repair', IntegrityRunRepairView.as_view()),
    path('stocks/integrity/trend', IntegrityTrendView.as_view()),
    
    #股票数据相关API，用来给qweshare的接口调用
    path('stocks/data/daily', DailyDataView.as_view()),# 日线数据
    # 逐日交易日历只读查询（Helix 模拟器消费）；必须排在 stocks/trading-calendar 之前，
    # 避免被更长的 path 规则吞掉。两者都是静态 path，互不冲突。
    path('stocks/trading-calendar/days', TradingCalendarDaysView.as_view()),
    path('stocks/trading-calendar', TradingCalendarView.as_view()),
    path('stocks/data/index/daily', IndexDailyDataView.as_view()),
    path('stocks/data/index/summary', IndexDailySummaryView.as_view()),
    path('stocks/data/basic/sh', StocksSHView.as_view()),# 上证基础数据
    path('stocks/data/basic/sz', StocksSZView.as_view()),# 深证基础数据
    path('stocks/data/basic/bj', StocksBJView.as_view()),# 北京基础数据
    path('stocks/data/heatmap', HeatmapDataView.as_view()),# 热力图数据
    # 退市登记：静态路径必须放在 <str:code> 之前
    # 停牌名单：查看当日停牌股票 / 手工重采
    path('stocks/suspension/sync', SuspensionSyncView.as_view(), name='suspension-sync'),
    path('stocks/suspension', SuspensionListView.as_view(), name='suspension-list'),
    path('stocks/delisted/summary', DelistedSummaryView.as_view(), name='delisted-summary'),
    path('stocks/delisted/candidates/<str:code>/ignore', DelistedIgnoreView.as_view(), name='delisted-candidate-ignore'),
    path('stocks/delisted/candidates', DelistedCandidatesView.as_view(), name='delisted-candidates'),
    path('stocks/delisted/<str:code>/confirm', DelistedConfirmView.as_view(), name='delisted-confirm'),
    path('stocks/delisted/<str:code>/revoke', DelistedRevokeView.as_view(), name='delisted-revoke'),
    path('stocks/delisted/<str:code>/events', DelistedEventsView.as_view(), name='delisted-events'),
    # 列表路径必须排在 <str:code> 之前，否则 /stocks/delisted 会被当成 code 命中详情视图
    path('stocks/delisted', DelistedListView.as_view(), name='delisted-list'),
    path('stocks/delisted/<str:code>', DelistedDeleteView.as_view(), name='delisted-detail'),
    path('stocks/data/freshness', DataFreshnessView.as_view()),# 各表最新日期（数据更新页卡片）
    # ETF 数据（独立表，不混入个股口径）
    path('stocks/etf/list', EtfListView.as_view()),
    path('stocks/etf/daily', EtfDailyView.as_view()),
    path('stocks/etf/generate', EtfGenerateView.as_view()),   # 生成日线增量任务（入队）
    path('stocks/etf/factors', EtfFactorSyncView.as_view()),   # 刷新 ETF 复权因子
    path('stocks/analysis/market-overview', MarketOverviewView.as_view()),
    path('stocks/analysis/industries', IndustryRankingView.as_view()),
    path('stocks/analysis/industries/<str:industry_code>/stocks', IndustryStocksView.as_view()),
    path('stocks/analysis/style-indices', StyleIndexListView.as_view()),
    # proxies 必须排在 <str:code> 之前，否则会被当成指数代码匹配
    path('stocks/analysis/style-indices/proxies', StyleIndexProxyView.as_view()),
    path('stocks/analysis/style-indices/<str:code>', StyleIndexSeriesView.as_view()),
    path('stocks/analysis/stocks/<str:code>/financials', StockFinancialsView.as_view()),
    # 申万行业数据API
    path('stocks/sw/generate', SWIndustryDataAPI.as_view()),# 生成申万行业分类数据
    path('stocks/sw/classification', SWIndustryClassificationAPI.as_view()),# 查询申万行业分类数据
    path('stocks/sw/third_level_industry_codes', SWThirdLevelIndustryCodesAPI.as_view()),# 获取三级行业成分股
    path('stocks/sw/sync_industry_stocks', SWIndustryStocksSyncAPI.as_view()),# 同步申万三级股票分类

    # 申万指数数据抓取（akshare）
    path('stocks/sw/index/update', SWIndexUpdateStartView.as_view()),
    path('stocks/sw/index/status', SWIndexUpdateStatusView.as_view()),
    # 申万行业拥挤度只读查询（Helix 消费，私网访问）
    path('stocks/sw/congestion', SwCongestionView.as_view()),
    path('stocks/sw/congestion/refresh', SwCongestionRefreshView.as_view()),
    # 申万行业周期状态（拥挤度 × 价格方向），请求时用既有表计算
    path('stocks/sw/cycle', SwCycleView.as_view()),
    # 板块机会筛选：在潜力/顺势板块里按个股规则筛候选，请求时用既有表计算
    path('stocks/sw/candidates', SwCandidatesView.as_view()),
    # 申万行业成分股（个股当日 / 5 日 / 20 日涨跌幅），请求时用既有表计算
    path('stocks/sw/constituents', SwConstituentsView.as_view()),
    # 单只股票日线序列（拥挤度抽屉展开个股时按需取数）
    path('stocks/sw/constituents/<str:code>/daily', SwConstituentDailyView.as_view()),
    path('stocks/sw/index/stop', SWIndexUpdateStopView.as_view()),
    
      # 股票文件处理相关API

    path('restore/get_stock_files/', GetRestoreStockFiles.as_view()),
    path('restore/process/', RestoreStockData.as_view()),
    path('restore/process_all/', RestoreStockAllData.as_view()),

    path('restore/mergeItem/', MergeStockItem.as_view()),

    # 日线装载全链路：合并 daily_append -> 生成 all.csv -> 导入 ClickHouse
    path('restore/run_pipeline/', RunDailyLoadPipeline.as_view()),
    path('restore/load_pending/', PendingLoadView.as_view()),# 查看/一键装载待处理 CSV
    path('restore/pipeline/status', MergeStockMergeStatus.as_view()),

    # 复权因子 / 财务数据 / 指数成份：只生成任务入队，抓取与装载都由任务队列做
    path('stocks/update/adjust_factor/generate', AdjustFactorGenerateView.as_view()),# 生成复权因子刷新任务
    path('stocks/update/financial_data/generate', FinancialDataGenerateView.as_view()),# 生成财务数据更新任务
    path('stocks/update/financial_data/status', FinancialDataStatusView.as_view()),# 财务数据抓取状态（距上次抓取、待抓数量）
    path('stocks/update/index_components/generate', IndexComponentsGenerateView.as_view()),# 生成指数成份更新任务

    # 数据集 Manifest：查询走只读接口，手动发布走调度器同一入口
    path('datasets/versions', DatasetVersionListView.as_view()),# 列出已发布版本
    path('datasets/versions/<str:dataset_id>/<str:version>', DatasetVersionDetailView.as_view()),
    path('datasets/versions/<str:dataset_id>/<str:version>/registration', DatasetRegistrationView.as_view()),
    path('datasets/overview', DatasetOverviewView.as_view()),# 数据集中心总览
    path('datasets/publish', DatasetPublishView.as_view()),# 手动触发一次发布
    path('datasets/publish/history', DatasetPublishHistoryView.as_view()),# 发布进度快照历史

    # 数据库备份：SQLite 元数据 + ClickHouse 表结构，打包成 zip
    path('backup/list', BackupListView.as_view()),# 列出已有备份
    path('backup/run', BackupRunView.as_view()),# 立即创建一份备份
    path('backup/download', BackupDownloadView.as_view()),# 下载备份
    path('backup/delete', BackupDeleteView.as_view()),# 删除备份

    # 行情 CSV 备份与归档：与 SQLite/DDL zip 备份分开
    path('data-archives/datasets', ArchiveDatasetListView.as_view()),
    path('data-archives/jobs', ArchiveJobListCreateView.as_view()),
    path('data-archives/jobs/cleanup', ArchiveJobCleanupView.as_view()),# 清理已结束的任务记录
    path('data-archives/workspaces/cleanup', ArchiveWorkspaceCleanupView.as_view()),# 预览/回收过期工作目录
    path('data-archives/jobs/<str:job_id>', ArchiveJobDetailView.as_view()),# GET 详情 / DELETE 删除
    path('data-archives/jobs/<str:job_id>/manifest', ArchiveJobManifestView.as_view()),
    path('data-archives/jobs/<str:job_id>/retry', ArchiveJobRetryView.as_view()),
]
