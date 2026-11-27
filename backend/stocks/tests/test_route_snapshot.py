"""重构安全网：路由表快照。

拆分大文件（restore_backup / integrity_views）时，最容易的失误是漏挂路由或
改掉视图类的导入路径。此测试把「当前所有 API 路由 → 视图类名」固定下来，
任何拆分导致的增减都会在此暴露。
"""

from django.test import SimpleTestCase
from django.urls import get_resolver


def _walk(patterns, prefix=""):
    out = {}
    for p in patterns:
        pat = prefix + str(p.pattern)
        if hasattr(p, "url_patterns"):
            out.update(_walk(p.url_patterns, pat))
        else:
            view = p.callback
            cls = getattr(getattr(view, "view_class", None), "__name__", None)
            out[pat] = cls or getattr(view, "__name__", str(view))
    return out


# 拆分前的基线：路径 -> 视图类名。新增接口时同步补充。
BASELINE_API_ROUTES = {
    "api/stocks/status": "DataStatusView",
    "api/stocks/update/status": "UpdateStatusView",
    "api/stocks/update/incremental/status": "IncrementalStatusView",
    "api/stocks/update/full": "UpdateFullView",
    "api/stocks/update/incremental/generate": "IncrementalTaskGenerateView",
    "api/stocks/update/index/full": "IndexFullGenerateView",
    "api/stocks/update/index/incremental": "IndexIncrementalGenerateView",
    "api/stocks/update/core-incremental/generate": "CoreIncrementalGenerateView",
    "api/stocks/update/queue/pause": "QueueUpdatePauseView",
    "api/stocks/update/queue/resume": "QueueUpdateResumeView",
    "api/stocks/update/queue/stop": "QueueUpdateStopView",
    "api/stocks/update/queue/start": "QueueUpdateStartView",
    "api/stocks/tasks/list": "TaskListView",
    "api/stocks/tasks/retry": "TaskListView",
    "api/stocks/tasks": "TaskListView",
    "api/stocks/tasks/<str:task_id>/retry": "TaskItemView",
    "api/stocks/tasks/<str:task_id>": "TaskItemView",
    "api/configs/schedule": "ScheduleConfigView",
    # 2026-11-03 新增：全市场日终快照按批次展示，不复用逐股增量闭环口径
    "api/stocks/spot-snapshot/batches": "SpotSnapshotBatchListView",
    "api/stocks/spot-snapshot/batches/<str:batch_id>": "SpotSnapshotBatchDetailView",
    "api/stocks/spot-snapshot/batches/<str:batch_id>/reset": "SpotSnapshotBatchResetView",
    "api/stocks/spot-snapshot/generate": "SpotSnapshotGenerateView",
    # 2026-10-20 移除：ScheduleApplyView（调度定义收敛到 SQLite，保存即生效）
    "api/tasks/monitor": "TaskMonitorView",
    "api/tasks/list": "QTaskListView",
    "api/tasks/schedules": "ScheduleListView",
    "api/tasks/recent": "RecentTasksView",
    "api/stocks/integrity/check": "DataIntegrityCheckView",
    # 2026-10-05 移除：FullIntegrityCheckView（前端无调用方，能力已并入批量巡检）
    "api/stocks/format/standardization": "StockFormatStandardizationView",
    "api/stocks/integrity/csv_check": "CSVStdCheck",
    "api/stocks/integrity/scan/start": "IntegrityScanStartView",
    "api/stocks/integrity/scan/status": "IntegrityScanStatusView",
    "api/stocks/integrity/scan/current": "IntegrityScanCurrentView",
    "api/stocks/integrity/scan/stop": "IntegrityScanStopView",
    "api/stocks/integrity/csv/start": "CsvInspectionStartView",
    "api/stocks/integrity/csv/current": "CsvInspectionCurrentView",
    "api/stocks/integrity/csv/stop": "CsvInspectionStopView",
    "api/stocks/integrity/csv/runs": "CsvInspectionRunsView",
    "api/stocks/integrity/csv/runs/<int:run_id>": "CsvInspectionRunDetailView",
    "api/stocks/integrity/csv/runs/<int:run_id>/export": "CsvInspectionRunExportView",
    "api/stocks/integrity/runs": "IntegrityRunsView",
    "api/stocks/integrity/runs/<int:run_id>": "IntegrityRunDetailView",
    "api/stocks/integrity/runs/<int:run_id>/export": "IntegrityRunExportView",
    "api/stocks/integrity/runs/<int:run_id>/repair": "IntegrityRunRepairView",
    "api/stocks/integrity/trend": "IntegrityTrendView",
    "api/stocks/data/daily": "DailyDataView",
    "api/stocks/trading-calendar/days": "TradingCalendarDaysView",
    "api/stocks/trading-calendar": "TradingCalendarView",
    "api/stocks/data/index/daily": "IndexDailyDataView",
    "api/stocks/data/index/summary": "IndexDailySummaryView",
    "api/stocks/data/basic/sh": "StocksSHView",
    "api/stocks/data/basic/sz": "StocksSZView",
    "api/stocks/data/basic/bj": "StocksBJView",
    "api/stocks/data/heatmap": "HeatmapDataView",
    # 2026-11-06 新增：停牌名单（新浪实时行情识别「当天零成交」的股票），
    # 供下载链路跳过停牌股，并支持手工重采。
    "api/stocks/suspension": "SuspensionListView",
    "api/stocks/suspension/sync": "SuspensionSyncView",
    "api/stocks/delisted": "DelistedListView",
    "api/stocks/delisted/summary": "DelistedSummaryView",
    "api/stocks/delisted/candidates": "DelistedCandidatesView",
    "api/stocks/delisted/candidates/<str:code>/ignore": "DelistedIgnoreView",
    "api/stocks/delisted/<str:code>/confirm": "DelistedConfirmView",
    "api/stocks/delisted/<str:code>/revoke": "DelistedRevokeView",
    "api/stocks/delisted/<str:code>/events": "DelistedEventsView",
    "api/stocks/delisted/<str:code>": "DelistedDeleteView",
    "api/stocks/data/freshness": "DataFreshnessView",
    "api/stocks/etf/list": "EtfListView",
    "api/stocks/etf/daily": "EtfDailyView",
    "api/stocks/etf/generate": "EtfGenerateView",
    "api/stocks/etf/factors": "EtfFactorSyncView",
    "api/stocks/analysis/market-overview": "MarketOverviewView",
    "api/stocks/analysis/industries": "IndustryRankingView",
    "api/stocks/analysis/industries/<str:industry_code>/stocks": "IndustryStocksView",
    "api/stocks/analysis/style-indices": "StyleIndexListView",
    "api/stocks/analysis/style-indices/proxies": "StyleIndexProxyView",
    "api/stocks/analysis/style-indices/<str:code>": "StyleIndexSeriesView",
    "api/stocks/analysis/stocks/<str:code>/financials": "StockFinancialsView",
    "api/stocks/sw/generate": "SWIndustryDataAPI",
    "api/stocks/sw/classification": "SWIndustryClassificationAPI",
    "api/stocks/sw/third_level_industry_codes": "SWThirdLevelIndustryCodesAPI",
    "api/stocks/sw/sync_industry_stocks": "SWIndustryStocksSyncAPI",
    "api/stocks/sw/index/update": "SWIndexUpdateStartView",
    "api/stocks/sw/index/status": "SWIndexUpdateStatusView",
    "api/stocks/sw/index/stop": "SWIndexUpdateStopView",
    # 2026-11-15 新增：申万行业拥挤度只读查询（Helix 消费，私网访问）。
    "api/stocks/sw/congestion": "SwCongestionView",
    "api/stocks/sw/congestion/refresh": "SwCongestionRefreshView",
    # 2026-11-21 新增：申万行业周期状态（拥挤度 × 价格方向），请求时计算。
    "api/stocks/sw/cycle": "SwCycleView",
    # 2026-11-22 新增：单只股票日线序列（拥挤度抽屉展开个股时按需取数）。
    "api/stocks/sw/constituents": "SwConstituentsView",
    "api/stocks/sw/constituents/<str:code>/daily": "SwConstituentDailyView",
    # 2026-11-23 新增：板块机会筛选（在潜力/顺势板块里按个股规则筛候选）。
    "api/stocks/sw/candidates": "SwCandidatesView",
    "api/restore/get_stock_files/": "GetRestoreStockFiles",
    "api/restore/process/": "RestoreStockData",
    "api/restore/process_all/": "RestoreStockAllData",
    "api/restore/mergeItem/": "MergeStockItem",
    "api/restore/run_pipeline/": "RunDailyLoadPipeline",
    "api/restore/load_pending/": "PendingLoadView",
    "api/restore/pipeline/status": "MergeStockMergeStatus",
    # 2026-11-06 新增：停牌名单查询与手工重采。
    # 停牌股永远抓不到行情，停牌名单让增量生成阶段直接跳过它们，
    # 避免同一只停牌股反复失败、反复重试产生重复任务。
    "api/stocks/suspension": "SuspensionListView",
    "api/stocks/suspension/sync": "SuspensionSyncView",
    "api/stocks/update/adjust_factor/generate": "AdjustFactorGenerateView",
    "api/stocks/update/financial_data/generate": "FinancialDataGenerateView",
    "api/stocks/update/financial_data/status": "FinancialDataStatusView",
    "api/stocks/update/index_components/generate": "IndexComponentsGenerateView",
    # 2026-10-21 移除：三条链路的 start/status/pause/resume 与 index_components/all
    # ——后台线程 + 内存进度字典的入口，已改成「生成任务入队」由队列消费。
    "api/datasets/versions": "DatasetVersionListView",
    "api/datasets/versions/<str:dataset_id>/<str:version>": "DatasetVersionDetailView",
    "api/datasets/versions/<str:dataset_id>/<str:version>/registration": "DatasetRegistrationView",
    "api/datasets/publish": "DatasetPublishView",
    "api/datasets/publish/history": "DatasetPublishHistoryView",
    "api/datasets/overview": "DatasetOverviewView",
    "api/backup/list": "BackupListView",
    "api/backup/run": "BackupRunView",
    "api/backup/download": "BackupDownloadView",
    "api/backup/delete": "BackupDeleteView",
    "api/data-archives/datasets": "ArchiveDatasetListView",
    "api/data-archives/jobs": "ArchiveJobListCreateView",
    "api/data-archives/jobs/cleanup": "ArchiveJobCleanupView",
    "api/data-archives/workspaces/cleanup": "ArchiveWorkspaceCleanupView",
    "api/data-archives/jobs/<str:job_id>": "ArchiveJobDetailView",
    "api/data-archives/jobs/<str:job_id>/manifest": "ArchiveJobManifestView",
    "api/data-archives/jobs/<str:job_id>/retry": "ArchiveJobRetryView",
}


class RouteSnapshotTests(SimpleTestCase):
    def setUp(self):
        self.routes = _walk(get_resolver().url_patterns)

    def test_no_api_route_was_removed(self):
        missing = sorted(set(BASELINE_API_ROUTES) - set(self.routes))
        self.assertEqual(missing, [], f"以下路由丢失: {missing}")

    def test_no_api_route_was_added_unexpectedly(self):
        added = sorted(r for r in set(self.routes) - set(BASELINE_API_ROUTES)
                       if r.startswith("api/"))
        self.assertEqual(added, [],
                         f"出现未登记的新路由，请确认后补入基线: {added}")

    def test_view_classes_unchanged(self):
        drift = {
            path: (BASELINE_API_ROUTES[path], self.routes.get(path))
            for path in BASELINE_API_ROUTES
            if self.routes.get(path) != BASELINE_API_ROUTES[path]
        }
        self.assertEqual(drift, {}, f"路由指向的视图类发生变化: {drift}")
