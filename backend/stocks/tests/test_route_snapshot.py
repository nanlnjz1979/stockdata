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
    "api/stocks/update/full": "UpdateFullView",
    "api/stocks/update/incremental/generate": "IncrementalTaskGenerateView",
    "api/stocks/update/index/full": "IndexFullGenerateView",
    "api/stocks/update/index/incremental": "IndexIncrementalGenerateView",
    "api/stocks/update/queue/pause": "QueueUpdatePauseView",
    "api/stocks/update/queue/resume": "QueueUpdateResumeView",
    "api/stocks/update/queue/stop": "QueueUpdateStopView",
    "api/stocks/update/queue/start": "QueueUpdateStartView",
    "api/stocks/tasks/list": "TaskListView",
    "api/stocks/tasks/retry": "TaskListView",
    "api/configs/schedule": "ScheduleConfigView",
    "api/configs/schedule/apply": "ScheduleApplyView",
    "api/tasks/monitor": "TaskMonitorView",
    "api/tasks/list": "QTaskListView",
    "api/tasks/schedules": "ScheduleListView",
    "api/tasks/recent": "RecentTasksView",
    "api/stocks/integrity/check": "DataIntegrityCheckView",
    "api/stocks/integrity/full": "FullIntegrityCheckView",
    "api/stocks/format/standardization": "StockFormatStandardizationView",
    "api/stocks/integrity/csv_check": "CSVStdCheck",
    "api/stocks/data/daily": "DailyDataView",
    "api/stocks/trading-calendar": "TradingCalendarView",
    "api/stocks/data/index/daily": "IndexDailyDataView",
    "api/stocks/data/index/summary": "IndexDailySummaryView",
    "api/stocks/data/basic/sh": "StocksSHView",
    "api/stocks/data/basic/sz": "StocksSZView",
    "api/stocks/data/basic/bj": "StocksBJView",
    "api/stocks/data/dragon_tiger": "DragonTigerView",
    "api/stocks/data/heatmap": "HeatmapDataView",
    "api/stocks/sw/generate": "SWIndustryDataAPI",
    "api/stocks/sw/classification": "SWIndustryClassificationAPI",
    "api/stocks/sw/third_level_industry_codes": "SWThirdLevelIndustryCodesAPI",
    "api/stocks/sw/sync_industry_stocks": "SWIndustryStocksSyncAPI",
    "api/restore/get_stock_files/": "GetRestoreStockFiles",
    "api/restore/get_sw_files/": "GetRestoreStockFiles",
    "api/restore/process/": "RestoreStockData",
    "api/restore/process_all/": "RestoreStockAllData",
    "api/restore/merge/": "MergeStockData",
    "api/restore/mergeItem/": "MergeStockItem",
    "api/restore/merge/start": "MergeStockMergeStart",
    "api/restore/merge/status": "MergeStockMergeStatus",
    "api/restore/run_pipeline/": "RunDailyLoadPipeline",
    "api/restore/pipeline/status": "MergeStockMergeStatus",
    "api/restore/sw_merge/": "SwMergeData",
    "api/restore/sw_mergeItem/": "MergeSWIndexData",
    "api/stocks/update/adjust_factor/start": "AdjustFactorUpdateView",
    "api/stocks/update/adjust_factor/status": "AdjustFactorStatusView",
    "api/stocks/update/adjust_factor/pause": "AdjustFactorPauseView",
    "api/stocks/update/adjust_factor/resume": "AdjustFactorResumeView",
    "api/stocks/update/financial_data/start": "FinancialDataUpdateView",
    "api/stocks/update/financial_data/status": "FinancialDataStatusView",
    "api/stocks/update/financial_data/pause": "FinancialDataPauseView",
    "api/stocks/update/financial_data/resume": "FinancialDataResumeView",
    "api/stocks/update/index_components/start": "IndexComponentsUpdateView",
    "api/stocks/update/index_components/status": "IndexComponentsStatusView",
    "api/stocks/update/index_components/pause": "IndexComponentsPauseView",
    "api/stocks/update/index_components/resume": "IndexComponentsResumeView",
    "api/stocks/update/index_components/all": "GetAllIndicesView",
    "api/datasets/versions": "DatasetVersionListView",
    "api/datasets/versions/<str:dataset_id>/<str:version>": "DatasetVersionDetailView",
    "api/datasets/versions/<str:dataset_id>/<str:version>/registration": "DatasetRegistrationView",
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
