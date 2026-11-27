from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase


FRONTEND_DIR = Path(settings.BASE_DIR).parent / 'frontend'


class IntegrityScanUiContractTests(SimpleTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.html = (FRONTEND_DIR / 'index.html').read_text(encoding='utf-8')
        cls.js = (FRONTEND_DIR / 'js' / 'status-update.js').read_text(encoding='utf-8')
        cls.ui_js = (FRONTEND_DIR / 'js' / 'integrity-scan-ui.js').read_text(encoding='utf-8')
        cls.css = (FRONTEND_DIR / 'styles.css').read_text(encoding='utf-8')

    def test_panel_exposes_status_progress_stage_and_metric_nodes(self):
        expected_ids = (
            'scanStatusBadge',
            'scanStatusIcon',
            'scanStatusText',
            'scanCurrentRunLabel',
            'scanCurrentStage',
            'scanStageSummary',
            'scanElapsed',
            'scanEta',
            'scanProgressTrack',
            'scanProgressBar',
            'scanProgressValue',
            'scanStageTimeline',
            'scanStageUnavailable',
            'scanChecked',
            'scanTotal',
            'scanErrors',
            'scanPassed',
            'scanWarning',
            'scanFailed',
            'scanExplained',
            'scanPassRate',
            'scanPassRateHint',
            'scanSyncNotice',
            'scanHistoryNotice',
            'scanCurrentLiveBadge',
            'scanReturnCurrentBtn',
        )
        for element_id in expected_ids:
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)

    def test_run_selector_and_severity_filter_have_stable_ids(self):
        self.assertIn('id="scanRunSelect"', self.html)
        self.assertIn('id="scanSeverityFilter"', self.html)
        self.assertIn('>全部</option>', self.html)
        self.assertIn('>警告</option>', self.html)
        self.assertIn('>失败问题</option>', self.html)
        self.assertIn('>已解释</option>', self.html)

    def test_helper_module_loads_before_status_update(self):
        helper = "js/integrity-scan-ui.js"
        status = "js/status-update.js"
        self.assertIn(helper, self.html)
        self.assertIn(status, self.html)
        self.assertLess(self.html.index(helper), self.html.index(status))

    def test_progress_track_is_accessible(self):
        self.assertIn('id="scanProgressTrack"', self.html)
        self.assertIn('role="progressbar"', self.html)
        self.assertIn('aria-valuemin="0"', self.html)
        self.assertIn('aria-valuemax="100"', self.html)

    def test_renderer_has_one_snapshot_entry_point(self):
        self.assertIn('function renderScanState(snapshot)', self.js)
        self.assertIn("scanProgressTrack.setAttribute('aria-valuenow'", self.js)
        self.assertIn('scanStatusIcon.className', self.js)
        self.assertIn('scanStageTimeline.innerHTML', self.js)
        self.assertIn('IntegrityScanUI.stageTimeline(snapshot)', self.js)
        self.assertNotIn('function setStats(data)', self.js)

    def test_renderer_uses_backend_pass_rate_and_eta(self):
        self.assertIn('IntegrityScanUI.formatPercent(snapshot.pass_rate)', self.js)
        self.assertIn('IntegrityScanUI.formatDuration(snapshot.elapsed_seconds)', self.js)
        self.assertIn('IntegrityScanUI.formatDuration(snapshot.eta_seconds)', self.js)

    def test_history_selection_is_protected_from_live_polling(self):
        for token in (
            'function selectRun(runId)',
            'function bootstrapScanPanel()',
            'IntegrityScanUI.shouldRenderSummary(selectedRunId, s)',
            'IntegrityScanUI.runOptionLabel(item)',
            'scanCurrentLiveBadge',
            'scanReturnCurrentBtn',
            'scanSyncNotice',
            "setSyncNotice('状态同步失败，正在重试')",
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

    def test_initial_load_uses_status_and_runs_together(self):
        self.assertIn('Promise.all(', self.js)
        self.assertIn('/api/stocks/integrity/scan/current', self.js)
        self.assertIn('/api/stocks/integrity/runs?limit=30', self.js)
        self.assertIn('bootstrapScanPanel();', self.js)

    def test_findings_support_filter_dataset_and_expand(self):
        for token in (
            "severityFilter.addEventListener('change'",
            'IntegrityScanUI.findingView(finding)',
            'data-scan-issue-toggle',
            'IntegrityScanUI.findingsEmptyMessage(',
            'IntegrityScanUI.passRateHintText(',
            '加载问题明细失败，请重试',
            'severity=${encodeURIComponent(severity)}',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

        # 空态文案已抽到可单测的纯函数模块：失败且零 finding 时必须说清
        # 「没查成」，不能再硬编码成「本次巡检没有发现问题」。
        self.assertNotIn('本次巡检没有发现问题', self.js)
        for token in (
            '本次巡检没有发现问题',
            '该次运行尚未产生巡检结果',
            '本次巡检未完成，问题明细不可用',
            '检查未成功执行，通过率不可计算',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.ui_js)

    def test_repair_panel_mentions_sw_index_gap_status(self):
        for token in (
            'sw_index_missing_dates',
            'sw_index_repair_required',
            'sw_index_repair',
            '申万指数缺口',
            '数据源未提供',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

    def test_scan_panel_has_responsive_theme_safe_styles(self):
        for selector in (
            '.integrity-scan-card',
            '.scan-status.is-running',
            '.scan-status.is-success',
            '.scan-status.is-error',
            '.scan-progress-track',
            '.scan-stage-timeline',
            '.scan-stage.is-completed',
            '.scan-stage.is-running',
            '.scan-metric-groups',
            '.scan-issue-text.is-clamped',
            '.scan-findings-header',
        ):
            with self.subTest(selector=selector):
                self.assertIn(selector, self.css)

        self.assertIn('@media (max-width: 720px)', self.css)
        self.assertIn('grid-template-columns: 1fr', self.css)
        self.assertIn('-webkit-line-clamp: 2', self.css)
        self.assertIn('overflow-wrap: anywhere', self.css)
        self.assertIn(
            '.integrity-scan-card [hidden] { display: none !important; }',
            self.css,
        )
