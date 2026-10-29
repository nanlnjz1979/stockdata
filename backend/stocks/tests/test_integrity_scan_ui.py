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
