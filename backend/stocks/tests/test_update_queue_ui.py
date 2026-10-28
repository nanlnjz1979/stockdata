"""数据更新页队列控制台的结构契约。

队列进度原先只是几行拼接文本，状态、计数和预计时间之间没有稳定的 DOM 契约，
改版时很容易出现数字与进度条不同步。这里固定住控制台的关键节点，并要求渲染器
同时更新百分比、进度条和三类计数。
"""

from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase


FRONTEND_DIR = Path(settings.BASE_DIR).parent / 'frontend'


class QueueUpdateConsoleTests(SimpleTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.html = (FRONTEND_DIR / 'index.html').read_text(encoding='utf-8')
        cls.js = (FRONTEND_DIR / 'js' / 'status-update.js').read_text(encoding='utf-8')
        cls.css = (FRONTEND_DIR / 'styles.css').read_text(encoding='utf-8')

    def test_console_exposes_state_progress_and_metric_nodes(self):
        expected_ids = (
            'queueUpdateConsole',
            'queueUpdateState',
            'queueUpdateStateText',
            'queueUpdateProgressValue',
            'queueUpdateProgressCount',
            'queueUpdateProgressTrack',
            'queueUpdateProgressBar',
            'queueUpdateDoneCount',
            'queueUpdateProcessingCount',
            'queueUpdatePendingCount',
        )
        for element_id in expected_ids:
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)

        self.assertIn('role="progressbar"', self.html)
        self.assertIn('aria-valuenow="0"', self.html)

    def test_renderer_keeps_progress_and_metrics_in_sync(self):
        for token in (
            "queueProgressValueEl.textContent",
            "queueProgressBarEl.style.width",
            "queueProgressTrackEl.setAttribute('aria-valuenow'",
            "queueDoneCountEl.textContent",
            "queueProcessingCountEl.textContent",
            "queuePendingCountEl.textContent",
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

    def test_action_buttons_keep_icons_when_state_changes(self):
        self.assertIn('data-queue-action-label', self.html)
        self.assertIn('function applyQueueControls', self.js)
        self.assertIn('updateQueueToggleButton(stopping)', self.js)
        self.assertNotIn('queueToggleBtn.textContent =', self.js)

    def test_console_has_responsive_metric_layout(self):
        self.assertIn('.main { flex: 1; min-width: 0;', self.css)
        self.assertIn('.queue-console-metrics', self.css)
        self.assertIn('.queue-console-progress-bar', self.css)
        self.assertIn('@media (max-width: 720px)', self.css)
        self.assertIn('@container (max-width: 420px)', self.css)

    def test_completed_queue_has_distinct_state(self):
        self.assertIn("completed: 'ri-checkbox-circle-fill'", self.js)
        self.assertIn("stateLabel = '已完成'", self.js)
        self.assertIn('.queue-console-state.is-completed', self.css)

    def test_incremental_status_links_are_shareable_deep_links(self):
        for element_id in (
            'updateStockDailyCard',
            'updateIndexDailyCard',
            'updateEtfCard',
            'updateFactorCard',
            'updateFinancialDataCard',
            'updateIndexComponentsCard',
        ):
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)

        for token in (
            'function datasetNavigation',
            'function navigateIncrementalStatus',
            'function createIncrementalStatusLink',
            "'#task-monitor/failed'",
            "'#update/load'",
            "'#update/queue'",
            '`#update/dataset/${encodeURIComponent(datasetId)}`',
            "window.addEventListener('hashchange'",
            # className 是三元表达式：expand 状态渲染成按钮，其余渲染成链接
            "'incremental-status-link'",
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

        for selector in (
            '.incremental-status-link',
            '.incremental-deep-link-target',
            '.incremental-status-cell',
        ):
            with self.subTest(selector=selector):
                self.assertIn(selector, self.css)
