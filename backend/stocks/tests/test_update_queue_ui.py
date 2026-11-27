"""数据更新页队列控制台的结构契约。

队列进度原先只是几行拼接文本，状态、计数和预计时间之间没有稳定的 DOM 契约，
改版时很容易出现数字与进度条不同步。这里固定住控制台的关键节点，并要求渲染器
同时更新百分比、进度条和三类计数。
"""

import re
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

    def test_load_progress_exposes_accessible_track_and_renderer(self):
        for element_id in (
            'queueLoadProgress',
            'queueLoadProgressLabel',
            'queueLoadProgressValue',
            'queueLoadProgressTrack',
            'queueLoadProgressBar',
            'queueLoadProgressActive',
        ):
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)

        self.assertIn('aria-label="数据装载进度"', self.html)
        self.assertIn("queueLoadProgressTrackEl.setAttribute('aria-valuenow'", self.js)
        self.assertIn("queueLoadProgressBarEl.style.width", self.js)
        self.assertIn("queueLoadProgressEl.dataset.mode", self.js)
        self.assertIn('.load-progress-active', self.css)
        self.assertIn('@keyframes load-progress-flow', self.css)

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


class QueueBlockDarkThemeTests(SimpleTestCase):
    """暗色主题下任务分布方块的三种状态必须能区分。

    原先 `:root[data-theme="dark"] .queue-block` 写在 `.queue-block.done` /
    `.queue-block.active` 之后且特异性相同，把三个状态色全部覆盖成同一个
    `rgba(255,255,255,0.16)`——暗色下「已完成 / 处理中 / 待处理」全是灰块，
    图例也分不出颜色。规则的本意只是「未处理方块别太亮」，不该碰状态色。
    """

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.css = (FRONTEND_DIR / 'styles.css').read_text(encoding='utf-8')

    def _dark_rules(self):
        """取出所有暗色主题下的 .queue-block 相关规则。"""
        rules = []
        for match in re.finditer(
            r':root\[data-theme="dark"\]\s+\.queue-block[^\{]*\{([^}]*)\}', self.css
        ):
            rules.append((match.group(0), match.group(1)))
        return rules

    def test_dark_theme_keeps_done_and_active_colours(self):
        """兜底规则会设背景色，所以状态色规则必须排在它后面才不被覆盖。"""
        base_index = self.css.find(':root[data-theme="dark"] .queue-block {')
        self.assertNotEqual(base_index, -1, '缺少暗色兜底规则')
        for state in ('done', 'active'):
            state_index = self.css.find(f':root[data-theme="dark"] .queue-block.{state} {{')
            self.assertNotEqual(state_index, -1, f'缺少暗色 .{state} 规则')
            self.assertGreater(
                state_index, base_index,
                f'.queue-block.{state} 的暗色规则被兜底规则覆盖了',
            )

    def test_dark_theme_defines_distinct_colour_per_state(self):
        """暗色下三种状态各自要有颜色规则。"""
        for state in ('done', 'active', 'pending'):
            pattern = re.compile(
                r':root\[data-theme="dark"\]\s+\.queue-block\.%s\s*\{([^}]*)\}' % state
            )
            match = pattern.search(self.css)
            with self.subTest(state=state):
                self.assertIsNotNone(match, f'暗色主题缺少 .queue-block.{state} 的颜色规则')
                self.assertIn('background', match.group(1))

    def test_dark_base_rule_does_not_override_state_colours(self):
        """兜底规则必须排在状态色规则之前，否则会像现在这样把状态色盖掉。"""
        base_index = self.css.find(':root[data-theme="dark"] .queue-block {')
        self.assertNotEqual(base_index, -1, '缺少暗色兜底规则')
        for state in ('done', 'active', 'pending'):
            state_index = self.css.find(f':root[data-theme="dark"] .queue-block.{state} {{')
            self.assertNotEqual(state_index, -1, f'缺少暗色 .{state} 规则')
            self.assertGreater(
                state_index, base_index,
                f'.queue-block.{state} 的暗色规则必须排在兜底规则之后，否则会被覆盖',
            )
