"""数据更新页「一键生成核心增量」的可见契约。"""

from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase


FRONTEND_DIR = Path(settings.BASE_DIR).parent / 'frontend'


class CoreIncrementalUiTests(SimpleTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.html = (FRONTEND_DIR / 'index.html').read_text(encoding='utf-8')
        cls.js = (FRONTEND_DIR / 'js' / 'status-update.js').read_text(encoding='utf-8')
        cls.css = (FRONTEND_DIR / 'styles.css').read_text(encoding='utf-8')

    def test_page_exposes_one_click_entry_and_stage_results(self):
        for element_id in (
            'coreIncrementalCard',
            'coreIncrementalGenerate',
            'coreIncrementalStatus',
            'coreIncrementalDialog',
            'coreIncrementalStages',
            'coreIncrementalResult',
        ):
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)
        self.assertIn('停牌名单', self.html)
        self.assertIn('只入队，不启动下载', self.html)
        self.assertIn('股票复权因子', self.html)

    def test_script_previews_then_calls_combined_endpoint(self):
        for token in (
            'core-incremental/generate',
            'dry_run=1',
            'renderCoreIncrementalStages',
            'renderCoreIncrementalResult',
            '停牌名单检查',
            '股票日线',
            '指数日线',
            'ETF 日线',
            '股票复权因子',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

    def test_dialog_has_success_failure_and_mobile_styles(self):
        for selector in (
            '.core-increment-dialog',
            '.core-increment-stage',
            '.core-increment-stage.is-success',
            '.core-increment-stage.is-failed',
            '.core-increment-stage.is-blocked',
            '.core-increment-result',
            '.core-increment-result.is-error',
        ):
            with self.subTest(selector=selector):
                self.assertIn(selector, self.css)
        self.assertIn('@media (max-width: 720px)', self.css)

    def test_failed_request_shows_actionable_error_and_recovery(self):
        for token in (
            '无法连接后端服务',
            '请求未完成，任务结果未知',
            '请先打开任务队列核对',
            '重新检查',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)
