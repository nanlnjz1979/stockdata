"""prune_integrity_runs 命令测试。"""

from datetime import timedelta

from django.core.management import call_command
from django.test import TestCase
from django.utils import timezone

from stocks.models import IntegrityFinding, IntegrityRun


def _make_run(age_days):
    run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
    # created_at 是 auto_now_add，需用 update 回填
    IntegrityRun.objects.filter(pk=run.pk).update(
        created_at=timezone.now() - timedelta(days=age_days)
    )
    IntegrityFinding.objects.create(
        run=run, code='600000', name='A', status='partial', severity='failed',
        total_records=1, last_date='2026-09-30', issues='[]',
    )
    return run


class PruneIntegrityRunsTests(TestCase):
    def test_deletes_only_older_than_retention(self):
        old = _make_run(age_days=120)
        recent = _make_run(age_days=10)

        call_command('prune_integrity_runs', '--days', '90')

        self.assertFalse(IntegrityRun.objects.filter(pk=old.pk).exists())
        self.assertTrue(IntegrityRun.objects.filter(pk=recent.pk).exists())
        # 明细随运行级联删除
        self.assertEqual(IntegrityFinding.objects.filter(run_id=old.pk).count(), 0)
        self.assertEqual(IntegrityFinding.objects.filter(run_id=recent.pk).count(), 1)

    def test_dry_run_keeps_everything(self):
        old = _make_run(age_days=120)
        call_command('prune_integrity_runs', '--days', '90', '--dry-run')
        self.assertTrue(IntegrityRun.objects.filter(pk=old.pk).exists())

    def test_no_stale_is_noop(self):
        recent = _make_run(age_days=1)
        call_command('prune_integrity_runs', '--days', '90')
        self.assertTrue(IntegrityRun.objects.filter(pk=recent.pk).exists())
