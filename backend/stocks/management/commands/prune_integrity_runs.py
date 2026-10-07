"""清理过期的数据巡检记录。

巡检明细（IntegrityFinding）随每次运行累积，长期会无限增长。本命令按保留天数
滚动清理：删除早于保留期的运行及其明细（明细通过外键 CASCADE 一并删除）。

用法：
    python manage.py prune_integrity_runs --days 90            # 只保留最近 90 天
    python manage.py prune_integrity_runs --days 90 --dry-run  # 只报告不删除
"""

from datetime import timedelta

from django.core.management.base import BaseCommand
from django.utils import timezone

from stocks.models import IntegrityRun


class Command(BaseCommand):
    help = "删除超过保留期的数据巡检运行及其明细。"

    def add_arguments(self, parser):
        parser.add_argument(
            "--days", type=int, default=90,
            help="保留天数，早于该天数的运行会被删除（默认 90）",
        )
        parser.add_argument(
            "--dry-run", action="store_true",
            help="只统计将要删除的数量，不实际删除",
        )

    def handle(self, *args, **options):
        days = options["days"]
        if days < 0:
            self.stderr.write(self.style.ERROR("--days 不能为负数"))
            return

        cutoff = timezone.now() - timedelta(days=days)
        stale = IntegrityRun.objects.filter(created_at__lt=cutoff)
        run_count = stale.count()
        finding_count = sum(r.findings.count() for r in stale)

        if run_count == 0:
            self.stdout.write("没有需要清理的巡检记录")
            return

        if options["dry_run"]:
            self.stdout.write(
                f"[dry-run] 将删除 {run_count} 次运行、{finding_count} 条明细"
                f"（早于 {cutoff.isoformat()}）"
            )
            return

        stale.delete()   # 明细经 CASCADE 一并删除
        self.stdout.write(self.style.SUCCESS(
            f"已删除 {run_count} 次运行、{finding_count} 条明细"
        ))
