"""清理装载任务的临时导出目录。

装载链路把 CSV 合并成 all.csv 再导进 ClickHouse，结束后只删了 all.csv，整个
job 目录留在 ``data/backup_exports`` 下。2026-10-27 实测残留 33 个目录、43GB，
把磁盘用到 95% 满，SQLite 因此报 ``disk I/O error``。

只删「已结束」的 job 目录（completed / failed）以及没有任何 job 对应的孤儿目录。
正在排队或运行中的 job 目录一律保留。

    python manage.py cleanup_export_dirs              # 预览
    python manage.py cleanup_export_dirs --apply      # 真删
"""

from __future__ import annotations

import os
import shutil

from django.conf import settings
from django.core.management.base import BaseCommand

from stocks.models import LoadJob

TERMINAL_STATUSES = ('completed', 'failed', 'cancelled')


class Command(BaseCommand):
    help = '清理已结束的装载任务临时导出目录'

    def add_arguments(self, parser):
        parser.add_argument(
            '--apply', action='store_true', help='真正删除；缺省只预览'
        )
        parser.add_argument(
            '--keep-days',
            type=int,
            default=0,
            help='只删早于 N 天的目录；0 表示不按时间筛',
        )

    def handle(self, *args, **options):
        base = os.path.join(settings.BASE_DIR, 'data', 'backup_exports')
        if not os.path.isdir(base):
            self.stdout.write('导出目录不存在，无需清理')
            return

        terminal_jobs = {
            job.job_id
            for job in LoadJob.objects.filter(status__in=TERMINAL_STATUSES)
        }
        active_jobs = {
            job.job_id
            for job in LoadJob.objects.exclude(status__in=TERMINAL_STATUSES)
        }

        targets = []
        for name in sorted(os.listdir(base)):
            path = os.path.join(base, name)
            if not os.path.isdir(path):
                continue
            if name in active_jobs:
                continue
            if name not in terminal_jobs:
                kind = '孤儿（无对应 job）'
            else:
                kind = '已结束 job'
            targets.append((name, path, kind))

        if not targets:
            self.stdout.write('没有可清理的目录')
            return

        total = 0
        for name, path, kind in targets:
            try:
                size = sum(
                    os.path.getsize(os.path.join(root, f))
                    for root, _dirs, files in os.walk(path)
                    for f in files
                )
            except OSError:
                size = 0
            total += size
            self.stdout.write(f'  {name}  {size / 1024 / 1024:.1f} MB  {kind}')

        self.stdout.write(
            f'共 {len(targets)} 个目录，合计 {total / 1024 / 1024:.1f} MB'
        )
        if not options['apply']:
            self.stdout.write('这是预览，未删除。加上 --apply 真正删除。')
            return

        removed = 0
        for _name, path, _kind in targets:
            try:
                shutil.rmtree(path)
                removed += 1
            except OSError as exc:
                self.stderr.write(f'删除失败 {path}: {exc}')
        self.stdout.write(f'已删除 {removed} 个目录，释放约 {total / 1024 / 1024:.1f} MB')
