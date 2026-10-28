"""把已确认退市股票的待处理任务标记为「已取消」。

退市股不再交易，东财/腾讯都不再返回它们的行情，所以它们的增量任务永远
抓不到，只会反复失败、反复重试，把队列拖到熔断（2026-10-27 就是这样：
352 条待处理里 190 条是退市股）。

只处理「待处理」状态：处理中的任务可能正被 worker 执行，强行取消会和正在
写入的 CSV 打架；失败/成功的历史记录保留，不动——那是执行轨迹。

    python manage.py cleanup_delisted_tasks              # 预览
    python manage.py cleanup_delisted_tasks --apply      # 真正执行
"""

from __future__ import annotations

import json

from django.core.management.base import BaseCommand

from stocks.models import DelistedStock, Task


class Command(BaseCommand):
    help = '把已确认退市股票的待处理任务标记为已取消'

    def add_arguments(self, parser):
        parser.add_argument(
            '--apply', action='store_true', help='真正执行；缺省只预览'
        )
        parser.add_argument(
            '--task-type',
            default='',
            help='只处理指定任务类型；留空处理全部',
        )

    def handle(self, *args, **options):
        delisted = {
            item.code: item.name
            for item in DelistedStock.objects.filter(
                status=DelistedStock.STATUS_CONFIRMED
            )
        }
        if not delisted:
            self.stdout.write('退市登记表里没有已确认退市的记录，无需清理')
            return

        # 覆盖两种会继续消耗队列的状态：「待处理」会被队列消费，「失败」会被
        # 重试机制捡回来重入队。两者都该清掉。已取消/成功是历史轨迹，不动。
        queryset = Task.objects.filter(status__in=['待处理', '失败'])
        task_type = options['task_type']
        if task_type:
            queryset = queryset.filter(task_type=task_type)

        targets = []
        for task in queryset:
            try:
                params = json.loads(task.task_params or '{}')
            except (TypeError, ValueError):
                continue
            code = str(params.get('code') or '').strip()
            if code in delisted:
                targets.append((task, code))

        self.stdout.write(
            f'已确认退市 {len(delisted)} 只；'
            f'待处理/失败任务中命中退市股 {len(targets)} 条'
        )
        if not targets:
            self.stdout.write('没有需要清理的任务')
            return

        for task, code in targets[:20]:
            self.stdout.write(
                f'  {code} {delisted[code]} | {task.task_type} | {task.task_desc}'
            )
        if len(targets) > 20:
            self.stdout.write(f'  …… 其余 {len(targets) - 20} 条省略')

        if not options['apply']:
            self.stdout.write('这是预览，未改动。加上 --apply 真正执行。')
            return

        ids = [task.task_id for task, _code in targets]
        updated = Task.objects.filter(task_id__in=ids).update(status='已取消')
        self.stdout.write(f'已取消 {updated} 条退市股任务')
