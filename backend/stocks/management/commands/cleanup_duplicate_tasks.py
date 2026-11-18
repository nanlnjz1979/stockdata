"""清理任务表里的重复任务与停牌股任务。

## 为什么需要这个命令

2026-11-06 任务表里有 116 条待处理/失败任务，去重后只有 14 组参数——
同一只股票、同一区间被重复创建了 7~14 次。成因是「失败 → 自动重试 →
批量重置为待处理 → 再次失败 → 再自动重试」的循环（详见
``stocks/tests/test_duplicate_task_guard.py``）。

更根本的原因是这些股票**当天停牌**：停牌股永远抓不到行情，任务注定
失败，无论重试多少次都不可能成功，只会不断堆积。

本命令做两件事：

1. **同参数去重**：同一 ``task_type`` + 同一组参数的任务只保留最早的一条
   留在待处理/失败，其余删除（成功的历史记录不动）；
2. **停牌股清理**：把停牌股的任务标记为「已取消」——它们永远抓不到，
   留着只会失败、失败、再失败。

默认只预览，加 ``--apply`` 才真正执行。

    python manage.py cleanup_duplicate_tasks
    python manage.py cleanup_duplicate_tasks --apply
    python manage.py cleanup_duplicate_tasks --apply --drop-suspended
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date
from typing import Dict, List, Tuple

from django.core.management.base import BaseCommand

from stocks.models import StockSuspension, Task
from stocks.task_params import task_params_key


class Command(BaseCommand):
    help = '清理任务表里的重复任务与停牌股任务'

    def add_arguments(self, parser):
        parser.add_argument(
            '--apply', action='store_true', help='真正执行；缺省只预览'
        )
        parser.add_argument(
            '--task-type', default='', help='只处理指定任务类型；留空处理全部'
        )
        parser.add_argument(
            '--drop-suspended', action='store_true',
            help='同时把停牌股的任务标记为「已取消」',
        )
        parser.add_argument(
            '--trade-date', default='',
            help='停牌名单的交易日（YYYY-MM-DD）；缺省用今天',
        )

    def handle(self, *args, **options):
        task_type = options['task_type']

        queryset = Task.objects.filter(status__in=['待处理', '失败'])
        if task_type:
            queryset = queryset.filter(task_type=task_type)

        # ---- 同参数分组，只保留最早的一条 ----
        groups: Dict[str, List] = defaultdict(list)
        for task in queryset.order_by('created_at', 'task_id'):
            key = f"{task.task_type}|{task_params_key(task.task_params)}"
            groups[key].append(task)

        duplicate_ids: List[str] = []
        for key, tasks in groups.items():
            if len(tasks) < 2:
                continue
            keeper = tasks[0]
            for extra in tasks[1:]:
                duplicate_ids.append(extra.task_id)
                self.stdout.write(
                    f'  重复 {extra.task_type} {extra.task_desc} '
                    f'(id={extra.id}, attempt={extra.attempt}) '
                    f'→ 保留最早的 id={keeper.id}'
                )

        # ---- 停牌股 ----
        suspended_ids: List[str] = []
        if options['drop_suspended']:
            trade_date = options['trade_date']
            day = date.fromisoformat(trade_date) if trade_date else date.today()
            suspended = set(
                StockSuspension.objects.filter(trade_date=day)
                .values_list('code', flat=True)
            )
            if suspended:
                for task in queryset:
                    try:
                        params = json.loads(task.task_params or '{}')
                    except (TypeError, ValueError):
                        continue
                    code = str(params.get('code') or '').strip()
                    if code in suspended:
                        suspended_ids.append(task.task_id)
                        self.stdout.write(
                            f'  停牌 {code} {task.task_type} {task.task_desc} '
                            f'(id={task.id}) → 标记为已取消'
                        )

        self.stdout.write(
            f'扫描 {queryset.count()} 条待处理/失败任务，'
            f'{len(groups)} 组参数；'
            f'重复待删 {len(duplicate_ids)} 条；'
            f'停牌待取消 {len(suspended_ids)} 条'
        )

        if not options['apply']:
            self.stdout.write('这是预览，未改动。加上 --apply 真正执行。')
            return

        deleted = 0
        if duplicate_ids:
            deleted, _ = Task.objects.filter(task_id__in=duplicate_ids).delete()
            self.stdout.write(f'已删除 {deleted} 条重复任务')

        cancelled = 0
        if suspended_ids:
            cancelled = Task.objects.filter(
                task_id__in=suspended_ids, status__in=['待处理', '失败'],
            ).update(status='已取消')
            self.stdout.write(f'已取消 {cancelled} 条停牌股任务')
