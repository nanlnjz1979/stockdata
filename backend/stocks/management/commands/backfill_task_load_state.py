"""按 CSV 里的代码反查任务行，补上装载状态回填。

    python manage.py backfill_task_load_state              # 预览
    python manage.py backfill_task_load_state --apply      # 写入

背景：装载链路回填任务状态靠 ``source_task_ids``，而那只带「本次队列运行」
成功的任务。待装载目录里可能还躺着上一轮跑完、这一轮才被装载处理的 CSV，
那些任务行就永远拿不到 ``load_status`` / ``loaded_at``。

后果是界面误报「待入库」：2026-10-28 实测 5016 条下载完成、只有 742 条有
回填，差值 4274 条全是这样来的——而这些数据其实早已在 ClickHouse 里
（逐只比对过 CSV 与库，覆盖完全一致）。

这个命令按待装载目录/完整目录里的代码反查任务行，把状态补齐。数据本身
不需要重装，只是把「已入库」的标记补回任务表。
"""

from __future__ import annotations

import json
import os

from django.conf import settings
from django.core.management.base import BaseCommand
from django.utils import timezone

from stocks.models import Task

# 数据集 → 任务类型、CSV 所在目录
DATASET_TASKS = {
    'stock_daily': ('STOCK_Update', 'data/daily', 'data/daily_append'),
    'etf_daily': ('ETF_Update', 'data/etf_daily', 'data/etf_daily_append'),
    'index_daily': ('INDEX_Update', 'data/index_daily', 'data/index_daily_append'),
    'fq_factor': ('ADJUST_FACTOR_Update', 'data/adjust_factors', 'data/adjust_factors'),
}


class Command(BaseCommand):
    help = '按 CSV 代码反查任务行，补上装载状态回填'

    def add_arguments(self, parser):
        parser.add_argument(
            '--apply', action='store_true', help='真正写入；缺省只预览'
        )
        parser.add_argument(
            '--dataset', default='', help='只处理指定数据集；留空处理全部'
        )

    def handle(self, *args, **options):
        base = settings.BASE_DIR
        targets = (
            [(k,) + v for k, v in DATASET_TASKS.items()]
            if options['dataset']
            else [(k,) + v for k, v in DATASET_TASKS.items()]
        )

        from stocks.tasks.tasksOrm import QtasksOrm
        orm = QtasksOrm.get_instance()

        total_updated = 0
        for dataset_id, task_type, main_dir, append_dir in targets:
            codes = self._collect_codes(os.path.join(base, main_dir))
            codes |= self._collect_codes(os.path.join(base, append_dir))
            if not codes:
                self.stdout.write(f'{dataset_id}: 没有 CSV，跳过')
                continue

            candidates = list(
                Task.objects.filter(task_type=task_type)
                .only('task_id', 'task_params', 'load_status', 'loaded_at', 'ended_at')
            )
            # 每个代码只回填「最近一轮未回填的那条」：同一个代码在历史上
            # 跑过很多轮，每轮一条任务。全都标成已入库会失真——真正入库的
            # 只有最后写入 CSV 的那一轮。
            latest_by_code = {}
            for task in candidates:
                if task.load_status == 'completed' and task.loaded_at:
                    continue
                try:
                    params = json.loads(task.task_params or '{}')
                except (TypeError, ValueError):
                    continue
                code = str(params.get('code') or '').strip()
                if code not in codes:
                    continue
                ended = task.ended_at
                current = latest_by_code.get(code)
                if current is None or (ended and current[0] and ended >= current[0]):
                    latest_by_code[code] = (ended, task.task_id)
            pending = [task_id for _ended, task_id in latest_by_code.values()]

            self.stdout.write(
                f'{dataset_id}: {len(codes)} 个代码，{len(pending)} 条任务待回填'
            )
            if not pending or not options['apply']:
                continue

            updated = orm.update_task_load_state(
                pending,
                load_status='completed',
                loaded_at=timezone.now(),
                csv_path=append_dir,
                error_message='',
            )
            total_updated += updated
            self.stdout.write(f'  已回填 {updated} 条')

        if options['apply']:
            self.stdout.write(f'合计回填 {total_updated} 条')
        else:
            self.stdout.write('这是预览，未改动。加上 --apply 真正写入。')

    def _collect_codes(self, directory):
        """收集目录下 CSV 文件名里的六位代码。"""
        codes = set()
        if not os.path.isdir(directory):
            return codes
        for name in os.listdir(directory):
            if not name.lower().endswith('.csv') or name.lower() == 'all.csv':
                continue
            code = os.path.splitext(name)[0]
            if code.isdigit() and len(code) == 6:
                codes.add(code)
        return codes
