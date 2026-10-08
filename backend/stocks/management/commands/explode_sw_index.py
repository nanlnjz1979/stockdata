"""把旧的「按层级/年区间」申万 CSV 炸开成「按指数」文件。

    data/sw_index_download/<level>/<起>_<止>.csv  →  data/sw_index_download/<code>.csv

2026-10-07 布局切换用：采集器改为按指数落盘后，旧的区间文件不再被识别（打包只扫
顶层 `<code>.csv`），需先炸开成按指数文件，否则本地「完整」目录会缺历史——表内已有
数据不受影响，但将来「整目录导入」会缺这部分。

    python manage.py explode_sw_index                        # 预检（dry-run，不写盘）
    python manage.py explode_sw_index --apply                # 写盘
    python manage.py explode_sw_index --apply --archive      # 写盘并把旧层级目录改名归档
"""

import csv
import os
import shutil
from collections import OrderedDict

from django.conf import settings
from django.core.management.base import BaseCommand

from stocks.tasks.sw_akshare_update import INSERT_COLUMNS, MAIN_DIR

# 旧布局的层级目录名；炸开写盘后（--archive）会改名为 <level>_legacy 归档。
LEVEL_KEYS = ('level1', 'level2', 'level3', 'style')


class Command(BaseCommand):
    help = "把按层级/年区间的申万 CSV 炸开成按指数文件（默认 dry-run）"

    def add_arguments(self, parser):
        parser.add_argument("--apply", action="store_true", help="真正写盘（默认只预检）")
        parser.add_argument("--archive", action="store_true", help="写盘后把旧层级目录改名归档")

    def handle(self, *args, **options):
        base = os.path.join(str(settings.BASE_DIR), *MAIN_DIR.split('/'))
        if not os.path.isdir(base):
            self.stdout.write(self.style.ERROR(f"目录不存在: {base}"))
            return

        # 收集：code -> {row_tuple: None}，跨区间/层级按行去重
        by_code = OrderedDict()
        source_files = 0
        for level in LEVEL_KEYS:
            level_dir = os.path.join(base, level)
            if not os.path.isdir(level_dir):
                continue
            for name in sorted(os.listdir(level_dir)):
                if not name.lower().endswith('.csv') or name.lower() == 'all.csv':
                    continue
                source_files += 1
                with open(os.path.join(level_dir, name), newline='', encoding='utf-8-sig') as fh:
                    reader = csv.reader(fh)
                    if not next(reader, None):
                        continue
                    for row in reader:
                        if not row or not any(str(cell).strip() for cell in row):
                            continue
                        code = str(row[0]).strip()
                        if not code:
                            continue
                        by_code.setdefault(code, OrderedDict())[tuple(row)] = None

        total_rows = sum(len(rows) for rows in by_code.values())
        self.stdout.write(
            f"扫描 {source_files} 个区间文件，得到 {len(by_code)} 个指数、{total_rows} 行"
        )

        if not options['apply']:
            for code in list(by_code)[:8]:
                self.stdout.write(f"  {code}.csv  {len(by_code[code])} 行")
            self.stdout.write(self.style.WARNING("预检模式，未写盘；加 --apply 执行"))
            return

        for code, rows in by_code.items():
            with open(os.path.join(base, f"{code}.csv"), 'w', newline='', encoding='utf-8') as fh:
                writer = csv.writer(fh)
                writer.writerow(INSERT_COLUMNS)
                for row in rows:
                    writer.writerow(row)
        self.stdout.write(self.style.SUCCESS(f"写出 {len(by_code)} 个按指数文件"))

        if options['archive']:
            for level in LEVEL_KEYS:
                level_dir = os.path.join(base, level)
                if not os.path.isdir(level_dir):
                    continue
                archived = os.path.join(base, f"{level}_legacy")
                if os.path.exists(archived):
                    shutil.rmtree(archived)
                os.rename(level_dir, archived)
                self.stdout.write(f"归档 {level} → {level}_legacy")
