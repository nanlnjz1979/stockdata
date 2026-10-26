"""把 etf_daily 的历史数据导出成按代码分文件的 CSV。

为什么要这一步：ETF 日线在 2026-10-23 之前是逐只直写 ClickHouse，本地没有
CSV。切到「先落 CSV 再统一导入」后，``data/etf_daily`` 如果从空目录开始，
完整目录里就只有切换之后的新日期——「完整目录保存最全」这个不变量就不成立了。
所以切换前后跑一次本命令，把库里的历史导回 CSV，之后增量任务只往
``data/etf_daily_append`` 写新日期。

用法：
    python manage.py export_etf_daily_csv              # 全量导出
    python manage.py export_etf_daily_csv --dry-run    # 只看数量
    python manage.py export_etf_daily_csv --code 510300 --code 159915
    python manage.py export_etf_daily_csv --skip-existing   # 已有文件不覆盖

安全约束：待装载目录还有文件时默认拒绝执行（否则会把尚未入库的新日期覆盖掉），
确认要覆盖时加 ``--force``。
"""

import csv
import os
import time

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from db.db_pool import get_conn, put_conn
from stocks.tasks.etf_update import (
    DAILY_COLUMNS,
    DAILY_TABLE,
    ETF_DAILY_APPEND_DIR,
    ETF_DAILY_DIR,
)


class Command(BaseCommand):
    help = "把 etf_daily 的历史导出成 data/etf_daily/<code>.csv（切换 CSV 装载前跑一次）"

    def add_arguments(self, parser):
        parser.add_argument('--code', action='append', default=None,
                            help='只导出指定代码，可重复')
        parser.add_argument('--skip-existing', action='store_true',
                            help='已存在的 CSV 不覆盖')
        parser.add_argument('--dry-run', action='store_true',
                            help='只统计将导出的代码数与行数，不写文件')
        parser.add_argument('--force', action='store_true',
                            help='待装载目录非空时仍然导出（会覆盖同代码 CSV）')

    def handle(self, *args, **options):
        base = str(getattr(settings, 'BASE_DIR', os.getcwd()))
        append_dir = os.path.join(base, *ETF_DAILY_APPEND_DIR.split('/'))
        target_dir = os.path.join(base, *ETF_DAILY_DIR.split('/'))

        pending = 0
        if os.path.isdir(append_dir):
            pending = sum(1 for name in os.listdir(append_dir) if name.lower().endswith('.csv'))
        if pending and not options['force']:
            raise CommandError(
                f'待装载目录还有 {pending} 个文件，先等装载完成或手动装载；'
                f'确实要覆盖请加 --force'
            )

        # 装载进行中时不能导出：装载会读这些 CSV 打包 all.csv，读到旧文件再导入，
        # 会用旧的收盘价覆盖库里较新的行（ReplacingMergeTree 按 _version 取最新）。
        if os.path.isdir(target_dir):
            # all.csv 在装载失败时会留下来供排查；只看最近半小时内还在动的，
            # 否则一次失败就会永久挡住导出。
            now = time.time()
            in_flight = []
            for name in os.listdir(target_dir):
                path = os.path.join(target_dir, name)
                if name.endswith('.tmp'):
                    in_flight.append(name)
                elif name == 'all.csv' and now - os.path.getmtime(path) < 1800:
                    in_flight.append(name)
            if in_flight and not options['force']:
                raise CommandError(
                    f'检测到装载进行中（{", ".join(sorted(in_flight)[:3])}），'
                    f'请等装载结束后再导出；确实要继续请加 --force'
                )

        conn = None
        try:
            conn = get_conn()
            codes = self._codes(conn, options.get('code'))
            if not codes:
                self.stdout.write('etf_daily 没有数据，无需导出')
                return

            total_rows = 0
            written_files = 0
            skipped = 0
            # 列名统一加反引号：change 这类名字与内置函数同名，避免解析歧义
            select_columns = ', '.join(f'`{column}`' for column in DAILY_COLUMNS)
            for index, code in enumerate(codes, start=1):
                rows = conn.execute(
                    f"SELECT {select_columns} FROM {DAILY_TABLE} FINAL "
                    f"WHERE code = %(code)s ORDER BY date",
                    {'code': code},
                )
                if not rows:
                    continue
                total_rows += len(rows)
                if options['dry_run']:
                    continue

                path = os.path.join(target_dir, f'{code}.csv')
                if options['skip_existing'] and os.path.exists(path):
                    skipped += 1
                    continue

                os.makedirs(target_dir, exist_ok=True)
                tmp_path = f'{path}.tmp'
                with open(tmp_path, 'w', encoding='utf-8', newline='') as f:
                    writer = csv.writer(f)
                    writer.writerow(DAILY_COLUMNS)
                    for row in rows:
                        writer.writerow([
                            value.isoformat() if hasattr(value, 'isoformat') else value
                            for value in row
                        ])
                os.replace(tmp_path, path)
                written_files += 1

                if index % 200 == 0:
                    self.stdout.write(f'已处理 {index}/{len(codes)} 只…')
        finally:
            if conn is not None:
                put_conn(conn)

        if options['dry_run']:
            self.stdout.write(self.style.SUCCESS(
                f'[预览] {len(codes)} 只 ETF，共 {total_rows} 行，未写文件'
            ))
        else:
            self.stdout.write(self.style.SUCCESS(
                f'导出完成：{written_files} 个文件、{total_rows} 行'
                + (f'，跳过已有 {skipped} 个' if skipped else '')
            ))

    @staticmethod
    def _codes(conn, codes):
        if codes:
            return [str(code).strip() for code in codes if str(code).strip()]
        rows = conn.execute(f"SELECT DISTINCT code FROM {DAILY_TABLE} ORDER BY code")
        return [str(row[0]) for row in rows or [] if str(row[0]).strip()]
