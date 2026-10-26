"""手工刷新 ETF 复权因子（qfq/hfq）。

因子写 ``data/etf_factors/<code>.csv`` 快照，命令结束前同步装载进 ClickHouse
（装载失败时 CSV 保留，可在恢复页重装）。
"""

from datetime import datetime

from django.core.management.base import BaseCommand, CommandError

from stocks.tasks import etf_factors


class Command(BaseCommand):
    help = "抓取 ETF 前复权/后复权价并换算成因子写入 etf_fq_factor"

    def add_arguments(self, parser):
        parser.add_argument('--codes', help='只刷新指定代码，逗号分隔（默认全部）')
        parser.add_argument('--start', help='起始日期 YYYY-MM-DD（默认 2015-01-01）')
        parser.add_argument('--end', help='结束日期 YYYY-MM-DD（默认今天）')

    def handle(self, *args, **options):
        codes = None
        if options.get('codes'):
            codes = [c.strip() for c in options['codes'].split(',') if c.strip()]
        start = self._parse(options.get('start'), etf_factors.DEFAULT_START)
        end = self._parse(options.get('end'), datetime.now().date())

        result = etf_factors.refresh_factors(codes=codes, start=start, end=end)
        if result.get('failed'):
            self.stdout.write(self.style.WARNING(
                f"完成：{result['codes']} 只，写入 {result['rows']} 行，"
                f"失败 {result['failed']} 只（{result.get('failed_codes')}）"
            ))
        else:
            self.stdout.write(self.style.SUCCESS(
                f"完成：{result['codes']} 只，写入 {result['rows']} 行"
            ))

    def _parse(self, value, default):
        if not value:
            return default
        try:
            return datetime.strptime(str(value), '%Y-%m-%d').date()
        except ValueError as exc:
            raise CommandError(f'日期格式错误: {value}，应为 YYYY-MM-DD') from exc
