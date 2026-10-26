"""回填 ETF 日线（主源新浪，东财兜底）。

首次接入或补历史时用；日常增量由配置型计划 ``CFG_ETF_Update``（每日 18:30）负责。

数据先写 ``data/etf_daily_append/``，命令结束前同步装载进 ClickHouse，
所以跑完就能在库里查到，不会把「CSV 写完」当成「已经入库」。

    python manage.py backfill_etf                      # 每只 max(date)+1 ~ 今天
    python manage.py backfill_etf --start 2015-01-01   # 首次全量（真回填）
    python manage.py backfill_etf --codes 510300,159915  # 只补指定 ETF
    python manage.py backfill_etf --backfill           # 已有数据的也强制从起点重拉
"""

from datetime import date, datetime

from django.core.management.base import BaseCommand, CommandError

from stocks.tasks import etf_update


class Command(BaseCommand):
    help = "回填 ETF 日线（akshare），同步等待完成"

    def add_arguments(self, parser):
        parser.add_argument("--start", help="开始日期 YYYY-MM-DD（缺省：每只 max(date)+1）")
        parser.add_argument("--end", help="结束日期 YYYY-MM-DD（缺省：今天）")
        parser.add_argument("--codes", help="逗号分隔的 ETF 代码，缺省全量")
        parser.add_argument("--backfill", action="store_true",
                            help="真全量回填：已有数据的 ETF 也从起点（缺省 2015-01-01）重拉，"
                                 "同日覆盖幂等。不带它时 --start 只对没有历史的 ETF 生效")

    def handle(self, *args, **options):
        start = self._parse(options.get("start"), "--start")
        end = self._parse(options.get("end"), "--end")
        codes = None
        if options.get("codes"):
            codes = [code.strip() for code in options["codes"].split(",") if code.strip()]
        backfill = bool(options.get("backfill"))
        if backfill and start is None:
            start = etf_update.DEFAULT_START

        last = [None]

        def report(done, total):
            line = f"  {done}/{total}"
            if line != last[0]:
                self.stdout.write(line)
                last[0] = line

        try:
            stats = etf_update.run_update(start, end, codes, on_progress=report,
                                          sync_load=True, backfill=backfill)
        except Exception as exc:
            raise CommandError(f"回填失败: {exc}") from exc

        self.stdout.write(
            f"完成：ETF {stats['etfs']} 只，更新 {stats['updated']} 只，"
            f"跳过 {stats['skipped']} 只，写入 {stats['rows']} 行"
        )
        if stats.get("load_message"):
            self.stdout.write(f"装载：{stats['load_message']}")
        if stats.get("load_status") not in (None, "completed"):
            raise CommandError(f"装载未完成：{stats.get('load_message')}")
        if stats["failed"]:
            detail = "；".join(f"{code}: {error}" for code, error in stats["failed"][:10])
            raise CommandError(f"{len(stats['failed'])} 只 ETF 失败：{detail}")

    @staticmethod
    def _parse(value, flag):
        if not value:
            return None
        try:
            return datetime.strptime(str(value).strip(), "%Y-%m-%d").date()
        except ValueError as exc:
            raise CommandError(f"{flag} 格式应为 YYYY-MM-DD: {value}") from exc
