"""登记历史日线缺口到 ``stock_daily_gap``（诊断用，不挂日常调度）。

缺口是弱证据，**不是停牌事实**，因此不会写进 ``stock_suspension``，也不会
让下载链路跳过任何股票。停牌历史补全请用 ``backfill_suspensions``（东财）。

    python manage.py backfill_daily_gaps --days 90 --dry-run
    python manage.py backfill_daily_gaps --all
"""

from datetime import datetime

from django.core.management.base import BaseCommand, CommandError

from stocks import daily_gap_backfill


class Command(BaseCommand):
    help = "把日线中间缺口登记到 stock_daily_gap（仅巡检诊断用）"

    def add_arguments(self, parser):
        parser.add_argument("--all", action="store_true",
                            help="扫描全部历史（日历覆盖范围内）")
        parser.add_argument("--start", help="开始日期 YYYY-MM-DD")
        parser.add_argument("--end", help="结束日期 YYYY-MM-DD")
        parser.add_argument("--days", type=int,
                            help="只登记最近 N 个自然日")
        parser.add_argument("--dry-run", action="store_true",
                            help="只统计，不写库")
        parser.add_argument("--batch-size", type=int,
                            default=daily_gap_backfill.DEFAULT_CODE_BATCH_SIZE,
                            help="每批代码数（缺省 300）")

    def handle(self, *args, **options):
        start = self._parse(options.get("start"), "--start")
        end = self._parse(options.get("end"), "--end")
        days = options.get("days")
        if options.get("all"):
            start = None
            days = None
        if days and start:
            raise CommandError("--days 与 --start 不能同时使用")
        try:
            stats = daily_gap_backfill.backfill_daily_gaps(
                start=start,
                end=end,
                days=days,
                dry_run=bool(options.get("dry_run")),
                code_batch_size=int(
                    options.get("batch_size")
                    or daily_gap_backfill.DEFAULT_CODE_BATCH_SIZE
                ),
            )
        except Exception as exc:  # noqa: BLE001
            raise CommandError(f"缺口登记失败: {exc}") from exc

        self.stdout.write(
            f"{'预览' if stats['dry_run'] else '完成'}：窗口 "
            f"{stats['start']} ~ {stats['end']}，"
            f"处理日期 {stats['dates_processed']}/{stats['dates_total']}"
        )
        self.stdout.write(
            f"  登记缺口 {stats['inserted']} 行"
            f"（行情缺口 {stats['inferred_gap']}、"
            f"无成交名单 {stats['inferred_no_trade']}）；"
            f"耗时 {stats['elapsed_seconds']} 秒"
        )
        self.stdout.write(
            "  注意：这些是弱证据，不写入停牌事实表、不参与下载跳过。"
        )

    @staticmethod
    def _parse(value, flag):
        if not value:
            return None
        try:
            return datetime.strptime(str(value).strip(), "%Y-%m-%d").date()
        except ValueError as exc:
            raise CommandError(f"{flag} 格式应为 YYYY-MM-DD: {value}") from exc
