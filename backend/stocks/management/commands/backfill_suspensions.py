"""回填历史停牌事实（东方财富停复牌公告）。

2026-11-08 改造：历史补全不再用「日线缺口推断」冒充停牌，改走东财权威
停复牌公告；行情缺口只登记到 ``stock_daily_gap``，见 ``backfill_daily_gaps``。
东财是 T+1 在册快照，窗口终点固定不晚于昨天；当天是否停牌由 15:20 的
新浪实时观测负责。

    # 用已导出的干净 CSV 一次性填库（可重复执行，幂等）
    python manage.py backfill_suspensions --csv ../docs/stock_suspension_clean_reconcile.csv

    # 在线拉东财全表，补最近 90 天（15:40 调度用的就是这条）
    python manage.py backfill_suspensions --days 90

    # 补 2012 年以来的全部历史
    python manage.py backfill_suspensions --all --dry-run
"""

from datetime import datetime

from django.core.management.base import BaseCommand, CommandError

from stocks import eastmoney_suspension


class Command(BaseCommand):
    help = "用东方财富停复牌公告（或已导出的 CSV）补全历史停牌事实"

    def add_arguments(self, parser):
        parser.add_argument("--csv", dest='csv_path',
                            help="从干净停牌 CSV 导入，忽略末尾对账列")
        parser.add_argument("--all", action="store_true",
                            help="在线回填 2012 年以来的全部历史")
        parser.add_argument("--start", help="开始日期 YYYY-MM-DD")
        parser.add_argument("--end", help="结束日期 YYYY-MM-DD（不早于昨天）")
        parser.add_argument("--days", type=int,
                            help="只回填最近 N 个自然日（日常增量用）")
        parser.add_argument("--query-date", default=eastmoney_suspension.DEFAULT_QUERY_DATE,
                            help="东财查询参数，实测 20100101 可取到底层全表")
        parser.add_argument("--max-span", type=int,
                            default=eastmoney_suspension.DEFAULT_MAX_SPAN,
                            help="单事件最多展开的交易日数（缺省 400）")
        parser.add_argument("--include-intraday", action="store_true",
                            help="把盘中/半天/一小时停牌也写入主表（默认排除："
                                 "这类股票当天有成交，入库会让下载链路漏数）")
        parser.add_argument("--dry-run", action="store_true",
                            help="只统计，不写库")

    def handle(self, *args, **options):
        start = self._parse(options.get("start"), "--start")
        end = self._parse(options.get("end"), "--end")
        days = options.get("days")
        dry_run = bool(options.get("dry_run"))
        include_intraday = bool(options.get("include_intraday"))

        try:
            if options.get("csv_path"):
                if options.get("all") or days or start or end:
                    raise CommandError("--csv 不能与 --all/--days/--start/--end 同时使用")
                stats = eastmoney_suspension.import_suspensions_csv(
                    options["csv_path"],
                    include_intraday=include_intraday,
                    dry_run=dry_run,
                )
                self._report_csv(stats)
                return

            if options.get("all"):
                start = None
                days = None
            if days and start:
                raise CommandError("--days 与 --start 不能同时使用")
            stats = eastmoney_suspension.backfill_suspensions(
                start=start,
                end=end,
                days=days,
                dry_run=dry_run,
                query_date=options.get("query_date")
                or eastmoney_suspension.DEFAULT_QUERY_DATE,
                include_intraday=include_intraday,
                max_span=int(options.get("max_span")
                             or eastmoney_suspension.DEFAULT_MAX_SPAN),
            )
            self._report_eastmoney(stats)
        except CommandError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise CommandError(f"停牌回填失败: {exc}") from exc

    def _report_csv(self, stats: dict) -> None:
        self.stdout.write(
            f"{'预览' if stats['dry_run'] else '完成'}：CSV 导入 {stats['path']}"
        )
        self.stdout.write(
            f"  区间 {stats['window_start']} ~ {stats['window_end']}，"
            f"事实 {stats['rows']} 行（新增 {stats['inserted']}、"
            f"补字段 {stats['enriched']}、无变化 {stats['unchanged']}）"
        )
        self.stdout.write(
            f"  盘中/半天/一小时停牌排除 {stats['skipped_intraday']} 行、"
            f"脏行排除 {stats['skipped_bad_row']} 行；"
            f"耗时 {stats['elapsed_seconds']} 秒"
        )

    def _report_eastmoney(self, stats: dict) -> None:
        prefix = "预览" if stats.get("dry_run") else "完成"
        self.stdout.write(
            f"{prefix}：东财窗口 {stats['start']} ~ {stats['end']}"
            f"（状态 {stats['status']}）"
        )
        self.stdout.write(
            f"  事件 {stats['events_used']} 个，展开事实 {stats['rows']} 行"
            f"（新增 {stats['inserted']}、补字段 {stats['enriched']}、"
            f"无变化 {stats['unchanged']}）"
        )
        self.stdout.write(
            f"  盘中停牌排除 {stats['skipped_intraday']} 个事件、"
            f"脏事件 {stats['skipped_bad_event']}、超长截断 {stats['truncated_events']}；"
            f"耗时 {stats['elapsed_seconds']} 秒"
        )

    @staticmethod
    def _parse(value, flag):
        if not value:
            return None
        try:
            return datetime.strptime(str(value).strip(), "%Y-%m-%d").date()
        except ValueError as exc:
            raise CommandError(f"{flag} 格式应为 YYYY-MM-DD: {value}") from exc
