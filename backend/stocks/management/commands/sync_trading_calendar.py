"""将中国A股交易日历全量同步并发布到 ClickHouse。

发布是「快照」语义：每次执行生成一个新 snapshot，覆盖范围由数据源决定，
数据源发布新年度休市安排后重跑本命令即可，无需改代码。下游（数据巡检、
数据健康看板等）读取的是「已发布快照」，故本命令是它们的前置依赖。
"""

from datetime import date

from django.core.management.base import BaseCommand, CommandError

from db.db_pool import get_conn, put_conn
from stocks.trading_calendar import (
    DEFAULT_START_DATE,
    CalendarSyncError,
    official_closure_years,
    supported_calendar_end,
    sync_trading_calendar,
)


class Command(BaseCommand):
    help = "将中国A股交易日历全量同步到ClickHouse。"

    def add_arguments(self, parser):
        parser.add_argument("--start-date", default=DEFAULT_START_DATE.isoformat())
        parser.add_argument(
            "--end-date", default=None,
            help="结束日期 YYYY-MM-DD；缺省时取当前可用边界（数据源覆盖终点与"
                 "已公布休市安排的较大者）",
        )

    def handle(self, *args, **options):
        try:
            start_date = date.fromisoformat(options["start_date"])
            end_date = (
                date.fromisoformat(options["end_date"])
                if options["end_date"] else None
            )
        except ValueError as exc:
            raise CommandError("日期必须使用 YYYY-MM-DD 格式") from exc

        conn = get_conn()
        try:
            snapshot_id = sync_trading_calendar(
                conn, start_date=start_date, end_date=end_date
            )
        except CalendarSyncError as exc:
            raise CommandError(str(exc)) from exc
        finally:
            put_conn(conn)

        resolved_end = end_date or supported_calendar_end()
        self.stdout.write(self.style.SUCCESS(
            f"交易日历已发布: snapshot_id={snapshot_id}, {start_date} 至 {resolved_end}"
        ))
        self.stdout.write(
            f"已公布休市安排年份: {official_closure_years() or '（无）'}"
        )
        self.stdout.write(
            "提示：覆盖范围由数据源决定。数据源发布新年度后重新执行本命令即可，"
            "无需修改代码。"
        )
