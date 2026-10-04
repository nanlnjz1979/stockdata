from datetime import date

from django.core.management.base import BaseCommand, CommandError

from db.db_pool import get_conn, put_conn
from stocks.trading_calendar import (
    DEFAULT_END_DATE,
    DEFAULT_START_DATE,
    CalendarSyncError,
    sync_trading_calendar,
)


class Command(BaseCommand):
    help = "将中国A股交易日历全量同步到ClickHouse。"

    def add_arguments(self, parser):
        parser.add_argument("--start-date", default=DEFAULT_START_DATE.isoformat())
        parser.add_argument("--end-date", default=DEFAULT_END_DATE.isoformat())

    def handle(self, *args, **options):
        try:
            start_date = date.fromisoformat(options["start_date"])
            end_date = date.fromisoformat(options["end_date"])
        except ValueError as exc:
            raise CommandError("日期必须使用 YYYY-MM-DD 格式") from exc

        conn = get_conn()
        try:
            snapshot_id = sync_trading_calendar(conn, start_date=start_date, end_date=end_date)
        except CalendarSyncError as exc:
            raise CommandError(str(exc)) from exc
        finally:
            put_conn(conn)

        self.stdout.write(self.style.SUCCESS(
            f"交易日历已发布: snapshot_id={snapshot_id}, {start_date} 至 {end_date}"
        ))
