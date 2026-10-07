"""原地修复 stock_daily 的坏数据（破坏性写操作）。

默认只预览；必须显式 `--confirm` 才真正执行。执行前请确认已备份，且之后应重新
补数（`python manage.py prune_integrity_runs` 之外的补数走
`integrity_repair` / 增量任务）。

用法：
    # 预览：哪些股票、各有多少条越界价会被删
    python manage.py repair_integrity_inplace --codes 600000,600001

    # 执行（删除越界价并归并受影响分区）
    python manage.py repair_integrity_inplace --codes 600000,600001 --confirm

    # 删除超出最新交易日的未来数据（无需 --codes）
    python manage.py repair_integrity_inplace --drop-future --confirm
"""

from datetime import datetime

from django.core.management.base import BaseCommand, CommandError

from db.db_pool import get_conn, put_conn
from stocks import integrity_inplace_repair as inplace
from stocks.models import TaskRun


class Command(BaseCommand):
    help = "原地删除 stock_daily 的越界价记录（破坏性，默认仅预览）。"

    def add_arguments(self, parser):
        parser.add_argument("--codes", default="",
                            help="要修复的股票代码，逗号分隔（删除越界价时必填）")
        parser.add_argument("--drop-future", action="store_true",
                            help="删除超出最新交易日的未来数据（无需 --codes）")
        parser.add_argument("--confirm", action="store_true",
                            help="确认执行（缺省时仅预览，不做任何修改）")

    def handle(self, *args, **options):
        conn = get_conn()
        try:
            if options["drop_future"]:
                self._handle_future(conn, options["confirm"])
                return

            codes = [c.strip() for c in (options["codes"] or "").split(",") if c.strip()]
            if not codes:
                raise CommandError("删除越界价需提供 --codes；或改用 --drop-future")
            self._handle_bad_price(conn, codes, options["confirm"])
        finally:
            put_conn(conn)

    def _handle_future(self, conn, confirm):
        from stocks.trading_calendar import latest_trading_day

        latest = latest_trading_day()
        n = inplace.plan_drop_future(conn, latest)
        if n == 0:
            self.stdout.write(f"没有超出最新交易日（{latest}）的数据")
            return
        self.stdout.write(f"发现 {n} 条超出最新交易日（{latest}）的数据")
        if not confirm:
            self.stdout.write(self.style.WARNING(
                "这是预览。确认无误后加 --confirm 执行（破坏性操作，请先备份）。"))
            return
        inplace.apply_drop_future(conn, latest)
        self._audit(["__future__"], n, 0)
        self.stdout.write(self.style.SUCCESS(f"已删除 {n} 条未来数据。"))

    def _handle_bad_price(self, conn, codes, confirm):
        plan = inplace.plan_drop_bad_price(conn, codes)
        total_rows = sum(plan.values())
        if not plan:
            self.stdout.write("没有发现越界价记录，无需修复")
            return

        self.stdout.write(f"待删除越界价记录：{len(plan)} 只股票，共 {total_rows} 条")
        for code, n in sorted(plan.items())[:50]:
            self.stdout.write(f"  {code}: {n} 条")

        if not confirm:
            self.stdout.write(self.style.WARNING(
                "这是预览。确认无误后加 --confirm 执行（破坏性操作，请先备份）。"))
            return

        affected = inplace.apply_drop_bad_price(conn, list(plan.keys()))
        partitions = self._affected_partitions(conn, list(plan.keys()))
        merged = inplace.optimize_partitions(conn, partitions)
        self._audit(codes, total_rows, merged)
        self.stdout.write(self.style.SUCCESS(
            f"已删除 {affected} 只股票的越界价记录，归并 {merged} 个分区。"
            "建议随后生成补数任务重新拉取这些股票。"))

    def _affected_partitions(self, conn, codes):
        """受影响数据所在的分区（'YYYYMM'）。"""
        valid = inplace._valid_codes(codes)
        if not valid:
            return []
        rows = conn.execute(
            f"""SELECT DISTINCT formatDateTime(date, '%Y%m') FROM {inplace._TABLE} FINAL
                WHERE code IN ({inplace._in_clause(valid)})
                  AND {inplace.BAD_PRICE_CONDITION}"""
        )
        return [str(r[0]) for r in (rows or [])]

    def _audit(self, codes, deleted_rows, merged_partitions):
        """把本次破坏性操作写入 TaskRun，便于追溯。"""
        try:
            TaskRun.objects.create(
                name="repair_integrity_inplace",
                func="stocks.integrity_inplace_repair",
                args=",".join(codes),
                started=datetime.now(),
                stopped=datetime.now(),
                success=True,
                result=f"deleted_rows={deleted_rows} partitions={merged_partitions}",
            )
        except Exception as exc:
            self.stderr.write(f"审计记录写入失败（不影响修复）: {exc}")
