"""回填申万指数日频数据（akshare）。

在宿主机同步跑一次抓取、边跑边打印进度，适合首次全量回填：

    python manage.py backfill_sw_index                        # 表内 max(date)+1 ~ 今天
    python manage.py backfill_sw_index --start 2021-01-01      # 指定起点（首次建议）

底层复用 `stocks/tasks/sw_akshare_update`（与页面「开始更新」、定时任务同一套逻辑）。
"""

import time
from datetime import datetime

from django.core.management.base import BaseCommand, CommandError

from stocks.tasks import sw_akshare_update


class Command(BaseCommand):
    help = "回填申万指数日频数据（akshare），同步等待完成"

    def add_arguments(self, parser):
        parser.add_argument("--start", help="开始日期 YYYY-MM-DD（缺省：表内 max(date)+1）")
        parser.add_argument("--end", help="结束日期 YYYY-MM-DD（缺省：今天）")
        parser.add_argument("--poll", type=float, default=3.0, help="进度轮询间隔秒（默认 3）")

    def handle(self, *args, **options):
        start = self._parse(options.get("start"), "--start")
        end = self._parse(options.get("end"), "--end")

        result = sw_akshare_update.start_update(start, end)
        if not result.get("started"):
            raise CommandError(result.get("message", "未能启动更新"))
        self.stdout.write(
            f"已启动：{result.get('start_date')} ~ {result.get('end_date')}"
            f"（共 {result.get('total')} 个层级）"
        )

        last = None
        try:
            while True:
                state = sw_akshare_update.get_state()
                line = (f"  {state.get('done', 0)}/{state.get('total', 0)}"
                        f"  已写 {state.get('rows', 0)} 行  {state.get('current') or ''}")
                if line != last:
                    self.stdout.write(line)
                    last = line
                if not state.get("running"):
                    break
                time.sleep(max(0.5, options["poll"]))
        except KeyboardInterrupt:
            sw_akshare_update.stop_update()
            self.stdout.write(self.style.WARNING("已请求停止；后台线程会在当前层级后退出"))
            return

        state = sw_akshare_update.get_state()
        failed = state.get("failed") or []
        if failed:
            raise CommandError(f"完成，但以下层级失败：{failed}；{state.get('message')}")
        self.stdout.write(self.style.SUCCESS(state.get("message", "完成")))

    @staticmethod
    def _parse(value, flag):
        if not value:
            return None
        try:
            return datetime.strptime(str(value).strip(), "%Y-%m-%d").date()
        except ValueError as exc:
            raise CommandError(f"{flag} 格式应为 YYYY-MM-DD: {value}") from exc
