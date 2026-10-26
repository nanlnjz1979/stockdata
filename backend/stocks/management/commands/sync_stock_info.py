"""手工同步股票基础信息到 stock_info（绕过 FileConfig 缓存）。"""

from django.core.management.base import BaseCommand

from global_config.stock_info import StockInfo


class Command(BaseCommand):
    help = "强制从 akshare 拉取股票基础信息并写入 ClickHouse 的 stock_info"

    def handle(self, *args, **options):
        count = StockInfo.refresh_all()
        self.stdout.write(self.style.SUCCESS(f"已同步 {count} 只股票基础信息"))
