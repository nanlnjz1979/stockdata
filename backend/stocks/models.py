from django.db import models
from django.contrib.auth.models import User


class StockBasic(models.Model):
    stock_code = models.CharField(max_length=10, primary_key=True)
    stock_name = models.CharField(max_length=50)
    company_name = models.CharField(max_length=100, blank=True)
    market = models.CharField(max_length=10)
    listing_date = models.DateField(null=True, blank=True)

    def __str__(self):
        return f"{self.stock_code} {self.stock_name}"


class StockFinance(models.Model):
    stock = models.ForeignKey(StockBasic, on_delete=models.CASCADE)
    report_date = models.DateField()
    revenue = models.DecimalField(max_digits=20, decimal_places=2, null=True, blank=True)
    net_profit = models.DecimalField(max_digits=20, decimal_places=2, null=True, blank=True)
    pe = models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)
    pb = models.DecimalField(max_digits=8, decimal_places=2, null=True, blank=True)


# 已删除（2026-10-04）：StockDaily、StockUpdateStatus、Task
#
# 这三个模型对应 SQLite 表，而实际行情/任务数据早已迁到 ClickHouse 与 MongoDB：
#   - StockDaily  字段（change/change_rate/amplitude）与 ClickHouse 的 stock_daily
#                 （open/close/high/low/volume/amount/turnover/outstanding_share）
#                 完全不同，是 CSV/SQLite 时代的遗留
#   - StockUpdateStatus  无任何调用方
#   - Task        无人导入；任务监控实际用的是 django_q.models.Task
#
# 三张 SQLite 表均为 0 行，确认从未被写入。删除模型不影响 migrations 已建的
# 表结构（表仍在库中，只是不再由 ORM 管理）。
#
# 保留 StockBasic / StockFinance：其 ViewSet 已注册路由，可能有外部调用方
# （见 stocks/urls.py 中「用来给 qweshare 的接口调用」的说明）。
