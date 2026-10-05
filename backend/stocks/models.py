from django.db import models


# 已删除（2026-10-04）：StockDaily、StockUpdateStatus、Task
#
# 这三个模型对应 SQLite 表，而实际行情/任务数据早已迁到 ClickHouse 与 MongoDB：
#   - StockDaily  字段（change/change_rate/amplitude）与 ClickHouse 的 stock_daily
#                 （open/close/high/low/volume/amount/turnover/outstanding_share）
#                 完全不同，是 CSV/SQLite 时代的遗留
#   - StockUpdateStatus  无任何调用方
#   - Task        无人导入；任务监控实际用的是 django_q.models.Task
#
# 已删除（2026-10-05）：StockBasic、StockFinance
#
# 同样对应 SQLite 表，真实行情/基础数据在 ClickHouse。此前保留是因为 ViewSet
# 注册过路由，担心有外部调用方；核查后确认全仓（含前端与 QWeSDK）无任何地方
# 访问 stocks/basic、stocks/finance，两表始终为空，遂连同 ViewSet、Serializer
# 一并移除。股票基础信息现在由 global_config.stock_info.StockInfo 提供。
#
# 上述 SQLite 表均为 0 行，确认从未被写入。删除模型不影响 migrations 已建的
# 表结构（表仍在库中，只是不再由 ORM 管理）。


class TaskRun(models.Model):
    """任务运行记录，替代 django_q.models.Task。

    django-q 只承担「定时触发」与「运行日志」两件事，实际任务执行由自研的
    QueueUpdateTask 线程池完成。本模型承接日志职责，字段覆盖前端任务监控页
    读取的内容（name/func/status/started/stopped/result）。

    状态由 started/stopped/success 三者推导，与 django-q 的语义保持一致，
    以便 taskview 的序列化逻辑无需改动。
    """

    name = models.CharField(max_length=200, blank=True)
    func = models.CharField(max_length=255, db_index=True)
    args = models.TextField(blank=True)
    kwargs = models.TextField(blank=True)
    started = models.DateTimeField(null=True, blank=True)
    stopped = models.DateTimeField(null=True, blank=True)
    success = models.BooleanField(null=True, blank=True)
    result = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'task_runs'
        indexes = [
            models.Index(fields=['func', '-created_at']),
            models.Index(fields=['-created_at']),
        ]

    @property
    def status(self):
        """与 django-q 一致的状态推导：排队中/运行中/成功/失败。"""
        if self.started is None and self.stopped is None:
            return 'queued'
        if self.started is not None and self.stopped is None:
            return 'running'
        return 'success' if self.success else 'failed'

    def __str__(self):
        return f"{self.name or self.func} [{self.status}]"


class ScheduledJob(models.Model):
    """定时任务定义，替代 django_q.models.Schedule。

    next_run 由调度器在每次执行后重算并写回，便于前端展示与排查。
    """

    name = models.CharField(max_length=200, unique=True)
    func = models.CharField(max_length=255)
    args = models.TextField(blank=True)
    schedule_type = models.CharField(max_length=20, default='daily')
    next_run = models.DateTimeField(null=True, blank=True)
    last_run = models.DateTimeField(null=True, blank=True)
    repeats = models.IntegerField(default=-1)          # -1 表示无限重复
    enabled = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'scheduled_jobs'
        indexes = [models.Index(fields=['enabled', 'next_run'])]

    def __str__(self):
        return f"{self.name} ({self.schedule_type})"

