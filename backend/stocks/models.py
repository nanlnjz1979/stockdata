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
    func = models.CharField(max_length=255, db_index=True)   # 可调用对象的点分路径
    args = models.TextField(blank=True)                      # JSON 数组文本
    kwargs = models.TextField(blank=True)                    # JSON 对象文本
    started = models.DateTimeField(null=True, blank=True)    # 开始时间；为空表示尚未开始
    stopped = models.DateTimeField(null=True, blank=True)    # 结束时间；与 started 共同推导 status
    success = models.BooleanField(null=True, blank=True)     # 仅在 stopped 非空时有意义
    result = models.TextField(blank=True)                    # 结果或异常摘要，写入时截断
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

    name = models.CharField(max_length=200, unique=True)     # 唯一；同名注册即更新
    func = models.CharField(max_length=255)                  # 可调用对象的点分路径
    args = models.TextField(blank=True)                      # JSON 数组文本
    schedule_type = models.CharField(max_length=20, default='daily')  # daily / hourly / minutes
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


class IntegrityRun(models.Model):
    """一次数据巡检运行的汇总。

    与 TaskRun 一样落在 SQLite（Django ORM 自己的表），不碰 ClickHouse 行情，
    也不进 MongoDB 任务队列。前端「数据状态」页读取它做总览与趋势。

    状态取值：queued / running / success / stopped / failed。
    """

    STATUS_QUEUED = 'queued'
    STATUS_RUNNING = 'running'
    STATUS_SUCCESS = 'success'
    STATUS_STOPPED = 'stopped'
    STATUS_FAILED = 'failed'

    TRIGGER_MANUAL = 'manual'
    TRIGGER_SCHEDULE = 'schedule'

    started = models.DateTimeField(null=True, blank=True)
    finished = models.DateTimeField(null=True, blank=True)
    status = models.CharField(max_length=20, default=STATUS_QUEUED)
    trigger = models.CharField(max_length=20, default=TRIGGER_MANUAL)  # manual / schedule
    total = models.IntegerField(default=0)
    checked = models.IntegerField(default=0)
    passed = models.IntegerField(default=0)
    warning = models.IntegerField(default=0)
    failed = models.IntegerField(default=0)
    # 检查本身失败（查询异常等），与「检查通过」区分开，避免异常被当成通过
    errors = models.IntegerField(default=0)
    # 各检查项计数、阈值、耗时等，JSON 文本，结构随检查项演进，不建固定列
    summary = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'integrity_runs'
        indexes = [
            models.Index(fields=['-created_at']),
            models.Index(fields=['status']),
        ]

    def __str__(self):
        return f"IntegrityRun#{self.pk} [{self.status}] {self.checked}/{self.total}"


class IntegrityFinding(models.Model):
    """一次巡检中单只股票的问题明细。

    只落有问题的股票（passed 的不落），避免明细表随股票总数膨胀。
    `issues` 为 JSON 文本，形如
    [{"code": "date_gap", "message": "缺失交易日 3 天", "dates": [...]}, ...]
    """

    SEVERITY_WARNING = 'warning'
    SEVERITY_FAILED = 'failed'

    run = models.ForeignKey(
        IntegrityRun, on_delete=models.CASCADE, related_name='findings'
    )
    code = models.CharField(max_length=16, db_index=True)
    name = models.CharField(max_length=64, blank=True)
    status = models.CharField(max_length=20)          # complete / partial / missing
    severity = models.CharField(max_length=16, default=SEVERITY_WARNING)
    total_records = models.IntegerField(default=0)
    last_date = models.CharField(max_length=32, blank=True)   # 该股票最新数据日期（'YYYY-MM-DD'）
    issues = models.TextField(blank=True)             # JSON 文本

    class Meta:
        db_table = 'integrity_findings'
        indexes = [
            models.Index(fields=['run', 'code']),
            models.Index(fields=['code', '-id']),
        ]

    def __str__(self):
        return f"{self.code} [{self.status}]"
