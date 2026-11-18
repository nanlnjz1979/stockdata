from django.db import models
from django.utils import timezone


# 已删除（2026-10-04）：StockDaily、StockUpdateStatus、Task
#
# 这三个模型对应 SQLite 表，而实际行情数据早已迁到 ClickHouse：
#   - StockDaily  字段（change/change_rate/amplitude）与 ClickHouse 的 stock_daily
#                 （open/close/high/low/volume/amount/turnover）
#                 完全不同，是 CSV/SQLite 时代的遗留
#   - StockUpdateStatus  无任何调用方
#   - Task        无人导入；任务监控实际用的是 django_q.models.Task
#
# 注意：那个被删的 Task 是「任务执行日志」，与下面新加的 Task（任务队列）不是
# 一回事，两者只是重名。执行日志现在叫 TaskRun。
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


class Task(models.Model):
    """数据更新任务队列，替代 MongoDB 的 ``stockdata.tasks`` 集合。

    一条记录就是一次「待办的数据更新」：由更新接口或调度器生成，由
    QueueUpdateTask 的线程池认领执行。状态机：待处理 → 处理中 → 成功/失败；
    「已取消」只为兼容历史数据保留，新流程不产生该状态。

    为什么落在 SQLite：任务队列是应用元数据（谁在跑、跑没跑完），与行情无关；
    原先放 MongoDB 只是为了当年 django-q 的遗留结构，实际上队列量级只有几百到
    几万条，SQLite 完全够用，还能少维护一套数据库。

    ``task_params`` 存 JSON 文本（不是 JSONField）：这些字符串由调用方序列化后
    原样入库，前端也按文本展示与搜索，改成 JSONField 会改变接口返回结构。
    """

    task_id = models.CharField(max_length=64, unique=True)   # 队列内唯一，由生成方提供
    task_type = models.CharField(max_length=100, db_index=True)  # STOCK_Update / INDEX_Download ...
    task_desc = models.TextField(blank=True)                 # 任务列表展示用的描述
    task_params = models.TextField(blank=True, default='{}')  # JSON 文本
    priority = models.IntegerField(default=0)                # 越大越先被认领
    status = models.CharField(max_length=16, default='待处理')
    # 已重试次数：0 = 首次执行。失败后由队列插入一条新任务并把该值 +1，
    # 原任务保留失败记录，便于区分「本来就失败」和「重试后仍失败」。
    attempt = models.IntegerField(default=0)
    created_at = models.DateTimeField(default=timezone.now)
    started_at = models.DateTimeField(null=True, blank=True)  # 认领时间
    ended_at = models.DateTimeField(null=True, blank=True)    # 终态时间

    # 下载完成并不等于数据已经进入 ClickHouse。以下字段把「任务成功」继续
    # 关联到 CSV 与装载任务，供「今日增量闭环」追踪完整链路。历史任务这些
    # 字段为空，仍可按原方式查询，不改变既有队列状态机。
    load_job_id = models.CharField(max_length=64, blank=True, db_index=True)
    load_status = models.CharField(max_length=16, blank=True, db_index=True)
    loaded_rows = models.BigIntegerField(default=0)
    loaded_at = models.DateTimeField(null=True, blank=True)
    csv_path = models.TextField(blank=True)
    error_message = models.TextField(blank=True)

    class Meta:
        db_table = 'tasks'
        indexes = [
            # 认领用的排序键：status 在最左，等于给「按状态筛选」也建了索引
            models.Index(fields=['status', 'priority', 'created_at']),
            models.Index(fields=['-created_at']),      # 列表默认按创建时间倒序
            models.Index(fields=['load_status', '-ended_at']),
            # 「今日增量闭环」按当天结束时间/入库时间统计任务，这两个字段
            # 原先没有索引，闭环统计只能全表扫描 tasks（12 万行）。
            # 有了它们，SQLite 才能对 created_at/ended_at/loaded_at/status
            # 四个条件走 MULTI-INDEX OR（实测 17.8ms -> 0.9ms）。
            models.Index(fields=['ended_at'], name='tasks_ended_at_idx'),
            models.Index(fields=['loaded_at'], name='tasks_loaded_at_idx'),
        ]

    def __str__(self):
        return f"{self.task_type or 'TASK'} {self.task_id} [{self.status}]"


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
    progress = models.TextField(blank=True, default="")      # 通用任务进度 JSON 快照
    progress_updated_at = models.DateTimeField(null=True, blank=True)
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


class LoadJob(models.Model):
    """CSV → ClickHouse 装载任务的可持久化状态。

    ``restore_backup._merge_jobs`` 仍是执行期间的实时快照；本模型负责把同一
    任务的排队、装载、完成/失败状态落盘，解决进程重启后历史丢失的问题，也让
    下载任务可以通过 ``source_task_ids`` 精确关联到本次装载。

    ``DataArchiveJob`` 是独立的手工 CSV 归档链路，不能与这里的日常增量装载
    混用；两者在页面上也分别展示。
    """

    STATUS_QUEUED = 'queued'
    STATUS_RUNNING = 'running'
    STATUS_COMPLETED = 'completed'
    STATUS_FAILED = 'failed'

    job_id = models.CharField(max_length=64, unique=True)
    dataset_id = models.CharField(max_length=64, db_index=True)
    table_name = models.CharField(max_length=64, db_index=True)
    label = models.CharField(max_length=128, blank=True)
    status = models.CharField(max_length=16, default=STATUS_QUEUED, db_index=True)
    stage = models.CharField(max_length=32, blank=True)
    mode = models.CharField(max_length=32, blank=True)
    trigger = models.CharField(max_length=16, blank=True)
    main_path = models.TextField(blank=True)
    append_path = models.TextField(blank=True)
    total_files = models.IntegerField(default=0)
    completed_files = models.IntegerField(default=0)
    loaded_rows = models.BigIntegerField(default=0)
    table_latest_date = models.CharField(max_length=32, blank=True)
    source_task_ids = models.TextField(default='[]')
    import_message = models.TextField(blank=True)
    error_message = models.TextField(blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    started_at = models.DateTimeField(null=True, blank=True)
    ended_at = models.DateTimeField(null=True, blank=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'load_jobs'
        indexes = [
            models.Index(fields=['-created_at']),
            models.Index(fields=['dataset_id', '-ended_at']),
            models.Index(fields=['status', '-updated_at']),
        ]

    def __str__(self):
        return f"{self.dataset_id} {self.job_id} [{self.status}]"


class ScheduledJob(models.Model):
    """定时任务定义，替代 django_q.models.Schedule。

    **调度定义的唯一真相源**：既有内置计划（交易日历、数据集发布、巡检、申万、
    ETF），也有配置型计划（CFG_*）。后者原先定义在 MongoDB 的 schedule_configs
    集合里、启动时复制一份到这里，导致「计划任务」页读 Mongo、「任务状态」页读
    本表，改完不点「立即生效」就会按旧时间跑；现在统一到本表，保存即生效。

    内置计划的 func/args 由注册代码写死；CFG_* 的 params/task_desc 由本表提供，
    run_config_job 执行时读取，不再回查 MongoDB。

    next_run 由调度器在每次执行后重算并写回，便于前端展示与排查。
    """

    name = models.CharField(max_length=200, unique=True)     # 唯一；同名注册即更新
    func = models.CharField(max_length=255)                  # 可调用对象的点分路径
    args = models.TextField(blank=True)                      # JSON 数组文本
    schedule_type = models.CharField(max_length=20, default='daily')  # daily / hourly / minutes
    # 每日计划的固定时刻（HH:MM:SS）。next_run 是「下一次要跑的时刻」这个计算结果，
    # 一旦补跑或失败重试，单靠它推进就会把计划时间永久改到实际执行时刻（2026-10-20
    # 实测 6 个内置计划全漂到 21:17:37）。schedule_time 是定义、next_run 是状态，
    # 两者不是同一份事实；一次性计划与 hourly/minutes 留空。
    schedule_time = models.CharField(max_length=8, blank=True)
    next_run = models.DateTimeField(null=True, blank=True)
    last_run = models.DateTimeField(null=True, blank=True)
    repeats = models.IntegerField(default=-1)          # -1 表示无限重复
    enabled = models.BooleanField(default=True)
    # 以下三列只对配置型计划（CFG_*）有值，内置计划留空。
    # title/task_desc 分开放：前者是「计划任务」页的名称列，后者写进 tasks 表的
    # task_desc，用于任务列表展示，两者在默认配置里就不相同。
    title = models.CharField(max_length=200, blank=True)
    task_desc = models.CharField(max_length=255, blank=True)
    params = models.TextField(blank=True)                    # JSON 对象文本，执行参数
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
    也不进任务队列表。前端「数据状态」页读取它做总览与趋势。

    状态取值：queued / running / success / stopped / failed。
    """

    STATUS_QUEUED = 'queued'
    STATUS_RUNNING = 'running'
    STATUS_SUCCESS = 'success'
    STATUS_STOPPED = 'stopped'
    STATUS_FAILED = 'failed'

    KIND_MARKET = 'market'
    KIND_CSV = 'csv'

    TRIGGER_MANUAL = 'manual'
    TRIGGER_SCHEDULE = 'schedule'

    started = models.DateTimeField(null=True, blank=True)
    finished = models.DateTimeField(null=True, blank=True)
    # 行情库巡检与 CSV 文件体检使用同一张运行表，但历史、进度和详情必须隔离。
    kind = models.CharField(max_length=20, default=KIND_MARKET)
    status = models.CharField(max_length=20, default=STATUS_QUEUED)
    trigger = models.CharField(max_length=20, default=TRIGGER_MANUAL)  # manual / schedule
    total = models.IntegerField(default=0)
    checked = models.IntegerField(default=0)
    passed = models.IntegerField(default=0)
    warning = models.IntegerField(default=0)
    failed = models.IntegerField(default=0)
    # 停牌 / 退市等「预期内无数据」的解释计数：单独一列，避免混进 warning/failed，
    # 让列表页一眼看出「问题数里有 N 条其实有正当理由」。
    explained = models.IntegerField(default=0)
    # 检查本身失败（查询异常等），与「检查通过」区分开，避免异常被当成通过
    errors = models.IntegerField(default=0)
    # 各检查项计数、阈值、耗时等，JSON 文本，结构随检查项演进，不建固定列
    summary = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'integrity_runs'
        indexes = [
            models.Index(fields=['kind', '-created_at']),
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
    # 已解释（停牌 / 退市）：不进 warning / failed 计数，单独累计 explained
    SEVERITY_INFO = 'info'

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


class DataArchiveJob(models.Model):
    """Durable status for CSV merge/load jobs.

    File-level facts stay in the job directory's manifest and JSONL event log;
    SQLite stores only searchable lifecycle and aggregate progress fields.
    """

    KIND_CSV = 'csv_backup_merge_load'

    MODE_DELTA = 'merge_load_delta'
    MODE_FULL = 'merge_load_full'

    STATUS_QUEUED = 'queued'
    STATUS_EXPORTING = 'exporting'
    STATUS_MERGING = 'merging'
    STATUS_VALIDATING = 'validating'
    STATUS_LOADING_DELTA = 'loading_delta'
    STATUS_LOADING_SHADOW = 'loading_shadow'
    STATUS_COMMITTING_FILES = 'committing_files'
    STATUS_COMMITTING_CLICKHOUSE = 'committing_clickhouse'
    STATUS_COMPLETED = 'completed'
    STATUS_PARTIAL = 'partial'
    STATUS_FAILED = 'failed'
    STATUS_SOURCE_CHANGED = 'source_changed'
    STATUS_VALIDATION_FAILED = 'validation_failed'
    STATUS_EXPORT_FAILED = 'export_failed'
    STATUS_LOAD_FAILED = 'load_failed'
    STATUS_NEEDS_RECOVERY = 'needs_recovery'
    STATUS_CANCELLED = 'cancelled'

    PHASE_QUEUED = 'queued'
    PHASE_EXPORTING = 'exporting'
    PHASE_MERGING = 'merging'
    PHASE_VALIDATING = 'validating'
    PHASE_LOADING = 'loading'
    PHASE_COMMITTING = 'committing'
    PHASE_COMPLETED = 'completed'

    job_id = models.CharField(max_length=64, unique=True)
    kind = models.CharField(max_length=64, default=KIND_CSV)
    dataset_ids = models.TextField(default='[]')
    mode = models.CharField(max_length=32, default=MODE_DELTA)
    status = models.CharField(max_length=32, default=STATUS_QUEUED)
    phase = models.CharField(max_length=32, default=PHASE_QUEUED)
    manifest_path = models.TextField(blank=True)
    total_files = models.IntegerField(default=0)
    completed_files = models.IntegerField(default=0)
    processed_files = models.IntegerField(default=0)
    estimated_total_files = models.IntegerField(default=0)
    current_dataset_id = models.CharField(max_length=128, blank=True)
    current_file = models.TextField(blank=True)
    current_item_index = models.IntegerField(default=0)
    current_item_total = models.IntegerField(default=0)
    phase_started_at = models.DateTimeField(null=True, blank=True)
    last_heartbeat_at = models.DateTimeField(null=True, blank=True)
    progress_updated_at = models.DateTimeField(null=True, blank=True)
    progress_rate = models.FloatField(null=True, blank=True)
    phase_rate = models.FloatField(null=True, blank=True)
    phase_rate_unit = models.CharField(max_length=32, blank=True)
    eta_seconds = models.FloatField(null=True, blank=True)
    input_rows = models.BigIntegerField(default=0)
    merged_rows = models.BigIntegerField(default=0)
    loaded_rows = models.BigIntegerField(default=0)
    duplicate_rows = models.BigIntegerField(default=0)
    conflict_rows = models.BigIntegerField(default=0)
    error_message = models.TextField(blank=True)
    retry_of = models.CharField(max_length=64, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    started_at = models.DateTimeField(null=True, blank=True)
    ended_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = 'data_archive_jobs'
        indexes = [
            models.Index(fields=['-created_at'], name='data_archive_created_idx'),
            models.Index(fields=['status', '-created_at'], name='data_archive_status_idx'),
        ]

    def __str__(self):
        return f"{self.job_id} [{self.status}]"


class DelistedStock(models.Model):
    """退市登记当前快照；历史迁移由 ``DelistedStockEvent`` 保存。"""

    STATUS_PENDING = 'pending'
    STATUS_CONFIRMED = 'confirmed'
    STATUS_REVOKED = 'revoked'
    STATUS_CHOICES = (
        (STATUS_PENDING, '待核验'),
        (STATUS_CONFIRMED, '已确认'),
        (STATUS_REVOKED, '已撤销'),
    )

    MARKET_CHOICES = (
        ('sh', '沪市'),
        ('sz', '深市'),
        ('bj', '北交所'),
    )

    REASON_PAR_VALUE = 'par_value'
    REASON_MERGER = 'merger'
    REASON_VOLUNTARY = 'voluntary'
    REASON_OTHER = 'other'
    REASON_CHOICES = (
        (REASON_PAR_VALUE, '面值退市'),
        (REASON_MERGER, '吸收合并'),
        (REASON_VOLUNTARY, '主动退市'),
        (REASON_OTHER, '其他'),
    )

    SOURCE_MANUAL = 'manual'
    SOURCE_CANDIDATE = 'candidate'
    SOURCE_CHOICES = (
        (SOURCE_MANUAL, '人工登记'),
        (SOURCE_CANDIDATE, '候选确认'),
    )

    code = models.CharField(max_length=16, unique=True)
    name = models.CharField(max_length=64)
    market = models.CharField(max_length=16, choices=MARKET_CHOICES)
    status = models.CharField(max_length=16, choices=STATUS_CHOICES, default=STATUS_PENDING)
    last_trade_date = models.DateField(null=True, blank=True)
    delist_date = models.DateField(null=True, blank=True)
    reason = models.CharField(max_length=16, choices=REASON_CHOICES, blank=True)
    note = models.TextField(blank=True)
    source = models.CharField(max_length=16, choices=SOURCE_CHOICES, default=SOURCE_MANUAL)
    evidence_url = models.URLField(max_length=500, blank=True)
    created_by = models.CharField(max_length=64, blank=True)
    updated_by = models.CharField(max_length=64, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'delisted_stock'
        indexes = [
            models.Index(fields=['status', '-updated_at']),
            models.Index(fields=['market', 'status']),
        ]
        constraints = [
            models.CheckConstraint(
                check=models.Q(status__in=['pending', 'confirmed', 'revoked']),
                name='delisted_stock_valid_status',
            ),
            models.CheckConstraint(
                check=models.Q(market__in=['sh', 'sz', 'bj']),
                name='delisted_stock_valid_market',
            ),
            models.CheckConstraint(
                check=models.Q(reason__in=['', 'par_value', 'merger', 'voluntary', 'other']),
                name='delisted_stock_valid_reason',
            ),
            models.CheckConstraint(
                check=models.Q(source__in=['manual', 'candidate']),
                name='delisted_stock_valid_source',
            ),
        ]

    def __str__(self):
        return f'{self.code} {self.name} [{self.status}]'


class DelistedStockEvent(models.Model):
    """退市登记不可变审计事件；不设外键，主记录删除后仍保留。"""

    ACTION_CREATED = 'created'
    ACTION_UPDATED = 'updated'
    ACTION_CONFIRMED = 'confirmed'
    ACTION_REVOKED = 'revoked'
    ACTION_DELETED = 'deleted'
    ACTION_CHOICES = (
        (ACTION_CREATED, '新建'),
        (ACTION_UPDATED, '修改'),
        (ACTION_CONFIRMED, '确认'),
        (ACTION_REVOKED, '撤销'),
        (ACTION_DELETED, '删除'),
    )

    code = models.CharField(max_length=16, db_index=True)
    action = models.CharField(max_length=24, choices=ACTION_CHOICES)
    from_status = models.CharField(max_length=16, blank=True)
    to_status = models.CharField(max_length=16, blank=True)
    operator = models.CharField(max_length=64)
    note = models.TextField(blank=True)
    evidence_url = models.URLField(max_length=500, blank=True)
    changed_fields = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'delisted_stock_event'
        indexes = [
            models.Index(fields=['code', '-created_at']),
        ]
        constraints = [
            models.CheckConstraint(
                check=models.Q(action__in=['created', 'updated', 'confirmed', 'revoked', 'deleted']),
                name='delisted_event_valid_action',
            ),
        ]

    def __str__(self):
        return f'{self.code} {self.action} @{self.created_at}'


class StockNoTradeDaily(models.Model):
    """交易日、市场维度的无成交事实（全市场补集）。"""

    trade_date = models.DateField()
    market = models.CharField(max_length=16)
    code = models.CharField(max_length=16)
    volume = models.BigIntegerField(default=0)
    quote_time = models.CharField(max_length=32, blank=True)
    created_at = models.DateTimeField(default=timezone.now)

    class Meta:
        db_table = 'stock_no_trade_daily'
        constraints = [
            models.UniqueConstraint(
                fields=['trade_date', 'market', 'code'],
                name='uniq_no_trade_date_market_code',
            ),
            models.CheckConstraint(
                check=models.Q(market__in=['sh', 'sz', 'bj']),
                name='no_trade_valid_market',
            ),
        ]
        indexes = [
            models.Index(fields=['code', 'trade_date']),
            models.Index(fields=['trade_date', 'market']),
        ]

    def __str__(self):
        return f'{self.trade_date} {self.market}{self.code}'


class StockNoTradeSyncRun(models.Model):
    """一次按市场执行的无成交采集覆盖记录。"""

    STATUS_SUCCESS = 'success'
    STATUS_PARTIAL = 'partial'
    STATUS_FAILED = 'failed'
    STATUS_SKIPPED = 'skipped'
    STATUS_CHOICES = (
        (STATUS_SUCCESS, '成功'),
        (STATUS_PARTIAL, '部分成功'),
        (STATUS_FAILED, '失败'),
        (STATUS_SKIPPED, '跳过'),
    )

    trade_date = models.DateField()
    market = models.CharField(max_length=16)
    attempt_no = models.IntegerField()
    status = models.CharField(max_length=16, choices=STATUS_CHOICES)
    expected_count = models.IntegerField(default=0)
    returned_unique_count = models.IntegerField(default=0)
    no_trade_count = models.IntegerField(default=0)
    expected_codes = models.TextField(blank=True)
    missing_codes = models.TextField(blank=True)
    started_at = models.DateTimeField(default=timezone.now)
    finished_at = models.DateTimeField(null=True, blank=True)
    error_message = models.TextField(blank=True)

    class Meta:
        db_table = 'stock_no_trade_sync_run'
        constraints = [
            models.UniqueConstraint(
                fields=['trade_date', 'market', 'attempt_no'],
                name='uniq_no_trade_run_date_market_attempt',
            ),
            models.CheckConstraint(
                check=models.Q(market__in=['sh', 'sz', 'bj']),
                name='no_trade_run_valid_market',
            ),
            models.CheckConstraint(
                check=models.Q(status__in=['success', 'partial', 'failed', 'skipped']),
                name='no_trade_run_valid_status',
            ),
        ]
        indexes = [
            models.Index(fields=['market', 'trade_date', '-attempt_no']),
            models.Index(fields=['status', 'trade_date']),
        ]

    def __str__(self):
        return f'{self.trade_date} {self.market} #{self.attempt_no} [{self.status}]'


class StockSuspension(models.Model):
    """交易日维度的**确认停牌事实**（一行 = 一只股票某一天停牌）。

    2026-11-08 改造：本表只放有权威证据的停牌事实，来源收敛为
    ``sina_spot``（15:20 新浪实时零成交观测）、``eastmoney_tfp``
    （东方财富数据中心停复牌公告）、``manual``（人工登记）。
    原来的 48 万行「行情缺口推断」已迁到 ``StockDailyGap``，
    那种弱证据不能让下载链路把正常股票当成停牌跳过。

    与 ``StockNoTradeDaily`` 的区别：那张表记的是早盘 09:05 前的全零报价
    （采集自腾讯、只在收盘后跑），本表记的是确认的停牌事实。

    两个用途：下载链路跳过停牌股；巡检/闭环把「今天停牌」当成已解释。
    """

    SOURCE_SINA = 'sina_spot'
    SOURCE_EASTMONEY_TFP = 'eastmoney_tfp'
    SOURCE_MANUAL = 'manual'
    # 以下两个常量仅作历史兼容保留，新代码不应再写入主表；
    # 对应数据已在 0027 迁移搬到 StockDailyGap。
    SOURCE_INFERRED_GAP = 'inferred_gap'
    SOURCE_INFERRED_NO_TRADE = 'inferred_no_trade'
    SOURCE_CHOICES = (
        (SOURCE_SINA, '新浪实时行情'),
        (SOURCE_EASTMONEY_TFP, '东方财富停复牌公告'),
        (SOURCE_MANUAL, '人工登记'),
    )
    CONFIRMED_SOURCES = (SOURCE_SINA, SOURCE_EASTMONEY_TFP, SOURCE_MANUAL)

    trade_date = models.DateField()
    market = models.CharField(max_length=16)
    code = models.CharField(max_length=16)
    name = models.CharField(max_length=64, blank=True)
    prev_close = models.FloatField(null=True, blank=True)
    quote_time = models.CharField(max_length=32, blank=True)
    source = models.CharField(max_length=24, choices=SOURCE_CHOICES, default=SOURCE_SINA)
    evidence = models.TextField(blank=True)
    created_at = models.DateTimeField(default=timezone.now)

    # 东财事件级信息：日粒度行冗余携带所属事件，便于直接回答「为什么停牌」
    suspend_start = models.DateField(null=True, blank=True)
    suspend_end = models.DateField(null=True, blank=True)
    suspend_kind = models.CharField(max_length=32, blank=True)
    suspend_reason = models.CharField(max_length=128, blank=True)
    expected_resume = models.DateField(null=True, blank=True)
    evidence_source = models.CharField(max_length=32, blank=True)
    collected_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = 'stock_suspension'
        constraints = [
            models.UniqueConstraint(
                fields=['trade_date', 'code'],
                name='uniq_suspension_date_code',
            ),
            models.CheckConstraint(
                check=models.Q(market__in=['sh', 'sz', 'bj']),
                name='suspension_valid_market',
            ),
            models.CheckConstraint(
                check=models.Q(source__in=['sina_spot', 'eastmoney_tfp', 'manual']),
                name='suspension_valid_source',
            ),
        ]
        indexes = [
            models.Index(fields=['code', 'trade_date']),
            models.Index(fields=['trade_date', 'market']),
        ]

    def __str__(self):
        return f'{self.trade_date} {self.market}{self.code} 停牌'


class StockDailyGap(models.Model):
    """历史日线缺口登记（由 ``stock_suspension.inferred_gap`` 搬迁而来）。

    **这不是停牌事实**：只是「前后交易日有日线、中间缺一天」的弱证据，
    真数据缺口和停牌在日线上长得一模一样。它只供巡检解释行情缺口，
    绝不能被下载链路当成停牌用来跳过抓取。
    """

    trade_date = models.DateField()
    market = models.CharField(max_length=16)
    code = models.CharField(max_length=16)
    evidence = models.TextField(blank=True)
    created_at = models.DateTimeField(default=timezone.now)

    class Meta:
        db_table = 'stock_daily_gap'
        constraints = [
            models.UniqueConstraint(
                fields=['trade_date', 'code'],
                name='uniq_daily_gap_date_code',
            ),
        ]
        indexes = [
            models.Index(fields=['code', 'trade_date']),
            models.Index(fields=['trade_date', 'market']),
        ]

    def __str__(self):
        return f'{self.trade_date} {self.code} 行情缺口'


class StockSuspensionSyncRun(models.Model):
    """一次停牌事实采集/回填的覆盖记录。

    用来区分「这天确实没有停牌」和「这天根本没采过」：增量回填只处理没有
    ``success`` 记录的日期，失败或跳过的日期下一轮自动重试。

    ``source`` 是覆盖来源（观测 / 推断 / 人工），与 ``StockSuspension.source``
    的证据来源区分：后者区分「观测」还是「哪种推断」，这里只区分哪条链路覆盖了该日期。
    """

    SOURCE_SINA = 'sina_spot'
    SOURCE_EASTMONEY_TFP = 'eastmoney_tfp'
    SOURCE_INFERRED = 'inferred'  # 历史值，库内 8757 行存量，保留兼容
    SOURCE_MANUAL = 'manual'
    SOURCE_CHOICES = (
        (SOURCE_SINA, '新浪实时行情'),
        (SOURCE_EASTMONEY_TFP, '东方财富停复牌公告'),
        (SOURCE_INFERRED, '离线推断（历史）'),
        (SOURCE_MANUAL, '人工登记'),
    )

    STATUS_SUCCESS = 'success'
    STATUS_PARTIAL = 'partial'
    STATUS_FAILED = 'failed'
    STATUS_SKIPPED = 'skipped'
    STATUS_CHOICES = (
        (STATUS_SUCCESS, '成功'),
        (STATUS_PARTIAL, '部分成功'),
        (STATUS_FAILED, '失败'),
        (STATUS_SKIPPED, '跳过'),
    )

    trade_date = models.DateField()
    source = models.CharField(max_length=16, choices=SOURCE_CHOICES)
    attempt_no = models.IntegerField()
    status = models.CharField(max_length=16, choices=STATUS_CHOICES)
    suspended_count = models.IntegerField(default=0)
    inferred_gap_count = models.IntegerField(default=0)
    inferred_no_trade_count = models.IntegerField(default=0)
    started_at = models.DateTimeField(default=timezone.now)
    finished_at = models.DateTimeField(null=True, blank=True)
    error_message = models.TextField(blank=True)
    created_at = models.DateTimeField(default=timezone.now)

    class Meta:
        db_table = 'stock_suspension_sync_run'
        constraints = [
            models.UniqueConstraint(
                fields=['trade_date', 'source', 'attempt_no'],
                name='uniq_suspension_run_date_source_attempt',
            ),
            models.CheckConstraint(
                check=models.Q(source__in=[
                    'sina_spot', 'eastmoney_tfp', 'inferred', 'manual',
                ]),
                name='suspension_run_valid_source',
            ),
            models.CheckConstraint(
                check=models.Q(status__in=['success', 'partial', 'failed', 'skipped']),
                name='suspension_run_valid_status',
            ),
        ]
        indexes = [
            models.Index(fields=['trade_date', 'source']),
            models.Index(fields=['status', 'trade_date']),
        ]

    def __str__(self):
        return f'{self.trade_date} {self.source} #{self.attempt_no} [{self.status}]'


class StockReviewDismissal(models.Model):
    """候选忽略期；到期后候选查询自然重新出现。"""

    code = models.CharField(max_length=16, unique=True)
    dismissed_until = models.DateField()
    note = models.TextField(blank=True)
    created_by = models.CharField(max_length=64, blank=True)
    updated_by = models.CharField(max_length=64, blank=True)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'stock_review_dismissal'
        indexes = [
            models.Index(fields=['dismissed_until']),
        ]

    def __str__(self):
        return f'{self.code} until {self.dismissed_until}'
