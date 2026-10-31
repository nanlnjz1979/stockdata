"""股票数据更新相关视图（状态、全量/增量任务生成、队列控制、数据状态）。

路由均挂在 ``/api/`` 下，见 stocks/urls.py。全量任务生成在后台线程内只
「生成任务入队」，真正的下载/写库由队列消费者执行。
"""

from rest_framework import status
from rest_framework.views import APIView
from rest_framework.response import Response
from django.utils import timezone
from datetime import date, datetime, time as datetime_time, timedelta
import json
import logging

# StockBasic / StockFinance 的 ViewSet 与 serializer 已移除（2026-10-05）：
# 这两个模型对应 SQLite 表，而真实行情数据在 ClickHouse，表始终为空；
# 全仓无任何调用方（前端与 QWeSDK 均未引用 stocks/basic、stocks/finance）。
# 保留会让人误以为有可用的股票基础数据接口。


# 按时间范围查询历史K线（数据在 ClickHouse）


import threading
import time

logger = logging.getLogger(__name__)

# 导入队列更新相关功能
from stocks.tasks.QueueUpdateTask import get_queue_ctrl, get_queue_performance, reconcile_queue_state, request_queue_stop

# 全量任务生成线程的进程内状态；worker 线程写、视图读，读写需持有 _update_ctrl_lock
_update_ctrl = {
    'thread': None,
    'stop_event': threading.Event(),
    'state': {
        'running': False,
        'paused': False,
        'stopped': False,
        'updated_count': 0,
        'total_codes': 0,
        'current_code': None,
        'started_at': None,
        'ended_at': None,
    }
}
# 保护 _update_ctrl 的跨线程读写。仅在读写状态字典/线程句柄时持锁，
# 网络请求、任务生成与 sleep 等耗时操作一律放在锁外，避免长时间占锁。
_update_ctrl_lock = threading.Lock()

def _start_full_update_thread():
    """启动「生成全量更新任务」后台线程。

    只入队任务、不下载；已有同类任务待处理/处理中时直接返回，避免重复生成。
    """
    with _update_ctrl_lock:
        already_running = bool(_update_ctrl['thread'] and _update_ctrl['state']['running'])
    if already_running:
        return {
            'started': False,
            'already_running': True,
            'message': '全量任务正在生成中，请不要重复点击',
        }

    from stocks.tasks import DownloadDailyTask, QtasksOrm

    try:
        orm = QtasksOrm.get_instance()
        pending_full_count = orm.count_tasks(
            status="待处理",
            task_type=DownloadDailyTask.taskID(),
        )
        processing_full_count = orm.count_tasks(
            status="处理中",
            task_type=DownloadDailyTask.taskID(),
        )
    except Exception as e:
        logger.error("检查已有全量更新任务失败: %s", e)
        pending_full_count = 0
        processing_full_count = 0

    existing_full_count = pending_full_count + processing_full_count
    if existing_full_count > 0:
        logger.info(
            "[全量任务生成] 已有任务待处理或处理中，跳过重复生成 pending=%d processing=%d",
            pending_full_count,
            processing_full_count,
        )
        return {
            'started': False,
            'already_exists': True,
            'message': f'已有 {existing_full_count} 个全量更新任务待处理/处理中，无需重复生成',
            'pending_count': pending_full_count,
            'processing_count': processing_full_count,
            'total_codes': existing_full_count,
        }

    with _update_ctrl_lock:
        _update_ctrl['stop_event'].clear()
        _update_ctrl['state'].update({
            'running': True,
            'paused': False,
            'stopped': False,
            'updated_count': 0,
            'total_codes': 0,
            'current_code': None,
            'started_at': timezone.now(),
            'ended_at': None,
        })
    
    def worker():
        try:
           
            from global_config.stock_info import StockInfo

            basics = StockInfo.get_all_stocks()    #基础股票代码库
            with _update_ctrl_lock:
                _update_ctrl['state']['total_codes'] = len(basics)
            logger.info("[全量任务生成] 开始生成 code_count=%d", len(basics))

            orm = QtasksOrm.get_instance()
            task = DownloadDailyTask(orm)
            for item in basics:     #基础库中的一条记录
                # 检查是否需要停止
                if _update_ctrl['stop_event'].is_set():
                    break

                # 检查是否暂停（只在读取标志时持锁，sleep 放在锁外）
                while True:
                    with _update_ctrl_lock:
                        paused = _update_ctrl['state']['paused']
                    if not paused:
                        break
                    if _update_ctrl['stop_event'].is_set():
                        break
                    time.sleep(0.2)
                if _update_ctrl['stop_event'].is_set():
                    break
                
                code = item.get('code')     #股票代码
                if not code:
                    continue
                
                market = item.get('market') #市场上海，深圳，北京
                listing_date = item.get('listing_date')#上市时间
                if not listing_date:
                    start_date = '19841118'             #如果上市时间没有，则默认是19841118，中国最早股票上市日期
                else:
                    try:
                        if hasattr(listing_date, 'strftime'):
                            start_date = listing_date.strftime("%Y%m%d")
                        else:
                            s = str(listing_date)
                            start_date = s.replace('-', '')
                    except Exception:
                        start_date = '19841118'
                
                # 更新当前处理的股票代码
                with _update_ctrl_lock:
                    _update_ctrl['state']['current_code'] = code

                # 只生成任务，不执行具体下载和更新（在锁外执行）
                task.generate("Download_Full_Daily", f"Download daily data for {code}", {"code": code, "start_date": start_date, "end_date": timezone.now().strftime("%Y%m%d"), "market": market ,"adjust": "all"}, priority=0)

                # 更新状态计数
                with _update_ctrl_lock:
                    _update_ctrl['state']['updated_count'] += 1
                time.sleep(0.01)  # 避免过快生成任务
            with _update_ctrl_lock:
                generated = _update_ctrl['state']['updated_count']
                total = _update_ctrl['state']['total_codes']
            logger.info(
                "[全量任务生成] 完成 generated=%d total=%d stopped=%s",
                generated,
                total,
                _update_ctrl['stop_event'].is_set(),
            )
        except Exception as e:
            logger.exception("[全量任务生成] 失败: %s", e)
        finally:
            with _update_ctrl_lock:
                _update_ctrl['state']['running'] = False
                _update_ctrl['state']['stopped'] = _update_ctrl['stop_event'].is_set()
                _update_ctrl['state']['ended_at'] = timezone.now()
                _update_ctrl['thread'] = None
    t = threading.Thread(target=worker, daemon=True)
    with _update_ctrl_lock:
        _update_ctrl['thread'] = t
    t.start()
    return {
        'started': True,
        'message': '全量更新任务开始生成',
    }

# 队列更新 API：从任务列表取任务执行
# 从QueueUpdateTask导入队列更新视图

class UpdateStatusView(APIView):
    """GET /api/stocks/update/status —— 汇总更新状态。

    返回连接池状态、全量生成线程状态、队列控制器状态与待处理/处理中计数。
    """
    
    def get(self, request):
        
        from db.db_pool import get_conn, put_conn, get_pool_stats
        from global_config.stock_info import StockInfo
        from stocks.tasks import QtasksOrm
        from views.restore_backup import latest_load_job, pending_load_summary

        qdb_ok = False
        qdb_error = None
        stock_basic_count = 0
        conn = None

        try:
            # 使用默认连接池获取连接
            conn = get_conn()
            # ClickHouse客户端直接支持execute方法，不需要cursor
            # 执行简单查询验证连接
            conn.execute("SELECT 1")
            qdb_ok = True
            # 使用StockInfo获取股票数量
            stock_basic_count = StockInfo.get_stock_count()
        except Exception:
            logger.exception("更新状态查询数据库失败")
            qdb_error = "数据库连接失败"
        finally:
            # 确保连接被正确归还
            if conn:
                put_conn(conn)

        # 获取连接池状态
        pool_stats = get_pool_stats()

        # 控制器状态
        with _update_ctrl_lock:
            ctrl = _update_ctrl['state'].copy()

        # 队列控制器状态
        queue_ctrl = get_queue_ctrl()['state'].copy()
        try:
            orm = QtasksOrm.get_instance()
            pending_count = orm.count_tasks(status="待处理")
            processing_count = orm.count_tasks(status="处理中")
        except Exception:
            pending_count = 0
            processing_count = len(queue_ctrl.get('current_codes') or [])

        if reconcile_queue_state(pending_count=pending_count, processing_count=processing_count):
            queue_ctrl = get_queue_ctrl()['state'].copy()
            try:
                pending_count = orm.count_tasks(status="待处理")
                processing_count = orm.count_tasks(status="处理中")
            except Exception:
                pending_count = 0
                processing_count = len(queue_ctrl.get('current_codes') or [])

        updated_count = queue_ctrl.get('updated_count') or 0
        dynamic_total = updated_count + pending_count + processing_count
        queue_ctrl['pending_count'] = pending_count
        queue_ctrl['processing_count'] = processing_count
        queue_ctrl['total_codes'] = max(queue_ctrl.get('total_codes') or 0, dynamic_total)
        queue_ctrl.update(get_queue_performance(
            pending_count=pending_count,
            processing_count=processing_count,
        ))
        # 熔断停止时保留队列自己写的熔断文案：被「队列已停止，剩余 N 个待处理」
        # 覆盖掉的话，界面上就看不出是数据源故障，只剩一句没头没尾的「已停止」。
        circuit_break_message = queue_ctrl.get('circuit_break_message') or ''
        if not queue_ctrl.get('running') and queue_ctrl.get('stopped') and pending_count > 0:
            if not circuit_break_message:
                queue_ctrl['message'] = f'队列已停止，剩余 {pending_count} 个待处理，点击启动可继续'
        elif not queue_ctrl.get('running') and pending_count == 0 and (queue_ctrl.get('updated_count') or 0) > 0:
            if not circuit_break_message:
                queue_ctrl['message'] = '队列执行完成'

        # 熔断信息单独给前端做醒目提示用：类型、阈值、待处理数量、失败样本。
        queue_ctrl['circuit_break'] = {
            'active': bool(circuit_break_message),
            'message': circuit_break_message,
            'task_type': queue_ctrl.get('circuit_break_task_type') or '',
            'limit': queue_ctrl.get('circuit_break_limit') or 0,
            'pending_count': pending_count,
            'failed_count': queue_ctrl.get('failed_count') or 0,
            'success_count': queue_ctrl.get('success_count') or 0,
            'last_error': queue_ctrl.get('last_failure_error') or '',
            'occurred_at': queue_ctrl.get('circuit_break_at') or '',
        }

        return Response({
            'stock_basic_count': stock_basic_count,
            'controller': ctrl,
            'queue_controller': queue_ctrl,
            'load_pipeline': latest_load_job(),
            'load_pending': pending_load_summary(),
            'questdb': {
                'connected': qdb_ok,
                'error': qdb_error,
            },
            'connection_pool': pool_stats
        })


# 日常增量闭环只认这些「下载 → CSV → ClickHouse」任务。全量下载、
# Download_Full_Daily 与手工 DataArchiveJob 都不属于今日增量，不能混入统计。
# 每日行情类数据集：date 是「这一天的行情」，可以拿 max(date) 判断覆盖。
# 复权因子、财务数据、指数成份的 date 是事件日，语义不同，不适用。
DAILY_QUOTE_DATASETS = {'stock_daily', 'etf_daily', 'index_daily'}

INCREMENTAL_TASK_DATASETS = {
    'STOCK_Update': 'stock_daily',
    'INDEX_Update': 'index_daily',
    'ETF_Update': 'etf_daily',
    'ADJUST_FACTOR_Update': 'fq_factor',
    'FINANCIAL_DATA_Update': 'stock_fin',
    'INDEX_COMPONENTS_Update': 'stock_index',
    'SW_INDEX_Update': 'sw_index',
}


def _incremental_day(value):
    """解析状态接口的 date 参数；缺省为服务器本地今天。"""
    if not value:
        # 项目使用 USE_TZ=False，timezone.now() 是本地 naive datetime；
        # 此时 timezone.localdate() 会拒绝 naive datetime，不能用于默认日期。
        return timezone.now().date()
    try:
        return datetime.strptime(str(value), '%Y-%m-%d').date()
    except (TypeError, ValueError):
        raise ValueError('date 必须是 YYYY-MM-DD')


def _incremental_task_params(task):
    import json
    try:
        value = json.loads(task.task_params or '{}')
        return value if isinstance(value, dict) else {}
    except (TypeError, ValueError):
        return {}


def _incremental_param_code(params):
    for key in ('code', 'index_code', 'IndustryCode', 'industry_code'):
        value = params.get(key)
        if value not in (None, ''):
            text = str(value).strip()
            return text.zfill(6) if text.isdigit() else text
    return '-'


def _incremental_param_date(value):
    if value in (None, ''):
        return ''
    text = str(value).strip()
    if len(text) == 8 and text.isdigit():
        return f'{text[:4]}-{text[4:6]}-{text[6:]}'
    try:
        return datetime.fromisoformat(text).date().isoformat()
    except (TypeError, ValueError):
        return text


def _incremental_task_dates(params):
    start = _incremental_param_date(
        params.get('start_date') or params.get('start') or params.get('date')
    )
    end = _incremental_param_date(
        params.get('end_date') or params.get('end') or params.get('date')
    )
    if start and end and start != end:
        return f'{start} → {end}'
    return start or end or '-'


def _incremental_download_state(task):
    return {
        '待处理': '待下载',
        '处理中': '下载中',
        '成功': '下载成功',
        '失败': '下载失败',
        '已取消': '已取消',
    }.get(task.status, task.status or '-')


def _incremental_csv_state(task):
    # 成功但没有新数据：抓取时发现本地已是最新，不写 CSV。以前这里统一显示
    # 「已产出」，明细里看不出这类任务其实没有文件。
    if task.load_status == 'no_data':
        return '无数据'
    if task.status == '成功':
        return '已产出'
    if task.status == '处理中':
        return '生成中'
    if task.status == '已取消':
        return '-'
    if task.status == '失败':
        return '未产出'
    return '未开始'


def _incremental_load_state(task):
    if task.load_status == 'completed':
        return '已入库'
    if task.load_status == 'no_data':
        return '无需入库'
    if task.load_status == 'failed':
        return '装载失败'
    if task.load_status == 'loading':
        return '装载中'
    if task.status == '成功':
        return '待装载'
    return '-'


def _incremental_item_payload(task, dataset_id, label, job_by_id):
    params = _incremental_task_params(task)
    job = job_by_id.get(task.load_job_id or '')
    error = task.error_message or (job.error_message if job else '') or ''
    code = _incremental_param_code(params)
    # 退市股的任务已取消，不是失败：留着「下载失败 + 报错原文」会让人以为
    # 数据源又出问题了。退市股不再交易，本来就抓不到，报错没有参考价值。
    if task.status == '已取消':
        error = ''
        download_status = '已退市'
    else:
        download_status = _incremental_download_state(task)
    return {
        'task_id': task.task_id,
        'dataset_id': dataset_id,
        'label': label,
        'task_type': task.task_type,
        'code': code,
        'date_range': _incremental_task_dates(params),
        'download_status': download_status,
        'csv_status': _incremental_csv_state(task),
        'load_status': _incremental_load_state(task),
        'load_job_id': task.load_job_id or '',
        'created_at': task.created_at.isoformat(timespec='seconds') if task.created_at else None,
        'ended_at': task.ended_at.isoformat(timespec='seconds') if task.ended_at else None,
        'loaded_at': task.loaded_at.isoformat(timespec='seconds') if task.loaded_at else None,
        'error': error,
    }


def _incremental_dataset_status(*, generated, download_pending, download_running,
                                download_completed, download_failed, pending_files,
                                loaded_codes, active_job, load_failed,
                                pending_to_load=None):
    """按当前动作优先、今日完成结果兜底，给出数据集闭环状态。

    ``generated`` 是今日新建任务数，不能拿来推断当前是否还有待下载任务：
    任务可能昨天生成、今天完成。下载活跃数单独统计，完成态也允许
    ``generated == 0``，否则跨天完成会被误报为「无今日任务」。
    """
    if active_job:
        if active_job.status == 'running':
            return ('装载中', 'running')
        if active_job.status == 'queued':
            return ('装载排队', 'warning')
    if download_running:
        return ('下载中', 'running')
    if download_pending:
        return ('待下载', 'warning')
    if download_failed and download_completed == 0:
        return ('下载失败', 'error')
    if load_failed and loaded_codes == 0:
        return ('装载失败', 'error')
    if pending_files > 0:
        return ('待装载', 'warning')
    # 「待入库」= 已下载完成、但对应的数据还没进 ClickHouse。
    # pending_to_load 是按待装载目录里的代码算的：下载完成但代码还缺最新
    # 交易日的那部分。loaded_codes 来自 ClickHouse 实际覆盖，和它同口径。
    if pending_to_load is not None and pending_to_load > 0:
        return ('待入库', 'warning')
    if download_completed > 0:
        return ('已完成', 'success')
    if generated > 0:
        return ('待处理', 'neutral')
    return ('无今日任务', 'neutral')


def _loaded_codes_from_jobs(dataset_jobs):
    """按今天完成的 load job 关联任务统计已入库的代码数。

    ``source_task_ids`` 只覆盖本次队列运行创建时带入的任务；按代码回填的旧
    任务只写 ``Task.load_job_id``，不会反写这个 JSON 字段。因此两个关联方向
    都要合并，再按任务参数里的股票代码去重。
    """
    from django.db.models import Q

    from stocks.models import LoadJob, Task

    loaded_codes = set()
    for job in dataset_jobs or []:
        if job.status != LoadJob.STATUS_COMPLETED:
            continue
        raw = job.source_task_ids or '[]'
        try:
            ids = json.loads(raw) if isinstance(raw, str) else list(raw)
        except (TypeError, ValueError):
            ids = []
        ids = {str(item) for item in ids if str(item or '').strip()}
        tasks = Task.objects.filter(
            Q(load_job_id=job.job_id) | Q(task_id__in=ids)
        ).only('task_id', 'task_params')
        loaded_codes.update({
            code
            for task in tasks
            if (code := _incremental_param_code(_incremental_task_params(task)))
        })
    return len(loaded_codes)


def _clickhouse_daily_coverage(table_name, codes=None):
    """从 ClickHouse 查某张日线表的实际覆盖情况。

    返回 ``(最新日期, 有该日期数据的代码数)``。传入 ``codes`` 时，额外返回
    这些代码里「还没到最新日期」的数量——那就是真正待入库的量。

    为什么不用任务行的 load_status：任务行的回填依赖 ``source_task_ids``，
    而那只带「本次队列运行」成功的任务。待装载目录里可能还躺着上一轮跑完、
    这一轮才被装载处理的 CSV，那些任务行永远不回填——2026-10-28 实测 5016 条
    下载完成、只有 742 条有回填，差值 4274 条全是这个原因，而数据其实早已
    在 ClickHouse 里。库里的真实覆盖才是权威口径。
    """
    from db.db_pool import get_conn, put_conn

    conn = None
    try:
        conn = get_conn()
        rows = conn.execute(
            f"SELECT max(date), uniqExact(code) FROM {table_name} "
            f"WHERE date = (SELECT max(date) FROM {table_name})"
        )
        if not rows or not rows[0] or not rows[0][0]:
            return None, 0, 0
        latest = rows[0][0]
        latest_text = str(latest)
        if hasattr(latest, 'date'):
            latest_text = latest.date().isoformat()
        covered = int(rows[0][1] or 0)

        pending = 0
        if codes:
            wanted = sorted({str(code) for code in codes if str(code or '').strip()})
            if wanted:
                # 「待入库」= 下载完成了，但库里的最新日期还落后于基准日。
                # 不能拿「库里绝对最新日」当基准：那会让当天正常还没补的股票
                # 全被算成待入库（2026-10-28 实测 4956 只里有 1052 只是当天
                # 正常未补，只有 5 只真落后于基准日）。
                from stocks.trading_calendar import latest_trading_day

                reference = latest_trading_day()
                reference_text = reference.isoformat()
                # 分批查，避免 IN 列表过长；用参数化传日期，max(date) 是
                # datetime，字符串拼接会变成非法 SQL。
                stale = 0
                for start in range(0, len(wanted), 500):
                    chunk = wanted[start:start + 500]
                    # 必须先按 code 取 max(date) 再比：直接对所有行做
                    # date < 基准日 会把「有历史行但今天没更新」的股票也算进去
                    # （每只股票都有几百行早于基准日），结果是全部误判为待入库。
                    stale_rows = conn.execute(
                        f"SELECT uniqExact(code) FROM ("
                        f"SELECT code, toDate(max(date)) AS last_day FROM {table_name} "
                        f"WHERE code IN (%(codes)s) GROUP BY code"
                        f") WHERE last_day < toDate(%(reference)s)",
                        {'reference': reference, 'codes': chunk},
                    )
                    stale += int((stale_rows[0][0] if stale_rows else 0) or 0)
                pending = stale
        return latest_text, covered, pending
    except Exception as exc:
        logger.warning("[增量闭环] 查询 %s 覆盖失败: %s", table_name, exc)
    finally:
        if conn is not None:
            try:
                put_conn(conn)
            except Exception:
                pass
    return None, 0, 0


def _incremental_closure_snapshot(day):
    """聚合某一天的增量闭环，返回 summary/datasets/items。"""
    from django.db.models import Q
    from stocks.csv_archive import DATASET_REGISTRY
    from stocks.models import LoadJob, Task
    from views.restore_backup import pending_load_summary

    start = datetime.combine(day, datetime_time.min)
    end = start + timedelta(days=1)
    task_types = tuple(INCREMENTAL_TASK_DATASETS)

    today_jobs = list(LoadJob.objects.filter(
        Q(created_at__gte=start, created_at__lt=end) |
        Q(ended_at__gte=start, ended_at__lt=end)
    ).order_by('-created_at'))
    active_jobs = list(LoadJob.objects.filter(
        status__in=(LoadJob.STATUS_QUEUED, LoadJob.STATUS_RUNNING)
    ).order_by('-updated_at'))
    relevant_job_ids = {job.job_id for job in today_jobs + active_jobs}

    task_scope = (
        Q(created_at__gte=start, created_at__lt=end) |
        Q(ended_at__gte=start, ended_at__lt=end) |
        Q(loaded_at__gte=start, loaded_at__lt=end) |
        Q(status__in=('待处理', '处理中'))
    )
    if relevant_job_ids:
        task_scope |= Q(load_job_id__in=relevant_job_ids)
    tasks = list(Task.objects.filter(task_scope, task_type__in=task_types))

    all_jobs = {job.job_id: job for job in today_jobs + active_jobs}
    for task in tasks:
        if task.load_job_id and task.load_job_id not in all_jobs:
            try:
                all_jobs[task.load_job_id] = LoadJob.objects.get(job_id=task.load_job_id)
            except LoadJob.DoesNotExist:
                pass

    pending = pending_load_summary()
    pending_by_dataset = {
        item['table_name']: int(item.get('pending_files') or 0)
        for item in pending.get('items', [])
    }

    tasks_by_dataset = {}
    for task in tasks:
        dataset_id = INCREMENTAL_TASK_DATASETS.get(task.task_type)
        if dataset_id:
            tasks_by_dataset.setdefault(dataset_id, []).append(task)

    today_jobs_by_dataset = {}
    for job in today_jobs:
        today_jobs_by_dataset.setdefault(job.dataset_id, []).append(job)

    active_by_dataset = {}
    for job in active_jobs:
        active_by_dataset.setdefault(job.dataset_id, job)

    latest_dates = {}
    for job in LoadJob.objects.filter(
        status=LoadJob.STATUS_COMPLETED,
        dataset_id__in=tuple(DATASET_REGISTRY),
    ).order_by('dataset_id', '-ended_at', '-created_at'):
        latest_dates.setdefault(job.dataset_id, job.table_latest_date)

    dataset_ids = set(tasks_by_dataset)
    dataset_ids.update(today_jobs_by_dataset)
    dataset_ids.update(active_by_dataset)
    dataset_ids.update(
        dataset_id for dataset_id, count in pending_by_dataset.items() if count > 0
    )
    dataset_ids.intersection_update(DATASET_REGISTRY)

    datasets = []
    summary = {
        'generated': 0,
        'download_completed': 0,
        'download_failed': 0,
        'csv_produced': 0,
        'no_data': 0,
        'pending_load_files': int(pending.get('total') or 0),
        'loaded_rows': 0,
        'loaded_codes': 0,
    }
    for dataset_id in sorted(dataset_ids, key=lambda item: DATASET_REGISTRY[item].label):
        dataset_tasks = tasks_by_dataset.get(dataset_id, [])
        dataset_jobs = today_jobs_by_dataset.get(dataset_id, [])
        generated = sum(1 for task in dataset_tasks
                        if task.created_at and start <= task.created_at < end)
        download_pending = sum(1 for task in dataset_tasks
                               if task.status == '待处理')
        download_running = sum(1 for task in dataset_tasks
                               if task.status == '处理中')
        # no_data 是「抓取成功但本地已是最新、没写 CSV」的任务：它没有可装载的
        # 东西，算进下载完成只会让「下载完成 / 已入库」永远差一截（页面上的
        # 待入库多半就是这么来的）。单独统计，不计入完成。
        no_data = sum(1 for task in dataset_tasks
                      if task.status == '成功' and task.load_status == 'no_data'
                      and task.ended_at and start <= task.ended_at < end)
        completed = sum(1 for task in dataset_tasks
                        if task.status == '成功' and task.ended_at and start <= task.ended_at < end
                        and task.load_status != 'no_data')
        failed = sum(1 for task in dataset_tasks
                     if task.status == '失败' and task.ended_at and start <= task.ended_at < end)
        # 下载成功即代表该任务已产出 CSV；旧任务或升级前由旧进程完成的任务
        # 可能还没有 csv_path/load_job_id，不能因此把已产出的文件统计成 0。
        csv_produced = completed
        # 「已入库」按 ClickHouse 的实际覆盖算，不靠任务行的 load_status：
        # 那只覆盖本次队列运行回填过的任务，历史任务行永远不回填，统计会
        # 少算一大截（2026-10-28 实测少算 4274 条，而数据其实都在库里）。
        # 今天下载完成的任务涉及的代码：这些代码里还没到最新交易日的，
        # 就是真正「待入库」的量
        completed_codes = []
        for task in dataset_tasks:
            if task.status != '成功' or not task.ended_at:
                continue
            if not (start <= task.ended_at < end):
                continue
            if task.load_status == 'no_data':
                continue
            code = _incremental_param_code(_incremental_task_params(task))
            if code:
                completed_codes.append(code)
        # 「已入库」按今天的 load job 的 source_task_ids 统计，不看任务行的
        # loaded_at：任务行的回填只覆盖「本次队列运行」成功的任务，历史任务
        # 行永远不回填，统计会少算一大截（2026-10-28 实测 5016 条下载完成、
        # 只有 742 条有回填，差值 4274 条全是这个原因，而数据其实都在库里）。
        #
        # 复权因子表仍按任务行口径：它的 date 是「除权事件日」而非每日行情，
        # 一只股票可能几年没除权，拿 max(date) 判断覆盖没有意义。
        spec = DATASET_REGISTRY[dataset_id]
        if dataset_id in DAILY_QUOTE_DATASETS:
            loaded_codes = _loaded_codes_from_jobs(dataset_jobs)
            # 「待入库」= 下载完成了但数据还没进 ClickHouse。按待装载目录里的
            # 代码与库里的最新日期比对：落后于基准日的才算真缺口。
            _ch_latest, _ch_codes, pending_to_load = _clickhouse_daily_coverage(
                spec.table_name, completed_codes
            )
        else:
            loaded_codes = sum(
                1 for task in dataset_tasks
                if task.load_status == 'completed' and task.loaded_at
                and start <= task.loaded_at < end
            )
            pending_to_load = None
        completed_jobs = [
            job for job in dataset_jobs
            if job.status == LoadJob.STATUS_COMPLETED and job.ended_at
            and start <= job.ended_at < end
        ]
        loaded_rows = sum(int(job.loaded_rows or 0) for job in completed_jobs)
        load_failed = any(
            job.status == LoadJob.STATUS_FAILED and job.ended_at
            and start <= job.ended_at < end
            for job in dataset_jobs
        )
        pending_files = int(pending_by_dataset.get(dataset_id) or 0)
        current_status, status_tone = _incremental_dataset_status(
            generated=generated,
            download_pending=download_pending,
            download_running=download_running,
            download_completed=completed,
            download_failed=failed,
            pending_files=pending_files,
            loaded_codes=loaded_codes,
            active_job=active_by_dataset.get(dataset_id),
            load_failed=load_failed,
            pending_to_load=pending_to_load,
        )
        row = {
            'dataset_id': dataset_id,
            'label': DATASET_REGISTRY[dataset_id].label,
            'generated': generated,
            'download_completed': completed,
            'download_failed': failed,
            'csv_produced': csv_produced,
            'no_data': no_data,
            'pending_load_files': pending_files,
            'loaded_rows': loaded_rows,
            'loaded_codes': loaded_codes,
            'table_latest_date': latest_dates.get(dataset_id) or '',
            'status': current_status,
            'status_tone': status_tone,
        }
        datasets.append(row)
        for key in ('generated', 'download_completed', 'download_failed',
                    'csv_produced', 'no_data', 'loaded_rows', 'loaded_codes'):
            summary[key] += row[key]

    items = []
    for task in tasks:
        dataset_id = INCREMENTAL_TASK_DATASETS.get(task.task_type)
        if dataset_id not in DATASET_REGISTRY:
            continue
        items.append(_incremental_item_payload(
            task, dataset_id, DATASET_REGISTRY[dataset_id].label, all_jobs,
        ))
    items.sort(
        key=lambda item: item.get('loaded_at') or item.get('ended_at') or item.get('created_at') or '',
        reverse=True,
    )
    return summary, datasets, items


class IncrementalStatusView(APIView):
    """GET /api/stocks/update/incremental/status —— 今日增量闭环。

    查询参数：date=YYYY-MM-DD、dataset_id、page、page_size。
    下载完成按 ended_at、入库按 LoadJob.ended_at 统计；DataArchiveJob 不参与。
    """

    def get(self, request):
        try:
            day = _incremental_day(request.query_params.get('date'))
            dataset_id = request.query_params.get('dataset_id') or ''
            if dataset_id and dataset_id not in INCREMENTAL_TASK_DATASETS.values():
                return Response({'error': f'不支持的数据集: {dataset_id}'}, status=400)
            try:
                page = max(1, int(request.query_params.get('page') or 1))
                page_size = min(100, max(1, int(request.query_params.get('page_size') or 20)))
            except (TypeError, ValueError):
                return Response({'error': 'page/page_size 必须是整数'}, status=400)

            summary, datasets, items = _incremental_closure_snapshot(day)
            if dataset_id:
                datasets = [item for item in datasets if item['dataset_id'] == dataset_id]
                items = [item for item in items if item['dataset_id'] == dataset_id]

            total = len(items)
            offset = (page - 1) * page_size
            return Response({
                'date': day.isoformat(),
                'generated_at': timezone.now().isoformat(timespec='seconds'),
                'summary': summary,
                'datasets': datasets,
                'items': items[offset:offset + page_size],
                'pagination': {
                    'page': page,
                    'page_size': page_size,
                    'total': total,
                    'has_more': offset + page_size < total,
                },
            })
        except ValueError as exc:
            return Response({'error': str(exc)}, status=400)


class UpdateFullView(APIView):
    """POST /api/stocks/update/full —— 生成全量日线更新任务。

    请求体可选 ``dry_run=true`` 只预览将入队的股票数量，不启动线程。
    """
    def post(self, request):
        """触发全量更新任务生成：可暂停/继续/停止（暂停/继续/停止见队列接口）。

        传 dry_run=true 时只预览将入队的股票数量，不启动后台线程。
        """
        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")
        if dry_run:
            return Response(self._preview_full())

        result = _start_full_update_thread()
        started = bool(result.get('started')) if isinstance(result, dict) else bool(result)
        with _update_ctrl_lock:
            started_at = _update_ctrl['state']['started_at']
            state_total_codes = _update_ctrl['state']['total_codes']
        return Response({
            'started': started,
            'already_running': bool(result.get('already_running')) if isinstance(result, dict) else False,
            'already_exists': bool(result.get('already_exists')) if isinstance(result, dict) else False,
            'message': result.get('message') if isinstance(result, dict) else '',
            'started_at': started_at,
            'total_codes': result.get('total_codes', state_total_codes) if isinstance(result, dict) else state_total_codes,
            'pending_count': result.get('pending_count') if isinstance(result, dict) else None,
            'processing_count': result.get('processing_count') if isinstance(result, dict) else None,
            'note': '后台执行 akshare 全量更新（日线，可暂停/继续/停止）'
        })

    def _preview_full(self):
        """只统计全量将入队的股票数量，不启动线程。"""
        from stocks.tasks import DownloadDailyTask, QtasksOrm
        try:
            orm = QtasksOrm.get_instance()
            pending = orm.count_tasks(status="待处理", task_type=DownloadDailyTask.taskID())
            processing = orm.count_tasks(status="处理中", task_type=DownloadDailyTask.taskID())
        except Exception as e:
            logger.error("检查已有全量更新任务失败: %s", e)
            pending = processing = 0

        existing = pending + processing
        if existing > 0:
            return {
                'success': True,
                'dry_run': True,
                'started': False,
                'already_exists': True,
                'message': f'已有 {existing} 个全量更新任务待处理/处理中，无需重复生成',
                'pending_count': pending,
                'processing_count': processing,
                'total_codes': existing,
            }

        with _update_ctrl_lock:
            already_running = bool(_update_ctrl['thread'] and _update_ctrl['state']['running'])
        if already_running:
            return {
                'success': True,
                'dry_run': True,
                'started': False,
                'already_running': True,
                'message': '全量任务正在生成中，请不要重复点击',
            }

        try:
            from global_config.stock_info import StockInfo
            total_codes = len(StockInfo.get_all_stocks())
        except Exception as e:
            logger.error("读取股票基础库失败: %s", e)
            total_codes = 0

        return {
            'success': True,
            'dry_run': True,
            'started': False,
            'generated': total_codes,
            'message': f'将为 {total_codes} 只股票生成全量更新任务并入队',
        }


class IncrementalTaskGenerateView(APIView):
    """POST /api/stocks/update/incremental/generate —— 生成股票增量更新任务。

    只入队不下载；``dry_run=true`` 只预览将生成/跳过的数量。
    """
    def post(self, request):
        """生成增量更新任务：只入队，不直接下载。

        传 dry_run=true 时只预览将要生成/跳过的数量，不真正入队。
        """
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import IncrementalUpdateTask, QtasksOrm

        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            before_pending = orm.count_tasks(status="待处理", task_type=IncrementalUpdateTask.taskID())
            before_processing = orm.count_tasks(status="处理中", task_type=IncrementalUpdateTask.taskID())

            conn = get_conn()
            task = IncrementalUpdateTask(orm)
            result = task.generate(
                IncrementalUpdateTask.taskID(),
                "生成股票增量更新任务",
                params={},
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )

            after_pending = orm.count_tasks(status="待处理", task_type=IncrementalUpdateTask.taskID())
            after_processing = orm.count_tasks(status="处理中", task_type=IncrementalUpdateTask.taskID())
            generated = int(result.get("generated", max(0, after_pending - before_pending)) or 0)
            message = f"将生成 {generated} 个增量更新任务" if dry_run else f"已生成 {generated} 个增量更新任务"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "message": message,
                "generated": generated,
                "skipped_no_range": result.get("skipped_no_range", 0),
                "skipped_non_trading": result.get("skipped_non_trading", 0),
                "skipped_duplicate": result.get("skipped_duplicate", 0),
                "skipped_delisted": result.get("skipped_delisted", 0),
                "total": result.get("total", 0),
                "pending_before": before_pending,
                "pending_after": after_pending,
                "processing_before": before_processing,
                "processing_after": after_processing,
            })
        except Exception as e:
            logger.exception("[增量任务生成] API失败: %s", e)
            return Response({
                "success": False,
                "message": "生成增量更新任务失败",
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class IndexFullGenerateView(APIView):
    """POST /api/stocks/update/index/full —— 生成指数全量日线任务。

    ``dry_run=true`` 只返回将入队的指数数量。
    """
    def post(self, request):
        """生成指数全量任务：只入队，由队列写入 index_daily。

        传 dry_run=true 时只返回将入队的指数数量，不真正入队。
        """
        from stocks.tasks import IndexDownloadTask, QtasksOrm
        from stocks.tasks.index_daily import fetch_index_catalog

        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")

        try:
            orm = QtasksOrm.get_instance()
            pending = orm.count_tasks(status="待处理", task_type=IndexDownloadTask.taskID())
            processing = orm.count_tasks(status="处理中", task_type=IndexDownloadTask.taskID())
            existing = pending + processing
            if existing > 0:
                return Response({
                    "success": True,
                    "dry_run": dry_run,
                    "started": False,
                    "already_exists": True,
                    "message": f"已有 {existing} 个指数全量任务待处理/处理中",
                    "pending_count": pending,
                    "processing_count": processing,
                })
            catalog = fetch_index_catalog()
            if dry_run:
                return Response({
                    "success": True,
                    "dry_run": True,
                    "started": False,
                    "generated": len(catalog),
                    "message": f"将生成 {len(catalog)} 个指数日线下载任务",
                })
            task = IndexDownloadTask(orm)
            for item in catalog:
                task.enqueue(item["code"], item["symbol"], item["name"])
            return Response({
                "success": True,
                "dry_run": False,
                "started": True,
                "generated": len(catalog),
                "message": f"已生成 {len(catalog)} 个指数日线下载任务",
            })
        except Exception as e:
            logger.exception("[指数全量任务生成] API失败: %s", e)
            return Response({
                "success": False,
                "message": "生成指数全量任务失败",
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class IndexIncrementalGenerateView(APIView):
    """POST /api/stocks/update/index/incremental —— 生成指数增量任务。

    只入队，由队列把新日期写入 index_daily；``dry_run=true`` 只预览。
    """
    def post(self, request):
        """生成指数增量任务：只入队，由队列把新日期写入 index_daily。

        传 dry_run=true 时只预览将生成/跳过的数量，不真正入队。
        """
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import IndexUpdateTask, QtasksOrm

        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            conn = get_conn()
            task = IndexUpdateTask(orm)
            result = task.generate(
                IndexUpdateTask.taskID(),
                "生成指数增量更新任务",
                params={},
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )
            generated = int(result.get("generated", 0) or 0)
            message = f"将生成 {generated} 个指数增量任务" if dry_run else f"已生成 {generated} 个指数增量任务"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "message": message,
                "generated": generated,
                "skipped_no_range": result.get("skipped_no_range", 0),
                "skipped_non_trading": result.get("skipped_non_trading", 0),
                "skipped_duplicate": result.get("skipped_duplicate", 0),
                "skipped_delisted": result.get("skipped_delisted", 0),
                "total": result.get("total", 0),
            })
        except Exception as e:
            logger.exception("[指数增量任务生成] API失败: %s", e)
            return Response({
                "success": False,
                "message": "生成指数增量任务失败",
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class QueueUpdatePauseView(APIView):
    """POST /api/stocks/update/queue/pause —— 暂停队列消费。"""
    def post(self, request):
        queue_ctrl = get_queue_ctrl()
        if queue_ctrl['state']['running'] and not queue_ctrl['state']['paused']:
            queue_ctrl['state']['paused'] = True
        return Response({'running': queue_ctrl['state']['running'], 'paused': queue_ctrl['state']['paused']})

class QueueUpdateResumeView(APIView):
    """POST /api/stocks/update/queue/resume —— 恢复队列消费。"""
    def post(self, request):
        queue_ctrl = get_queue_ctrl()
        if queue_ctrl['state']['running'] and queue_ctrl['state']['paused']:
            queue_ctrl['state']['paused'] = False
        return Response({'running': queue_ctrl['state']['running'], 'paused': queue_ctrl['state']['paused']})

class QueueUpdateStopView(APIView):
    """POST /api/stocks/update/queue/stop —— 停止队列并回传待处理/处理中计数。"""
    def post(self, request):
        result = request_queue_stop()
        queue_ctrl = get_queue_ctrl()['state']

        pending_count = 0
        processing_count = 0
        try:
            from stocks.tasks import QtasksOrm
            orm = QtasksOrm.get_instance()
            pending_count = orm.count_tasks(status="待处理")
            processing_count = orm.count_tasks(status="处理中")
        except Exception as e:
            logger.warning("[队列结束] 获取任务计数失败: %s", e)

        return Response({
            **result,
            'running': queue_ctrl['running'],
            'paused': queue_ctrl['paused'],
            'stopping': queue_ctrl.get('stopping', False),
            'pending_count': pending_count,
            'processing_count': processing_count,
        })


# QuotePlaceholderView已移除，实时行情功能已取消

class DataStatusView(APIView):
    """GET /api/stocks/status —— 精简的数据与连接池状态。"""
    def get(self, request):
        from db.db_pool import get_pool_stats
        from global_config.stock_info import StockInfo

        trends = []

        try:
            stock_count = StockInfo.get_stock_count()
        except Exception:
            stock_count = 0

        try:
            pool_stats = get_pool_stats()
        except Exception:
            pool_stats = {}

        return Response({
            'trends': trends,
            'stock_count': stock_count,
            'connection_pool': pool_stats,
        })
