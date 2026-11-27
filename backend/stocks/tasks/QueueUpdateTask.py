"""任务队列消费端：多线程消费 SQLite ``tasks`` 表里「待处理」的任务。

_start_queue_update_thread 启动线程池，_worker_thread 原子认领并执行任务；
_queue_ctrl 保存内存态进度，get_queue_performance 据此估算速度与 ETA。队列只
消费、不生产任务（任务由各任务的 generate() 入队）。
"""
from django.conf import settings
from django.utils import timezone
from rest_framework.response import Response
from rest_framework.views import APIView
import threading
import time
import logging
import inspect
import os
import random
import uuid
from collections import deque
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from db.db_pool import get_conn, put_conn

# 配置日志
logger = logging.getLogger(__name__)

# 队列消费默认并发与请求前随机延迟。2026-11-07 的两批 refresh（3267 条）以
# 10 线程零延迟并发打中证/新浪，触发 SSL 断连与限流；默认收到 6 线程并加
# 0.05~0.25 秒错峰。仍可用 QUEUE_UPDATE_MAX_WORKERS / QUEUE_UPDATE_DELAY_*
# 覆盖，压测确认数据源扛得住时再调回去。
DEFAULT_QUEUE_MAX_WORKERS = 6
DEFAULT_REQUEST_DELAY_MIN = 0.05
DEFAULT_REQUEST_DELAY_MAX = 0.25
# 计算实时消费速度所用的滑动窗口（秒）
QUEUE_SPEED_WINDOW_SECONDS = 300


def _get_int_setting(name, default):
    value = getattr(settings, name, os.getenv(name, default))
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _get_float_setting(name, default):
    value = getattr(settings, name, os.getenv(name, default))
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _get_queue_max_workers(total_tasks):
    configured = _get_int_setting("QUEUE_UPDATE_MAX_WORKERS", DEFAULT_QUEUE_MAX_WORKERS)
    configured = max(1, configured)
    return max(1, min(configured, total_tasks))


def _get_request_delay_range():
    """读取请求前随机延迟区间（秒），保证非负且 min<=max。"""
    delay_min = _get_float_setting("QUEUE_UPDATE_DELAY_MIN", DEFAULT_REQUEST_DELAY_MIN)
    delay_max = _get_float_setting("QUEUE_UPDATE_DELAY_MAX", DEFAULT_REQUEST_DELAY_MAX)
    delay_min = max(0.0, delay_min)
    delay_max = max(0.0, delay_max)
    if delay_max < delay_min:
        delay_min, delay_max = delay_max, delay_min
    return delay_min, delay_max


def _wait_random_request_delay(task_type, code):
    """请求前随机等待以错峰；若等待期间收到停止信号返回 True（调用方应放弃本次任务）。"""
    delay_min, delay_max = _get_request_delay_range()
    if delay_max <= 0:
        return False

    delay = random.uniform(delay_min, delay_max)
    logger.debug("[队列限速] type=%s code=%s 请求前随机等待 %.2fs", task_type, code or "-", delay)
    return _queue_ctrl['stop_event'].wait(delay)

# 队列更新独立控制器
_queue_ctrl = {
    'thread_pool': None,
    'stop_event': threading.Event(),
    'state': {
        'running': False,
        'paused': False,
        'stopped': False,
        'updated_count': 0,
        'success_count': 0,
        'failed_count': 0,
        'retry_count': 0,
        'failure_rate': 0.0,
        'total_codes': 0,
        'initial_pending_count': 0,
        'pending_count': 0,
        'processing_count': 0,
        'current_codes': [],  # 改为列表，支持多线程显示
        'started_at': None,
        'ended_at': None,
        'stopping': False,
        'message': '空闲',
        # 熔断信息：连续失败到阈值时写入，界面据此说明「为什么停了」。
        # 这些键必须在初始 state 里就存在，否则取状态时读不到。
        'circuit_break_message': '',
        'circuit_break_task_type': '',
        'circuit_break_limit': 0,
        'circuit_break_at': '',
        'last_failure_error': '',
    },
    'active_threads': 0,
    # 队列启动的单调时钟，用于计算消费速度与已耗时
    'started_monotonic': None,
    # 最近完成时间点（单调时钟），配合滑动窗口估算速度
    'completion_times': deque(maxlen=5000),
    # 本次运行里至少成功过一个的任务类型；队列跑空后据此执行收尾（如 CSV 装载）
    'completed_types': set(),
    # 每个成功任务类型对应的任务 ID；装载完成后按这批 ID 回填闭环状态
    'completed_task_ids': {},
    # 各任务类型的连续失败计数（成功即清零）；达到 CONSECUTIVE_FAILURE_LIMIT 触发熔断
    'consecutive_failures': {},
    # 本机网络故障（DNS/连接）的连续失败计数，与数据源故障分开统计、分开熔断
    'consecutive_network_failures': {},
    'thread_lock': threading.Lock()  # 用于线程安全操作
}


def _last_failure_error_locked(task_type: str = None, task_id: str = None) -> str:
    """取当前熔断任务（或指定类型）的最近失败原因。

    旧实现查全表最近失败，可能把别的任务类型的错误显示成熔断原因；优先当前
    任务、再按任务类型查，仅在历史调用没有上下文时才退回全表最近失败。
    """
    try:
        from stocks.models import Task

        queryset = Task.objects.filter(status="失败").exclude(error_message="")
        queries = []
        if task_id:
            queries.append(queryset.filter(task_id=task_id))
        if task_type:
            queries.append(queryset.filter(task_type=task_type))
        queries.append(queryset)
        task = None
        for candidate in queries:
            task = candidate.order_by("-ended_at").values("error_message").first()
            if task:
                break
    except Exception as exc:  # noqa: BLE001
        logger.warning("[队列熔断] 读取最近失败原因失败: %s", exc)
        return ""
    if not task:
        return ""
    return str(task.get("error_message") or "")[:300]


def _is_environment_broken_error(error_text: str) -> bool:
    """判断失败原因是否为进程递归状态损坏（区别于数据源故障）。

    2026-10-28 故障：长驻 worker 进程里所有抓取瞬间 RecursionError，熔断
    文案却写「疑似数据源故障」，把排查方向带偏了。data_fetch 的
    _retry_wrapper 捕获 RecursionError 时会带专用标记；这里同时兼容原始
    的 RecursionError 文案（未经过 _retry_wrapper 的路径）。
    """
    if not error_text:
        return False
    try:
        from global_config.data_fetch import ENVIRONMENT_BROKEN_MARKER
    except Exception:
        ENVIRONMENT_BROKEN_MARKER = "进程递归状态异常"
    return (
        ENVIRONMENT_BROKEN_MARKER in error_text
        or "maximum recursion depth" in error_text
    )


def explainable_no_data(task) -> bool:
    """识别旧版指数成份任务留下的「双源确定无成份」失败记录。

    判定以 ``load_status='no_data'`` 为单一真源：新版采集代码对
    ``NO_COMPONENTS`` 直接落「成功 + no_data」，迁移 0023/0024 也把历史失败
    规范化成这个终态。错误文本字符串只作遗留兼容 —— 0023 之前还有一版代码
    连 ``error_message`` 都没写（2026-11-07 那 427 条），只靠 marker 匹配会
    命中 0 行，界面继续显示「下载失败」且「失败重试」会反复重跑永久无数据
    的指数。
    """
    def value(key):
        if hasattr(task, 'get'):
            return task.get(key)
        return getattr(task, key, None)

    if value('task_type') != 'INDEX_COMPONENTS_Update':
        return False
    if value('status') != '失败':
        return False
    if str(value('load_status') or '').strip() == 'no_data':
        return True
    error_text = str(value('error_message') or '')
    return (
        'Excel file format cannot be determined' in error_text
        and "'NoneType' object has no attribute 'find'" in error_text
    )


def _record_task_outcome(task_type: str, ok: bool,
                         counts_toward_circuit: bool = True,
                         error_text: str = '') -> bool:
    """记录一次任务成败，返回是否已达到熔断条件。

    连续失败按任务类型分别计数：东财挂了不该连累新浪源的申万任务；
    任何一次成功都清零该类型的计数——偶发失败交错在成功里是正常抖动，
    只有「一口气全失败」才是持续性故障的信号。调用方须已持有 thread_lock。

    ``error_text`` 用于区分故障性质：本机网络故障（DNS 抖动、连接重置）
    用更宽松的阈值 ``NETWORK_FAILURE_LIMIT``，因为它与数据源是否健康无关，
    过早停队列属于过度反应；数据源自身故障仍用 ``CONSECUTIVE_FAILURE_LIMIT``。
    """
    counters = _queue_ctrl.setdefault('consecutive_failures', {})
    network_counters = _queue_ctrl.setdefault('consecutive_network_failures', {})
    if ok:
        counters.pop(task_type, None)
        network_counters.pop(task_type, None)
        return False
    # 永久无成份、停牌等可解释的「无数据」不是数据源故障，不计入熔断，
    # 也不清掉此前真实故障的连续计数。
    if not counts_toward_circuit:
        return False

    if _is_network_failure(error_text):
        network_limit = NETWORK_FAILURE_LIMIT
        if network_limit <= 0:
            # 不单独熔断网络故障：仍走数据源那条计数，但网络故障不占
            # 数据源的连续计数额度，避免 DNS 抖动把数据源熔断也带出来。
            count = counters.get(task_type, 0) + 1
            counters[task_type] = count
            return count >= CONSECUTIVE_FAILURE_LIMIT
        count = network_counters.get(task_type, 0) + 1
        network_counters[task_type] = count
        return count >= network_limit

    limit = CONSECUTIVE_FAILURE_LIMIT
    if limit <= 0:
        return False
    count = counters.get(task_type, 0) + 1
    counters[task_type] = count
    return count >= limit


def _stop_queue_on_shutdown():
    """解释器退出时先让工作线程收工。

    线程池的工作线程不是守护线程，``concurrent.futures`` 在解释器退出阶段会 join
    它们（它自己也注册了 ``threading._register_atexit``）。工作线程只要还能认领到
    任务就不会退出，于是 ``Ctrl-C`` 或 ``runserver`` 的自动重载会一直卡到队列跑空
    ——2026-10-21 实测：保存一个 ``.py`` 后子进程卡在「旧进程还在下载、新代码迟迟
    不生效」。``threading._shutdown`` 按注册的逆序执行回调，这里注册得比
    ``concurrent.futures`` 晚（模块导入时它已经注册过了），所以会先跑，把
    ``stop_event`` 立起来，工作线程下一轮就不再认领新任务。
    """
    try:
        _queue_ctrl['stop_event'].set()
    except Exception:  # pragma: no cover - 退出阶段不应再抛
        pass


if hasattr(threading, '_register_atexit'):  # Python 3.9+；低版本退化为原行为
    threading._register_atexit(_stop_queue_on_shutdown)


def get_queue_ctrl():
    """获取队列控制器（供外部使用）"""
    return _queue_ctrl


def get_queue_performance(pending_count=None, processing_count=None):
    """根据最近一段时间的完成速度估算队列剩余时间。"""
    now_monotonic = time.monotonic()
    with _queue_ctrl['thread_lock']:
        state = _queue_ctrl['state']
        running = bool(state.get('running'))
        paused = bool(state.get('paused'))
        stopping = bool(state.get('stopping'))
        updated_count = int(state.get('updated_count') or 0)
        started_monotonic = _queue_ctrl.get('started_monotonic')
        completion_times = list(_queue_ctrl.get('completion_times') or [])
        state_pending = int(state.get('pending_count') or 0)
        state_processing = int(state.get('processing_count') or 0)

    pending = state_pending if pending_count is None else max(0, int(pending_count or 0))
    processing = state_processing if processing_count is None else max(0, int(processing_count or 0))
    remaining_count = pending + processing
    elapsed_seconds = max(0.0, now_monotonic - started_monotonic) if started_monotonic else 0.0

    window_start = max(
        started_monotonic or now_monotonic,
        now_monotonic - QUEUE_SPEED_WINDOW_SECONDS,
    )
    recent_completions = sum(1 for completed_at in completion_times if completed_at >= window_start)
    sample_seconds = max(0.0, now_monotonic - window_start)
    speed_per_second = recent_completions / sample_seconds if recent_completions and sample_seconds >= 1 else 0.0
    speed_per_minute = round(speed_per_second * 60, 2)

    eta_seconds = None
    estimated_finish_at = None
    if running and not paused and not stopping and remaining_count > 0 and speed_per_second > 0:
        eta_seconds = max(0, int(round(remaining_count / speed_per_second)))
        estimated_finish_at = timezone.now() + timedelta(seconds=eta_seconds)

    return {
        'speed_per_minute': speed_per_minute,
        'eta_seconds': eta_seconds,
        'estimated_finish_at': estimated_finish_at,
        'remaining_count': remaining_count,
        'elapsed_seconds': int(round(elapsed_seconds)),
        'speed_sample_count': recent_completions,
        'estimating': bool(running and not paused and not stopping and remaining_count > 0 and updated_count == 0),
    }


def _refresh_failure_rate_locked():
    """重算失败率（failed / (success+failed)）。调用方须已持有 thread_lock。"""
    processed = (_queue_ctrl['state'].get('success_count') or 0) + (_queue_ctrl['state'].get('failed_count') or 0)
    failed = _queue_ctrl['state'].get('failed_count') or 0
    _queue_ctrl['state']['failure_rate'] = round(failed / processed, 4) if processed else 0.0


# 单条任务最多执行次数（首次 + 1 次重试）。下载类失败大多是网络抖动/限流，
# 重试一次能救回相当一部分；不设上限则遇到持续性故障（接口改版、代码 bug）
# 会把队列变成死循环，几千条任务反复跑。
MAX_TASK_ATTEMPTS = 2

# 连续失败熔断：同一任务类型连续失败这么多条且成功 0 条时，判定数据源或环境
# 出了持续性故障（断网、被限流、接口改版），自动停下队列并把剩余任务留在
# 待处理，等人工确认或下个调度周期再试。没有熔断时，2026-10-24 凌晨东财接口
# 整体不可达，4600+ 条 ETF 任务在 20 分钟内全部跑成失败、又各自重试一遍。
# 设 0 或负数关闭熔断。
CONSECUTIVE_FAILURE_LIMIT = _get_int_setting("QUEUE_CONSECUTIVE_FAILURE_LIMIT", 30)

# 本机网络故障（DNS 解析失败、连接被重置、连接超时）走单独的熔断阈值。
#
# 背景：2026-11-18 18:32~18:49 本机 DNS 短暂解析失败（Errno 8
# nodename nor servname），新浪与东财双双不可达，ETF_Update 连续 30 条
# 失败正好撞上默认阈值 30，队列被误判成「数据源持续故障」当场熔断。
# 但 DNS 抖动只影响本机网络，与数据源本身无关；而且每条任务本身还会
# 再重试一次，重试成功的概率很高，用同一个阈值停队列属于过度反应。
#
# 因此网络类故障放宽阈值：让它有更多机会自愈或至少把失败原因暴露出来，
# 而不是第一条就把整条队列掐掉。设 0 或负数表示网络故障不单独熔断
# （仍走数据源那条阈值）。
NETWORK_FAILURE_LIMIT = _get_int_setting("QUEUE_NETWORK_FAILURE_LIMIT", 120)

# 网络类故障的特征串。命中即判定为「本机网络问题」而非数据源故障。
# 与 global_config.data_fetch._NETWORK_RETRY_MARKERS 同源，但这里额外
# 覆盖 DNS 解析失败（Errno 8）与连接超时——那两类在抓取层不算重试标记，
# 却恰恰是最典型的本机网络抖动。
_NETWORK_FAILURE_MARKERS = (
    "nodename nor servname",
    "Name or service not known",
    "Temporary failure in name resolution",
    "Max retries exceeded",
    "Connection reset",
    "Connection aborted",
    "RemoteDisconnected",
    "SSLEOFError",
    "EOF occurred in violation of protocol",
    "Read timed out",
    "Connection refused",
    "nodename",
    "getaddrinfo",
    "NewConnectionError",
    "ProxyError",
    "HTTPError",
)


def _is_network_failure(error_text: str) -> bool:
    """判断失败原因是否属于本机网络故障（区别于数据源自身故障）。"""
    if not error_text:
        return False
    text = str(error_text)
    return any(marker in text for marker in _NETWORK_FAILURE_MARKERS)


def _should_retry(item) -> bool:
    """是否还能再重试一次。attempt 是已重试次数，首次执行为 0。"""
    try:
        attempt = int(item.get('attempt') or 0)
    except (TypeError, ValueError):
        attempt = 0
    return attempt + 1 < MAX_TASK_ATTEMPTS


def enqueue_retry(orm, item, retryable: bool = None):
    """把失败任务按原参数重新入队，返回新 task_id；不该重试时返回 None。

    原任务保留「失败」记录，新任务是一条干净记录（attempt+1），这样：
    - 失败次数统计不会被重试抹掉；
    - 任务列表里能看出「这条是第几次尝试」；
    - 重试任务同样进 active_codes 去重，避免期间又被生成一遍。

    **同参数只允许存在一条待处理的重试任务**。2026-11-06 之前的实现会
    无条件插入，于是同一个失败任务每被重置一次就多出一条重试任务：
    队列消费失败 → 插入重试 → 前端「失败重试」把失败任务批量改回待处理
    → 原始任务再次失败 → 再插入重试 → 重复任务不断增生。实测 6 只停牌
    股产生了 78 条重复失败任务。

    这里在插入前查一次「待处理/处理中」里是否已有同参数任务：有就复用
    那条，不再插入新的。
    """
    if retryable is False or not _should_retry(item):
        return None

    task_type = item.get('task_type') or ''
    task_params = item.get('task_params') or '{}'

    duplicate_id = None
    finder = getattr(orm, 'find_pending_duplicate', None)
    if callable(finder):
        try:
            duplicate_id = finder(task_type, task_params)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[队列重试] 查重失败 task_id=%s: %s",
                           item.get('task_id'), exc)
    if duplicate_id:
        logger.info(
            "[队列重试] 同参数任务已存在，跳过重复入队 task_id=%s type=%s "
            "existing=%s",
            item.get('task_id'), task_type, duplicate_id,
        )
        return duplicate_id

    attempt = int(item.get('attempt') or 0) + 1
    new_id = uuid.uuid4().hex
    desc = (item.get('task_desc') or '') + f'（第 {attempt} 次重试）'
    # 优先级递减，排到队尾：重试任务等当前批次跑完再试，天然形成退避
    priority = int(item.get('priority') or 0) - 1
    orm.insert_task(
        new_id,
        task_type,
        desc,
        task_params,
        priority,
        '待处理',
        attempt=attempt,
    )
    return new_id


def _run_finalizers():
    """队列跑空后，为本次跑过的任务类型各执行一次收尾。

    复权因子、财务数据、指数成份都是「逐只抓取写 CSV」，装载却是整目录的批量
    操作；放在单个任务里会重复执行 N 次，只能等队列空了统一做。只对本次至少成功
    过一个任务的类型调用——全部失败时装载没有新数据可导，白跑一趟。
    """
    from stocks.tasks import TASK_CLASSES

    with _queue_ctrl['thread_lock']:
        task_types = sorted(_queue_ctrl.get('completed_types') or [])
        completed_ids = _queue_ctrl.get('completed_task_ids') or {}
        task_ids_by_type = {
            task_type: sorted(set(completed_ids.get(task_type) or []))
            for task_type in task_types
        }
        _queue_ctrl['completed_types'] = set()
        _queue_ctrl['completed_task_ids'] = {}

    for task_type in task_types:
        task_cls = TASK_CLASSES.get(task_type)
        if task_cls is None or getattr(task_cls, 'finalize', None) is None:
            continue
        try:
            finalize = task_cls.finalize
            params = inspect.signature(finalize).parameters
            if 'task_ids' in params:
                message = finalize(task_ids=task_ids_by_type.get(task_type) or [])
            else:
                # 兼容测试替身与外部任务类尚未升级的 finalize(stats=None)
                message = finalize()
        except Exception:
            logger.exception("[队列收尾] type=%s 执行失败", task_type)
            continue
        if message:
            logger.info("[队列收尾] type=%s %s", task_type, message)


def _shutdown_executor(executor):
    """关闭线程池：取消尚未开始的任务，不等已在执行的任务结束。"""
    if not executor:
        return
    try:
        executor.shutdown(wait=False, cancel_futures=True)
    except TypeError:
        executor.shutdown(wait=False)
    except Exception as e:
        logger.warning("[队列自愈] 关闭旧线程池失败: %s", e)


def _reset_stale_queue_state(message):
    """重置只剩内存状态、数据库已无处理中任务的旧队列。"""
    with _queue_ctrl['thread_lock']:
        old_executor = _queue_ctrl.get('thread_pool')
        _queue_ctrl['stop_event'].set()
        _queue_ctrl['state'].update({
            'running': False,
            'paused': False,
            'stopped': True,
            'processing_count': 0,
            'current_codes': [],
            'ended_at': timezone.now(),
            'stopping': False,
            'message': message,
        })
        _queue_ctrl['thread_pool'] = None
        _queue_ctrl['active_threads'] = 0

    _shutdown_executor(old_executor)


def reconcile_queue_state(pending_count=None, processing_count=None):
    """修正队列内存状态和数据库任务状态不一致导致的假运行。"""
    from stocks.tasks import QtasksOrm

    with _queue_ctrl['thread_lock']:
        running = bool(_queue_ctrl['state'].get('running'))

    if processing_count is None:
        try:
            processing_count = QtasksOrm.get_instance().count_tasks(status="处理中")
        except Exception as e:
            logger.warning("[队列自愈] 检查处理中任务失败: %s", e)
            return False

    if pending_count is None:
        try:
            from stocks.tasks import QtasksOrm
            pending_count = QtasksOrm.get_instance().count_tasks(status="待处理")
        except Exception:
            pending_count = 0

    if not running:
        if processing_count > 0:
            recovered_count = QtasksOrm.get_instance().reset_processing_tasks_to_pending()
            if recovered_count > 0:
                logger.warning("[队列自愈] 队列未运行，但数据库残留处理中=%s，已回收到待处理", recovered_count)
                return True
        return False

    if processing_count <= 0 and pending_count > 0:
        logger.warning("[队列自愈] 控制器显示运行中，但数据库处理中=0、待处理=%s，已重置为可重新启动", pending_count)
        _reset_stale_queue_state('检测到旧队列状态已失效，可重新启动任务队列')
        return True

    return False


def _worker_thread():
    """多线程任务处理函数"""
    import logging
    logger = logging.getLogger(__name__)
    from stocks.tasks import TASK_CLASSES, QtasksOrm
    
    # 每个线程独立获取连接
    conn = None
    orm = None
    thread_id = threading.get_ident()
    current_task_code = None
    current_task_started_at = None
    current_task_started_wall = None
    
    try:
        # 从连接池获取连接
        conn = get_conn()
        orm = QtasksOrm.get_instance()
        
        while not _queue_ctrl['stop_event'].is_set():
            # 解释器退出（Ctrl-C、runserver 自动重载）时由 _stop_queue_on_shutdown
            # 立起 stop_event，这里下一轮就会跳出，进程才退得干净。
            # 检查是否暂停
            while _queue_ctrl['state']['paused']:
                if _queue_ctrl['stop_event'].is_set():
                    break
                time.sleep(0.2)
            if _queue_ctrl['stop_event'].is_set():
                break

            # 原子认领下一个待处理任务；返回时任务状态已是“处理中”。
            item = orm.next_pending_task()
            if not item:
                break

            tid = item.get('task_id')
            # 认领后任务已是「处理中」。用 try/finally 把「认领 → 执行 → 落状态」圈在一起：
            # 执行体抛错、或最终 update_task_status 失败时，finally 必须把当前 tid 落到终态，
            # 否则该任务会永久停留在「处理中」，只能等进程重启才被 reset_processing_tasks_to_pending 回收。
            status_finalized = False
            try:
                taskType = item.get('task_type')

                # 解析参数获取股票代码（用于日志）
                try:
                    import json
                    params = json.loads(item.get('task_params') or '{}')
                except Exception:
                    params = {}
                log_code = params.get('code', 'N/A')

                current_task_started_at = time.perf_counter()
                current_task_started_wall = time.strftime("%Y-%m-%d %H:%M:%S")
                logger.debug("[队列任务] thread=%s task_id=%s type=%s code=%s 认领成功", thread_id, tid, taskType, log_code)

                # 解析参数，获取代码信息
                try:
                    import json
                    params = json.loads(item.get('task_params') or '{}')
                except Exception:
                    params = {}

                code = params.get('code')
                if not code and isinstance(params.get('codes'), list) and params.get('codes'):
                    code = params.get('codes')[0]
                current_task_code = code or item.get('task_type')

                # 更新当前处理的代码列表
                with _queue_ctrl['thread_lock']:
                    if current_task_code not in _queue_ctrl['state']['current_codes']:
                        _queue_ctrl['state']['current_codes'].append(current_task_code)
                    _queue_ctrl['state']['processing_count'] = len(_queue_ctrl['state']['current_codes'])

                # 根据类型构造任务：task_type -> 类的映射集中在 stocks.tasks.TASK_CLASSES
                task_cls = TASK_CLASSES.get(taskType)
                task = task_cls() if task_cls is not None else None
                if task is None:
                    # 更新任务状态为失败
                    orm.update_task_status(tid, "失败")
                    status_finalized = True
                    with _queue_ctrl['thread_lock']:
                        _queue_ctrl['state']['updated_count'] += 1
                        _queue_ctrl['state']['failed_count'] += 1
                        _queue_ctrl['completion_times'].append(time.monotonic())
                        _refresh_failure_rate_locked()
                        if current_task_code in _queue_ctrl['state']['current_codes']:
                            _queue_ctrl['state']['current_codes'].remove(current_task_code)
                        _queue_ctrl['state']['processing_count'] = len(_queue_ctrl['state']['current_codes'])
                    continue

                # 设置任务属性
                task.task_id = item.get('task_id')
                task.task_type = item.get('task_type')
                task.task_desc = item.get('task_desc')
                task.params_str = item.get('task_params') or '{}'
                task.priority = item.get('priority') or 0

                if _wait_random_request_delay(taskType, current_task_code):
                    orm.update_task_status(tid, "待处理")
                    status_finalized = True
                    with _queue_ctrl['thread_lock']:
                        if current_task_code in _queue_ctrl['state']['current_codes']:
                            _queue_ctrl['state']['current_codes'].remove(current_task_code)
                        _queue_ctrl['state']['processing_count'] = len(_queue_ctrl['state']['current_codes'])
                    logger.info("[队列任务] type=%s code=%s 请求前收到结束信号，任务已回到待处理", taskType, current_task_code)
                    break

                # 执行任务
                ok = False
                logger.debug(
                    "[队列任务开始] time=%s thread=%s task_id=%s type=%s code=%s",
                    current_task_started_wall,
                    thread_id,
                    task.task_id,
                    task.task_type,
                    current_task_code,
                )
                try:
                    ok = task.run(conn=conn)
                except Exception as e:
                    logger.error("[队列任务] thread=%s task_id=%s type=%s code=%s 执行失败: %s", thread_id, task.task_id, task.task_type, log_code, str(e))
                    ok = False
                    task.record_error(str(e))
                retryable = bool(getattr(task, 'retryable', True))
                counts_toward_circuit = bool(
                    getattr(task, 'counts_toward_circuit', True))
                # 成功但没产出 CSV（抓取时发现本地已是最新）：没有可装载的东西。
                # 单独记成 no_data，避免它算进「下载完成」把数据集顶成「待入库」。
                no_new_data = bool(ok and getattr(task, 'no_new_data', False))

                # 更新任务状态
                failure_reason = ''
                try:
                    orm.update_task_status(task.task_id, "成功" if ok else "失败")
                    # 失败时把原因落到任务表：只写日志的话，界面上只剩一句
                    # 「队列已停止」，没人知道是接口挂了还是代码错了。
                    if not ok:
                        error_text = str(getattr(task, 'last_error', '') or '').strip()
                        if not error_text:
                            # 旧版任务只打日志、不写 last_error，失败记录就会变成
                            # 「无原因」，事后既无法归因也无法区分「确定无数据」与
                            # 真实故障（2026-11-07 那 427 条空错误失败即由此而来）。
                            # 兜底写一条带任务参数的文本，保证失败一定可追溯。
                            params_str = getattr(task, 'params_str', '') or '{}'
                            error_text = (
                                f'{task.task_type or taskType} 返回失败但未记录原因；'
                                f'params={params_str}'
                            )
                        failure_reason = error_text
                        orm.update_task_error(task.task_id, error_text)
                    if no_new_data:
                        orm.update_task_load_state([task.task_id], load_status='no_data')
                    status_finalized = True
                    elapsed = (time.perf_counter() - current_task_started_at) if current_task_started_at else 0
                    task_ended_wall = time.strftime("%Y-%m-%d %H:%M:%S")
                    logger.debug(
                        "[队列任务结束] start=%s end=%s elapsed=%.2fs thread=%s task_id=%s type=%s code=%s status=%s",
                        current_task_started_wall or "-",
                        task_ended_wall,
                        elapsed,
                        thread_id,
                        task.task_id,
                        task.task_type,
                        current_task_code,
                        "成功" if ok else "失败",
                    )
                except Exception as e:
                    logger.error("[队列任务] thread=%s task_id=%s 更新状态失败: %s", thread_id, task.task_id, str(e))
                finally:
                    current_task_started_at = None
                    current_task_started_wall = None

                # 更新状态统计
                circuit_broken = False
                with _queue_ctrl['thread_lock']:
                    _queue_ctrl['state']['updated_count'] += 1
                    _queue_ctrl['completion_times'].append(time.monotonic())
                    if ok:
                        _queue_ctrl['state']['success_count'] += 1
                        # 记下成功过的类型，队列跑空后据此执行收尾（CSV 装载）。
                        # setdefault：测试会整体替换 _queue_ctrl，别假设键一定在。
                        _queue_ctrl.setdefault('completed_types', set()).add(taskType)
                        # no_data（本次抓取无产出、没生成 CSV）不能进回填清单：
                        # finalize 会把 completed_task_ids 当作 source_task_ids
                        # 无差别回填成 completed，覆盖掉上面刚写的 no_data，
                        # 这些任务就会被算进「下载完成」却永远不被 ClickHouse
                        # 覆盖，数据集一直显示「待入库」（2026-11-18 ETF
                        # 530080 实测：下载完成 1668 / 已入库 1667）。
                        if not no_new_data:
                            _queue_ctrl.setdefault('completed_task_ids', {}).setdefault(
                                taskType, set()
                            ).add(task.task_id)
                    else:
                        _queue_ctrl['state']['failed_count'] += 1
                    _refresh_failure_rate_locked()
                    # 连续失败熔断：同一类型一口气失败太多条且零成功，说明数据源
                    # 或环境出了持续性故障；早停能把剩余任务保在待处理，不白跑。
                    circuit_broken = _record_task_outcome(
                        taskType, ok,
                        counts_toward_circuit=counts_toward_circuit,
                        error_text=failure_reason,
                    )
                    if current_task_code in _queue_ctrl['state']['current_codes']:
                        _queue_ctrl['state']['current_codes'].remove(current_task_code)
                    _queue_ctrl['state']['processing_count'] = len(_queue_ctrl['state']['current_codes'])

                # 失败自动重试：原任务保留失败记录，新任务按原参数重新入队。
                # 队列正在结束时不重试，否则「结束」后又会冒出新任务。
                if not ok and not _queue_ctrl['stop_event'].is_set():
                    try:
                        retry_id = enqueue_retry(orm, item, retryable=retryable)
                        if retry_id:
                            attempt = int(item.get('attempt') or 0) + 1
                            logger.warning(
                                "[队列重试] thread=%s task_id=%s type=%s code=%s 失败，"
                                "已重新入队 %s（第 %s 次）",
                                thread_id, tid, taskType, current_task_code, retry_id, attempt)
                            with _queue_ctrl['thread_lock']:
                                _queue_ctrl['state']['retry_count'] = \
                                    (_queue_ctrl['state'].get('retry_count') or 0) + 1
                    except Exception as e:
                        logger.error("[队列重试] task_id=%s 重新入队失败: %s", tid, str(e))

                # 熔断在重试入队之后触发：当前失败任务照常留下失败记录与重试机会，
                # 但队列整体停下来，待处理任务保持原状等人工或下个调度周期。
                if circuit_broken:
                    # 先读最近失败原因再定性：递归爆栈说明进程状态已损坏，
                    # 重启队列无效、必须重启后端进程（2026-10-28 故障复盘：
                    # 熔断文案误报「数据源故障」，排查方向被带偏）；其余才按
                    # 数据源故障提示。
                    with _queue_ctrl['thread_lock']:
                        last_failure_error = _last_failure_error_locked(
                            task_type=taskType, task_id=tid)
                    # 故障性质决定「怎么恢复」：递归爆栈要重启进程；本机网络
                    # 故障（DNS 抖动、连接重置）重试即可自愈；其余按数据源故障查。
                    if _is_environment_broken_error(last_failure_error):
                        failure_kind = '疑似进程环境异常（递归爆栈）'
                        recovery_hint = '重启后端进程后才能恢复，仅重启队列无效'
                        break_limit = CONSECUTIVE_FAILURE_LIMIT
                    elif _is_network_failure(last_failure_error):
                        failure_kind = '疑似本机网络故障（DNS/连接）'
                        recovery_hint = '确认网络恢复后点击「启动」继续，无需重新生成任务'
                        break_limit = NETWORK_FAILURE_LIMIT
                    else:
                        failure_kind = '疑似数据源持续故障'
                        recovery_hint = '检查数据源后可重新启动'
                        break_limit = CONSECUTIVE_FAILURE_LIMIT
                    logger.error(
                        "[队列熔断] type=%s 连续失败 %d 条且零成功，%s，"
                        "自动停止队列；剩余任务保留在待处理",
                        taskType, break_limit, failure_kind)
                    try:
                        from stocks.notifications import send_alert
                        send_alert(
                            '队列熔断',
                            f'任务类型 {taskType} 连续失败 {break_limit} 条且零成功，'
                            f'队列已自动停止，剩余任务保留待处理，{failure_kind}，{recovery_hint}',
                            level='error',
                        )
                    except Exception:
                        logger.warning("[队列熔断] 发送告警失败（不影响熔断动作）")
                    request_queue_stop()
                    # 停止原因写进 state，最后退出的线程汇总状态时沿用这条文案
                    #（否则会被「队列已停止，剩余 N 个待处理」覆盖，看不出是熔断）。
                    with _queue_ctrl['thread_lock']:
                        _queue_ctrl['state']['circuit_break_message'] = (
                            f'已熔断停止：{taskType} 连续失败 {break_limit} 条且零成功，'
                            f'{failure_kind}；剩余任务保留待处理，{recovery_hint}'
                        )
                        _queue_ctrl['state']['message'] = _queue_ctrl['state']['circuit_break_message']
                        # 界面上要能说清「哪类任务、什么阈值、错在哪一条」，
                        # 不能只有一句「已停止」。
                        _queue_ctrl['state']['circuit_break_task_type'] = taskType
                        _queue_ctrl['state']['circuit_break_limit'] = break_limit
                        _queue_ctrl['state']['circuit_break_at'] = timezone.now().isoformat()
                        _queue_ctrl['state']['last_failure_error'] = last_failure_error
                        logger.error(
                            "[队列熔断] 最近失败原因: %s",
                            last_failure_error or '(任务表里没有错误信息)',
                        )
                    break

                # 短暂休眠，避免CPU占用过高
                time.sleep(0.01)
            finally:
                # 兜底：认领后未能落终态（执行体抛错，或最终 update_task_status 失败）时，
                # 把任务置为失败，避免永久卡在「处理中」。
                if not status_finalized and tid:
                    try:
                        orm.update_task_status(tid, "失败")
                        # 这条路径同样会产生「失败但错误为空」的记录，补上原因。
                        error_writer = getattr(orm, 'update_task_error', None)
                        if callable(error_writer):
                            error_writer(
                                tid,
                                "队列未能落终态（执行体异常或状态写回失败），已兜底置为失败",
                            )
                        logger.error("[队列任务] thread=%s task_id=%s 未落终态，已兜底置为失败", thread_id, tid)
                    except Exception as e:
                        logger.error("[队列任务] thread=%s task_id=%s 兜底置失败仍异常: %s", thread_id, tid, str(e))
    except Exception as e:
        logger.error("[队列任务] thread=%s 工作线程执行失败: %s", thread_id, str(e))
    finally:
        # 清理资源
        if conn:
            try:
                put_conn(conn)
            except Exception as e:
                logger.error("[队列任务] thread=%s 归还连接到连接池失败: %s", thread_id, str(e))

        # Django 的 SQLite 连接是线程私有的，后台线程不走请求周期，没人替它关闭。
        # 线程退出时主动关掉，否则每起一次队列就漏一个连接（WAL 下还会留着读句柄）。
        try:
            from django.db import connection as django_connection
            django_connection.close()
        except Exception as e:
            logger.warning("[队列任务] thread=%s 关闭 SQLite 连接失败: %s", thread_id, str(e))
        
        # 移除当前代码
        if current_task_code:
            with _queue_ctrl['thread_lock']:
                if current_task_code in _queue_ctrl['state']['current_codes']:
                    _queue_ctrl['state']['current_codes'].remove(current_task_code)
                _queue_ctrl['state']['processing_count'] = len(_queue_ctrl['state']['current_codes'])
                    
        # 更新活动线程数
        should_finalize = False
        with _queue_ctrl['thread_lock']:
            _queue_ctrl['active_threads'] = max(0, _queue_ctrl['active_threads'] - 1)
            # 如果所有线程都完成，更新控制器状态
            if _queue_ctrl['active_threads'] == 0:
                _queue_ctrl['state']['running'] = False
                _queue_ctrl['state']['stopped'] = _queue_ctrl['stop_event'].is_set()
                _queue_ctrl['state']['stopping'] = False
                _queue_ctrl['state']['ended_at'] = timezone.now()
                _queue_ctrl['state']['processing_count'] = 0
                pending_count = _queue_ctrl['state'].get('pending_count') or 0
                try:
                    if orm:
                        pending_count = orm.count_tasks(status="待处理")
                        _queue_ctrl['state']['pending_count'] = pending_count
                except Exception as e:
                    logger.warning("[队列结束] 获取待处理任务数失败: %s", e)

                stopped_with_pending = _queue_ctrl['state']['stopped'] and pending_count > 0
                # 熔断时的文案由触发线程写进 consecutive_failures 之后（见下），
                # 这里不覆盖：其他停止路径维持原有文案。
                if not _queue_ctrl['state'].get('circuit_break_message'):
                    _queue_ctrl['state']['message'] = (
                        f'队列已停止，剩余 {pending_count} 个待处理，点击启动可继续'
                        if stopped_with_pending
                        else '队列执行完成'
                    )
                _queue_ctrl['thread_pool'] = None
                started_at = _queue_ctrl['state'].get('started_at')
                ended_at = _queue_ctrl['state'].get('ended_at')
                elapsed = (ended_at - started_at).total_seconds() if started_at and ended_at else 0
                # 只有正常跑空才收尾：中途停止时剩余任务还会继续写 CSV，
                # 此刻装载只是白跑一趟，等恢复后再次跑空时统一做。
                should_finalize = not stopped_with_pending
                logger.info(
                    "%s total=%d processed=%d success=%d failed=%d pending=%d elapsed=%.2fs",
                    "[队列停止]" if stopped_with_pending else "[队列完成]",
                    _queue_ctrl['state'].get('total_codes') or 0,
                    _queue_ctrl['state'].get('updated_count') or 0,
                    _queue_ctrl['state'].get('success_count') or 0,
                    _queue_ctrl['state'].get('failed_count') or 0,
                    pending_count,
                    elapsed,
                )

        # 收尾必须在锁外执行：finalize 里可能启动装载、读写文件，耗时不确定；
        # 而且 _queue_ctrl 的锁在测试替身里是普通 Lock（非重入），在锁内调用会死锁。
        if should_finalize:
            _run_finalizers()


def _start_queue_update_thread():
    """启动队列更新多线程处理"""
    import logging
    logger = logging.getLogger(__name__)

    from stocks.tasks import QtasksOrm

    orm = QtasksOrm.get_instance()

    with _queue_ctrl['thread_lock']:
        if _queue_ctrl['thread_pool'] or _queue_ctrl['state']['running']:
            if _queue_ctrl['state'].get('stopping'):
                return {
                    'started': False,
                    'already_running': True,
                    'stopping': True,
                    'message': '任务队列正在结束，请稍候',
                }
            try:
                db_processing_count = orm.count_tasks(status="处理中")
            except Exception as e:
                logger.warning("[队列启动] 检查数据库处理中任务失败: %s", e)
                db_processing_count = len(_queue_ctrl['state'].get('current_codes') or [])

            if db_processing_count <= 0:
                logger.warning("[队列自愈] 控制器显示运行中，但数据库无处理中任务，重置后重新启动")
                needs_stale_reset = True
            else:
                needs_stale_reset = False

            if not needs_stale_reset:
                logger.info("[队列启动] 队列已在运行中，跳过启动")
                return {
                    'started': False,
                    'already_running': True,
                    'message': f'任务队列已在运行中，当前处理中 {db_processing_count} 个',
                    'processing_count': db_processing_count,
                }

    if _queue_ctrl['thread_pool'] or _queue_ctrl['state']['running']:
        _reset_stale_queue_state('检测到旧队列状态已失效，已自动重置')

    if reconcile_queue_state():
        logger.info("[队列启动] 已回收孤儿处理中任务，准备重新消费")

    with _queue_ctrl['thread_lock']:
        if _queue_ctrl['thread_pool'] or _queue_ctrl['state']['running']:
            logger.info("[队列启动] 队列已在运行中，跳过启动")
            return {
                'started': False,
                'already_running': True,
                'message': '任务队列已在运行中',
            }
            
        _queue_ctrl['stop_event'].clear()
        _queue_ctrl['completed_types'] = set()
        _queue_ctrl['completed_task_ids'] = {}
        # 上次运行的熔断计数与文案不带到这次运行：重新启动意味着人工已确认环境恢复
        _queue_ctrl['consecutive_failures'] = {}
        _queue_ctrl['consecutive_network_failures'] = {}
        _queue_ctrl['state'].update({
            'running': True,
            'paused': False,
            'stopped': False,
            'stopping': False,
            'updated_count': 0,
            'success_count': 0,
            'failed_count': 0,
            'retry_count': 0,
            'failure_rate': 0.0,
            'total_codes': 0,
            'initial_pending_count': 0,
            'pending_count': 0,
            'processing_count': 0,
            'current_codes': [],
            'started_at': timezone.now(),
            'ended_at': None,
            'message': '队列启动中',
            'circuit_break_message': '',
        })
        _queue_ctrl['active_threads'] = 0
        _queue_ctrl['started_monotonic'] = time.monotonic()
        _queue_ctrl['completion_times'].clear()
    
    try:
        # 启动前先清掉存量退市股任务：退市股永远抓不到数据，留在队列里只会
        # 反复失败、反复重试，把队列拖到熔断（2026-11-01）。认领环节也会兜底
        # 跳过，这里先把存量清掉，让界面上的「待处理数」一开始就是真实值。
        try:
            from stocks.tasks.tasksOrm import cancel_delisted_pending_tasks

            cancelled = cancel_delisted_pending_tasks()
            if cancelled:
                logger.info("[队列启动] 已取消 %d 条退市股存量任务", cancelled)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[队列启动] 清理退市股任务失败（不影响队列启动）: %s", exc)

        # 获取待处理任务总数
        total_tasks = orm.count_tasks(status="待处理")

        if total_tasks <= 0:
            now = timezone.now()
            with _queue_ctrl['thread_lock']:
                _queue_ctrl['state'].update({
                    'running': False,
                    'paused': False,
                    'stopped': False,
                    'updated_count': 0,
                    'success_count': 0,
                    'failed_count': 0,
                    'retry_count': 0,
                    'failure_rate': 0.0,
                    'total_codes': 0,
                    'initial_pending_count': 0,
                    'pending_count': 0,
                    'processing_count': 0,
                    'current_codes': [],
                    'started_at': None,
                    'ended_at': now,
                    'stopping': False,
                    'message': '没有待处理任务',
                })
                _queue_ctrl['thread_pool'] = None
                _queue_ctrl['active_threads'] = 0
                _queue_ctrl['started_monotonic'] = None
                _queue_ctrl['completion_times'].clear()
            logger.info("[队列启动] 没有待处理任务，未启动")
            return {
                'started': False,
                'no_pending': True,
                'message': '没有待处理任务',
                'total_codes': 0,
                'pending_count': 0,
                'processing_count': 0,
            }
        
        # 创建线程池，根据配置动态调整线程数；默认 10，数据源在每只股票下载时随机错开。
        max_workers = _get_queue_max_workers(total_tasks)
        
        # 创建线程池
        executor = ThreadPoolExecutor(max_workers=max_workers)
        
        with _queue_ctrl['thread_lock']:
            _queue_ctrl['state'].update({
                'total_codes': total_tasks,
                'initial_pending_count': total_tasks,
                'pending_count': total_tasks,
                'processing_count': 0,
                'message': '队列运行中',
            })
            _queue_ctrl['thread_pool'] = executor
        
        # 提交任务
        for _ in range(max_workers):
            with _queue_ctrl['thread_lock']:
                _queue_ctrl['active_threads'] += 1
            executor.submit(_worker_thread)
        
        delay_min, delay_max = _get_request_delay_range()
        logger.info(
            "[队列启动] 待处理任务=%d 工作线程=%d 请求随机延迟=%.1f~%.1fs",
            total_tasks,
            max_workers,
            delay_min,
            delay_max,
        )
        return {
            'started': True,
            'message': '任务队列已启动',
            'total_codes': total_tasks,
            'pending_count': total_tasks,
            'processing_count': 0,
            'max_workers': max_workers,
            'request_delay_min': delay_min,
            'request_delay_max': delay_max,
        }
    except Exception as e:
        logger.error(f"启动队列更新线程池失败: {str(e)}")
        with _queue_ctrl['thread_lock']:
            _queue_ctrl['state']['running'] = False
            _queue_ctrl['state']['ended_at'] = timezone.now()
            _queue_ctrl['state']['message'] = f"启动失败: {str(e)}"
            _queue_ctrl['thread_pool'] = None
            _queue_ctrl['active_threads'] = 0
        return {
            'started': False,
            'message': f"启动失败: {str(e)}",
        }


def request_queue_stop():
    """请求优雅结束队列，不强杀正在执行的下载线程。"""
    with _queue_ctrl['thread_lock']:
        if not _queue_ctrl['state']['running']:
            return {
                'stopped': False,
                'already_stopped': True,
                'message': '任务队列当前未运行',
            }

        _queue_ctrl['stop_event'].set()
        _queue_ctrl['state']['paused'] = False
        _queue_ctrl['state']['stopping'] = True
        _queue_ctrl['state']['message'] = '正在结束队列'
        return {
            'stopped': True,
            'message': '已请求结束队列，当前任务完成后停止',
            'processing_count': _queue_ctrl['state'].get('processing_count') or 0,
        }


class QueueUpdateStartView(APIView):
    """队列更新启动视图"""
    def post(self, request):

        result = _start_queue_update_thread()
        started = bool(result.get('started')) if isinstance(result, dict) else bool(result)
        return Response({
            'started': started,
            'already_running': bool(result.get('already_running')) if isinstance(result, dict) else False,
            'no_pending': bool(result.get('no_pending')) if isinstance(result, dict) else False,
            'message': result.get('message') if isinstance(result, dict) else '',
            'started_at': _queue_ctrl['state']['started_at'],
            'total_codes': _queue_ctrl['state']['total_codes'],
            'pending_count': result.get('pending_count', _queue_ctrl['state'].get('pending_count') or 0) if isinstance(result, dict) else (_queue_ctrl['state'].get('pending_count') or 0),
            'processing_count': result.get('processing_count', _queue_ctrl['state'].get('processing_count') or 0) if isinstance(result, dict) else (_queue_ctrl['state'].get('processing_count') or 0),
            'max_workers': result.get('max_workers') if isinstance(result, dict) else None,
            'request_delay_min': result.get('request_delay_min') if isinstance(result, dict) else None,
            'request_delay_max': result.get('request_delay_max') if isinstance(result, dict) else None,
            'note': '后台执行 任务队列更新（多线程消费待处理任务，可暂停/继续/停止）'
        })
