"""任务队列的 ORM 适配器（SQLite ``tasks`` 表）。

QtasksOrm 是线程安全单例，供 BaseTask 与队列消费端使用；任务状态取值见
TASK_STATUSES。一条任务由生成方提供 task_id 入库，task_params 为 JSON 字符串。

## 为什么是 SQLite

队列是应用元数据（谁在跑、跑没跑完），不是行情数据；量级只有几百到几万条，
SQLite 完全够用。原先放 MongoDB 是 django-q 时代的遗留，为此多维护一套数据库
并不划算。

## 并发模型

队列是「多线程认领、单行状态流转」，而 SQLite 同一时刻只允许一个写事务，所以
这里做两层保护：

1. **进程内**：所有写操作串行到 ``_WRITE_LOCK``，避免多个 worker 线程互抢写锁、
   抛出 "database table is locked"（巡检模块踩过同一个坑）。
2. **跨进程**：认领用「条件 UPDATE」而不是「先查后改」——UPDATE 的 WHERE 里带上
   ``status='待处理'``，哪怕另一个进程抢先改了状态，这条 UPDATE 也只会影响 0 行，
   同一个任务不会被执行两遍。

认领失败直接返回 None（本轮少取一条），下一轮轮询会补上；比加锁等待简单，也
不会在 SQLite 上制造锁升级死锁。
"""
import logging
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from django.db.models import Count
from django.utils import timezone

from stocks.models import Task

# 任务状态：单一真值源（后端常量）。前端从 /tasks/list 的 options.statuses 拉取，
# 不再各自硬编码，避免「UI 有列但库无值」一类漂移。
TASK_STATUSES = ["待处理", "处理中", "成功", "失败"]
# 任务总览 / 类型选项的短 TTL 缓存：避免每次 GET 都做全表 GROUP BY / DISTINCT。
SUMMARY_CACHE_TTL = 5.0
# 进程内写锁：SQLite 的写并发很弱，把写操作串起来比依赖重试更可控。
# 读操作不参与，WAL 模式下读不会被写阻塞。
_WRITE_LOCK = threading.RLock()


def _delisted_code_set() -> set:
    """已确认退市的证券代码集合。

    退市股不再交易，行情接口不再返回数据：它们的增量任务永远抓不到，只会
    反复失败、反复重试，把队列拖到熔断（2026-10-27 就发生过）。

    只认 ``confirmed``：``pending``（待核验）说明退市状态还没核实，可能是
    误登记，误取消会漏掉真实缺口。
    """
    try:
        from stocks.models import DelistedStock

        return {
            item.code
            for item in DelistedStock.objects.filter(
                status=DelistedStock.STATUS_CONFIRMED
            )
        }
    except Exception as exc:  # noqa: BLE001
        logging.warning("读取退市登记表失败，退市任务过滤未生效: %s", exc)
        return set()


def _cancel_delisted_tasks(queryset) -> int:
    """把 queryset 里属于已确认退市股票、或代码根本不是 A 股的任务标记为「已取消」。

    两类任务都永远抓不到行情，留着只会失败并被重试机制捡回来，白白消耗队列：
    - 已确认退市的股票：不再交易，东财/腾讯/新浪都不返回它们的行情；
    - 债券/基金代码（010706、019xxx、111xxx 之类）：走个股日线接口必然失败。
      历史任务表里这类不少——2026-10-29 巡检把它们当个股修复过。

    返回取消条数。退市表读不出来时只按「非 A 股」判断，不动其它任务
    （宁可留重复任务，也不误取消）。
    """
    import json as _json

    codes = _delisted_code_set()

    try:
        from stocks.security_codes import is_a_share_code
    except Exception:  # noqa: BLE001
        def is_a_share_code(_code):
            return True

    target_ids = []
    for task in queryset.only('task_id', 'task_params'):
        try:
            params = _json.loads(task.task_params or '{}')
        except (TypeError, ValueError):
            continue
        code = str(params.get('code') or '').strip()
        if not code:
            continue
        if code in codes or not is_a_share_code(code):
            target_ids.append(task.task_id)

    if not target_ids:
        return 0
    return int(
        Task.objects.filter(task_id__in=target_ids).update(status='已取消') or 0
    )


# 个股行情任务：退市登记表里记的都是个股代码，退市过滤只对这一类任务有意义。
# ETF_Update / INDEX_Update 的 code 是 ETF/指数代码，不会与退市表里的个股代码
# 撞上；财务数据等任务与退市无关，统统不该被牵连。
_DELISTED_FILTER_TASK_TYPES = ('STOCK_Update',)


def cancel_delisted_pending_tasks(task_types=None) -> int:
    """把「待处理」与「失败」状态下、属于已确认退市股票的任务标记为「已取消」。

    「待处理」会被队列消费，「失败」会被重试机制捡回来重入队，两者都会让退市股
    的任务无限循环：抓不到数据 → 失败 → 重试 → 再失败。2026-11-01 就是这样把
    STOCK_Update 队列拖到熔断（连续失败 30 条且零成功）。

    返回取消条数。退市表读不出来时不动任何任务。
    """
    queryset = Task.objects.filter(status__in=['待处理', '失败'])
    if task_types:
        queryset = queryset.filter(task_type__in=list(task_types))
    else:
        queryset = queryset.filter(task_type__in=_DELISTED_FILTER_TASK_TYPES)
    with _WRITE_LOCK:
        return _cancel_delisted_tasks(queryset)

# 列表 / 单条查询统一返回的字段，与 Mongo 时代的文档结构保持一致，
# 前端与调用方无需改动。
_FIELDS = (
    'task_id', 'task_type', 'task_desc', 'task_params',
    'priority', 'status', 'attempt', 'created_at', 'started_at', 'ended_at',
    'load_job_id', 'load_status', 'loaded_rows', 'loaded_at', 'csv_path',
    'error_message',
)


class QtasksOrm:
    """线程安全的队列 ORM 适配器（单例）。

    提供：
      - insert_task(task_id, task_type, task_desc, task_params, priority, status)
      - update_task_status(task_id, status)
      - get_task(task_id)
      - list_tasks(status=None, task_type=None, limit=10000, offset=0)
      - create_task(...)
      - update_task(...)
      - delete_task(task_id)
      - next_pending_task(task_type=None)
      - claim_task(task_id)
      - complete_task(task_id, success)
    """

    _instance = None
    _instance_lock = threading.RLock()

    def __new__(cls) -> 'QtasksOrm':
        # 双重检查锁定：多线程下只创建一个实例
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
        return cls._instance

    @classmethod
    def get_instance(cls) -> 'QtasksOrm':
        """类方法：获取单例实例。"""
        return cls()

    def __init__(self) -> None:
        # 单例，重复构造不做事
        pass

    def close(self) -> None:
        """兼容旧接口：MongoDB 时代用于归还连接，SQLite 下无需处理。

        Django 的连接由线程自己持有；后台线程退出时请调用
        ``django.db.connection.close()``，不要依赖本方法。
        """
        return None

    # ------------------------------------------------------------------ 内部

    @staticmethod
    def _serialize(task: Task) -> Dict[str, Any]:
        """模型 -> 字典，字段与旧 Mongo 文档一致（不含自增主键）。"""
        return {field: getattr(task, field) for field in _FIELDS}

    @staticmethod
    def _order_by(sort_order: Optional[List[Tuple[str, int]]]):
        """把 [(字段, 1/-1)] 翻译成 Django 的 order_by 参数。

        1 表示升序、-1 表示降序；非法方向按升序处理，避免一个手误的参数把
        整张列表的排序打乱。
        """
        if not sort_order:
            return ['-priority', '-started_at']
        return [
            ('-' if direction == -1 else '') + field
            for field, direction in sort_order
        ]

    def _filter(
        self,
        status: Optional[str] = None,
        task_type: Optional[str] = None,
        task_params: Optional[str] = None,
        param_contains: Optional[str] = None,
    ):
        """按条件构造查询集；param_contains 做子串匹配（LIKE，自动转义）。"""
        qs = Task.objects.all()
        if status:
            qs = qs.filter(status=status)
        if task_type:
            qs = qs.filter(task_type=task_type)
        if task_params:
            qs = qs.filter(task_params=task_params)
        if param_contains:
            # 两者都指向 task_params，后写的子串条件生效（沿用旧行为）
            qs = qs.filter(task_params__contains=param_contains)
        return qs

    def _invalidate_caches(self) -> None:
        """写操作后清掉聚合/类型缓存，保证总览与筛选项及时更新。"""
        self._summary_cache = None
        self._summary_cache_at = 0.0
        self._types_cache = None
        self._types_cache_at = 0.0

    # ------------------------------------------------------------- 写入接口

    def insert_task(self, task_id: str, task_type: str, task_desc: str, task_params: str,
                    priority: int, status: str, attempt: int = 0) -> None:
        """插入一条任务；task_id 重复时抛 IntegrityError（与旧版唯一键行为一致）。

        ``attempt`` 是已重试次数，队列自动重试时由调用方传 1、2…，首次为 0。
        """
        with _WRITE_LOCK:
            try:
                Task.objects.create(
                    task_id=task_id,
                    task_type=task_type or '',
                    task_desc=task_desc or '',
                    task_params=task_params or '{}',
                    priority=int(priority or 0),
                    status=status,
                    attempt=int(attempt or 0),
                    created_at=timezone.now(),
                    started_at=None,
                    ended_at=None,
                )
                self._invalidate_caches()
            except Exception as exc:
                logging.error("插入任务 %s 失败: %s", task_id, exc)
                raise

    def update_task_status(self, task_id: str, status: str) -> None:
        """更新任务状态，并按状态维护 started_at / ended_at。

        - 待处理：两个时间都清空（重试或回收）；
        - 处理中：记开始时间、清结束时间；
        - 成功/失败/已取消：记结束时间；
        - 其它状态：只改状态，不动时间戳（与旧实现一致）。
        """
        fields: Dict[str, Any] = {'status': status}
        now = timezone.now()
        if status == '待处理':
            fields['started_at'] = None
            fields['ended_at'] = None
        if status == '处理中':
            fields['started_at'] = now
            fields['ended_at'] = None
        elif status in ('成功', '失败', '已取消'):
            fields['ended_at'] = now

        with _WRITE_LOCK:
            try:
                updated = Task.objects.filter(task_id=task_id).update(**fields)
                if not updated:
                    logging.warning("未找到任务 %s 或更新失败", task_id)
                self._invalidate_caches()
            except Exception as exc:
                logging.exception("更新任务 %s 状态时出错: %s", task_id, exc)
                raise

    def update_task_error(self, task_id: str, error_message: str) -> None:
        """记录任务失败原因。

        失败原因以前只进日志，界面上看不到「为什么失败」。写进任务表后，
        熔断提示能直接给出最近一条真实报错。
        """
        text = str(error_message or '').strip()
        if not text:
            return
        with _WRITE_LOCK:
            try:
                updated = Task.objects.filter(task_id=task_id).update(
                    error_message=text[:2000]
                )
                if not updated:
                    logging.warning("未找到任务 %s 或更新失败", task_id)
                self._invalidate_caches()
            except Exception as exc:
                logging.exception("更新任务 %s 错误信息时出错: %s", task_id, exc)

    def update_task_load_state(self, task_ids, *, load_job_id=None, load_status=None,
                               loaded_rows=None, loaded_at=None, csv_path=None,
                               error_message=None) -> int:
        """批量更新任务的 CSV → ClickHouse 链路字段。

        装载按数据集批量执行，一行任务只记录状态与关联 job，不重复记录整批
        入库行数；``loaded_rows`` 仅保留给确需写单任务行数的调用方。
        """
        ids = [str(task_id) for task_id in (task_ids or []) if str(task_id or '').strip()]
        if not ids:
            return 0

        fields: Dict[str, Any] = {}
        if load_job_id is not None:
            fields['load_job_id'] = load_job_id
        if load_status is not None:
            fields['load_status'] = load_status
        if loaded_rows is not None:
            fields['loaded_rows'] = int(loaded_rows or 0)
        if loaded_at is not None:
            fields['loaded_at'] = loaded_at
        if csv_path is not None:
            fields['csv_path'] = csv_path
        if error_message is not None:
            fields['error_message'] = error_message
        if not fields:
            return 0

        with _WRITE_LOCK:
            updated = Task.objects.filter(task_id__in=ids).update(**fields)
            self._invalidate_caches()
            return int(updated or 0)

    def update_task(self, task_id: str, task_desc: Optional[str] = None, task_params: Optional[str] = None,
                    priority: Optional[int] = None, status: Optional[str] = None) -> None:
        """按字段更新任务；未提供任何字段时直接返回。"""
        fields: Dict[str, Any] = {}
        if task_desc is not None:
            fields['task_desc'] = task_desc
        if task_params is not None:
            fields['task_params'] = task_params
        if priority is not None:
            fields['priority'] = int(priority)
        if status is not None:
            fields['status'] = status
        if not fields:
            return

        with _WRITE_LOCK:
            updated = Task.objects.filter(task_id=task_id).update(**fields)
            if not updated:
                logging.warning("未找到任务 %s 或更新失败", task_id)
            self._invalidate_caches()

    def delete_task(self, task_id: str) -> None:
        """删除单条任务；不存在只记警告（沿用旧行为，无返回值）。"""
        with _WRITE_LOCK:
            deleted, _ = Task.objects.filter(task_id=task_id).delete()
            if not deleted:
                logging.warning("未找到任务 %s 或删除失败", task_id)
            else:
                self._invalidate_caches()

    def delete_all_tasks(self) -> int:
        """删除所有任务，返回删除条数。"""
        with _WRITE_LOCK:
            deleted, _ = Task.objects.all().delete()
            self._invalidate_caches()
            logging.info("已删除所有任务，数量: %s", deleted)
            return int(deleted or 0)

    def delete_tasks(self, status: Optional[str] = None, task_type: Optional[str] = None,
                     param_contains: Optional[str] = None) -> int:
        """按筛选条件删除任务，返回删除条数。

        至少需要一个筛选条件：无条件删除会清空整表，属于高危操作，必须显式走
        delete_all_tasks；这里直接拒绝空条件，避免调用方误传导致误删。
        """
        if not any([status, task_type, param_contains]):
            raise ValueError("delete_tasks 需要至少一个筛选条件；删除全部请使用 delete_all_tasks")

        with _WRITE_LOCK:
            qs = self._filter(status=status, task_type=task_type, param_contains=param_contains)
            deleted, _ = qs.delete()
            self._invalidate_caches()
            logging.info("按条件删除任务 status=%s task_type=%s param_contains=%s，数量: %s",
                         status, task_type, param_contains, deleted)
            return int(deleted or 0)

    def bulk_reset_to_pending(self, statuses: List[str]) -> int:
        """把处于给定状态的任务批量改回「待处理」，返回修改条数（用于失败重试）。

        「处理中」永远不重置：任务可能正被某个 worker 执行，重置后会被另一个
        worker 再次认领，同一只股票被并发抓取、写两遍。真孤儿由队列启动时的
        reconcile / reset_processing_tasks_to_pending 统一回收。
        """
        wanted = [
            str(s).strip() for s in (statuses or [])
            if str(s).strip() and str(s).strip() != '处理中'
        ]
        if not wanted:
            return 0

        with _WRITE_LOCK:
            try:
                updated = Task.objects.filter(status__in=wanted).update(
                    status='待处理', started_at=None, ended_at=None
                )
                self._invalidate_caches()
                logging.info("批量重置为待处理: %s -> %s 条", wanted, updated)
                return int(updated or 0)
            except Exception as exc:
                logging.error("批量重置任务失败: statuses=%s, error=%s", wanted, exc)
                return 0

    def reset_processing_tasks_to_pending(self, task_type: Optional[str] = None) -> int:
        """把残留的「处理中」任务回收到「待处理」。

        进程重启或队列异常退出后，数据库里可能留着没人认领的「处理中」；回收后
        下一次启动队列能继续消费。

        已确认退市的股票会被单独标记为「已取消」而不是回收：退市股不再交易，
        数据源永远抓不到，回收回来只会反复失败、反复重试，把队列拖到熔断。
        """
        qs = Task.objects.filter(status='处理中')
        if task_type:
            qs = qs.filter(task_type=task_type)

        with _WRITE_LOCK:
            try:
                cancelled = _cancel_delisted_tasks(qs)
                updated = qs.filter(status='处理中').update(
                    status='待处理', started_at=None, ended_at=None
                )
                if updated or cancelled:
                    self._invalidate_caches()
                if cancelled:
                    logging.info("回收处理中任务时取消了 %s 条退市股任务", cancelled)
                return int(updated or 0)
            except Exception as exc:
                logging.error("回收处理中任务失败: error=%s", exc)
                return 0

    def next_pending_task(self, task_type: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """原子认领下一个待处理任务，返回认领后的任务字典；没有可认领的返回 None。

        认领 = 「挑一条」+「条件 UPDATE」。条件 UPDATE 保证并发下同一条任务不会
        被两个 worker 同时拿到：另一个进程抢先改了状态时，本次 UPDATE 影响 0 行，
        换下一条重试（最多 5 次），仍拿不到才返回 None。

        已确认退市的股票会被跳过：它们的行情永远抓不到，认领后只会失败并重试，
        把队列拖到熔断（2026-11-01）。跳过时该任务直接标记为「已取消」，并继续
        往下找下一条可执行的任务。
        """
        with _WRITE_LOCK:
            # 先把待处理队列里的退市股任务一次性清掉，再挑任务。
            # 逐条跳过只能清掉「正好排在最前面」的那条；退市任务散落在队列
            # 中间时，要等轮到它们才会被处理，那时队列早就被拖垮了。
            self._cancel_delisted_pending_locked(task_type)

            # 条件 UPDATE 落空说明这条刚被别的进程抢走，换下一条再试；重试几次仍
            # 失败才返回 None（调用方据此结束本轮消费）。不重试的话，一次偶发
            # 竞争就会让 worker 提前退出、队列显示「执行完成」但还剩待处理。
            # 「条件 UPDATE 落空」是并发竞争，最多重试 5 次；
            # 跳过退市任务不计入这个上限——否则队列里退市任务一多，
            # 就会在上限处提前返回 None，剩下的退市任务继续躺在待处理里。
            contention_retries = 0
            while contention_retries < 5:
                qs = Task.objects.filter(status='待处理')
                if task_type:
                    qs = qs.filter(task_type=task_type)
                candidate = qs.order_by('-priority', 'created_at', 'task_id').first()
                if candidate is None:
                    return None

                # 退市股任务不进执行路径：判为已取消后继续找下一条。
                # 只对个股行情任务生效——ETF/指数/财务任务与退市无关，不该被牵连。
                if (candidate.task_type in _DELISTED_FILTER_TASK_TYPES
                        and self._is_delisted_task(candidate)):
                    Task.objects.filter(pk=candidate.pk, status='待处理').update(
                        status='已取消', ended_at=timezone.now()
                    )
                    self._invalidate_caches()
                    logging.info(
                        "退市股任务已跳过并取消 task_id=%s type=%s",
                        candidate.task_id, candidate.task_type,
                    )
                    continue

                now = timezone.now()
                updated = Task.objects.filter(pk=candidate.pk, status='待处理').update(
                    status='处理中', started_at=now, ended_at=None
                )
                if not updated:
                    contention_retries += 1
                    continue

                # 就地更新内存里的字段，省一次 refresh_from_db
                candidate.status = '处理中'
                candidate.started_at = now
                candidate.ended_at = None
                self._invalidate_caches()
                return self._serialize(candidate)
            return None

    def _cancel_delisted_pending_locked(self, task_type: Optional[str] = None) -> int:
        """把「待处理」里属于已确认退市股票的任务标记为「已取消」。"""
        import json as _json

        codes = _delisted_code_set()
        if not codes:
            return 0

        qs = Task.objects.filter(status='待处理', task_type__in=_DELISTED_FILTER_TASK_TYPES)
        if task_type:
            qs = qs.filter(task_type=task_type)

        target_ids = []
        for task in qs.only('task_id', 'task_params'):
            try:
                params = _json.loads(task.task_params or '{}')
            except (TypeError, ValueError):
                continue
            code = str(params.get('code') or '').strip()
            if code in codes:
                target_ids.append(task.task_id)

        if not target_ids:
            return 0
        now = timezone.now()
        updated = Task.objects.filter(task_id__in=target_ids, status='待处理').update(
            status='已取消', ended_at=now
        )
        if updated:
            self._invalidate_caches()
            logging.info("退市股任务已批量取消 count=%d", updated)
        return int(updated or 0)

    @staticmethod
    def _is_delisted_task(task) -> bool:
        """判断一条任务是否属于已确认退市的股票。"""
        import json as _json

        try:
            params = _json.loads(task.task_params or '{}')
        except (TypeError, ValueError):
            return False
        code = str(params.get('code') or '').strip()
        if not code:
            return False
        return code in _delisted_code_set()

    def claim_task(self, task_id: str) -> bool:
        """按 task_id 认领：仅当任务仍为「待处理」时置为「处理中」。"""
        now = timezone.now()
        with _WRITE_LOCK:
            updated = Task.objects.filter(task_id=task_id, status='待处理').update(
                status='处理中', started_at=now, ended_at=None
            )
            if updated:
                self._invalidate_caches()
                logging.debug("任务 %s 已成功认领", task_id)
                return True

        # 未更新成功：区分「已被别人认领」与「任务不存在/状态不对」，只影响日志
        current = Task.objects.filter(task_id=task_id).values_list('status', flat=True).first()
        if current == '处理中':
            logging.debug("任务 %s 已被其他线程认领", task_id)
        else:
            logging.warning("任务 %s 认领失败，当前状态: %s", task_id, current or '不存在')
        return False

    def complete_task(self, task_id: str, success: bool) -> None:
        """结束任务：成功/失败，同时写结束时间。"""
        self.update_task_status(task_id, "成功" if success else "失败")

    def create_task(self, task_type: str, task_desc: str = "", task_params: str = "{}",
                    priority: int = 0, status: str = "待处理", task_id: Optional[str] = None,
                    attempt: int = 0) -> str:
        """便捷创建：自动生成 task_id 并插入，返回 task_id。"""
        tid = task_id or uuid.uuid4().hex
        self.insert_task(tid, task_type, task_desc, task_params, priority, status, attempt=attempt)
        return tid

    # ------------------------------------------------------------- 读取接口

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """按 task_id 查询单条任务，不存在返回 None。"""
        task = Task.objects.filter(task_id=task_id).first()
        return self._serialize(task) if task else None

    def list_tasks(self, status: Optional[str] = None, task_type: Optional[str] = None,
                   task_params: Optional[str] = None, limit: int = 10000, offset: int = 0,
                   param_contains: Optional[str] = None,
                   sort_order: Optional[List[Tuple[str, int]]] = None) -> List[Dict[str, Any]]:
        """按条件分页列出任务；默认按优先级降序、开始时间降序。limit=0 表示不限量。"""
        qs = self._filter(status, task_type, task_params, param_contains)
        qs = qs.order_by(*self._order_by(sort_order))

        safe_offset = max(0, int(offset or 0))
        safe_limit = max(0, int(limit or 0))
        # 一次算好上下界，避免依赖「先切 offset 再切 limit」的链式语义
        if safe_limit:
            qs = qs[safe_offset:safe_offset + safe_limit]
        elif safe_offset:
            qs = qs[safe_offset:]
        return [self._serialize(task) for task in qs]

    def count_tasks(self, status: Optional[str] = None, task_type: Optional[str] = None,
                    task_params: Optional[str] = None, param_contains: Optional[str] = None) -> int:
        """返回任务数量，避免前端轮询时把所有任务都查出来再计数。"""
        try:
            return int(self._filter(status, task_type, task_params, param_contains).count())
        except Exception as exc:
            logging.error("统计任务数量失败: error=%s", exc)
            return 0

    def list_task_types(self, ttl: float = SUMMARY_CACHE_TTL) -> List[str]:
        """返回全部任务类型，用于前端筛选项，不受任务列表分页限制（带短 TTL 缓存）。"""
        now = time.monotonic()
        cached = getattr(self, '_types_cache', None)
        if cached is not None and (now - getattr(self, '_types_cache_at', 0.0)) < ttl:
            return cached

        try:
            types = (
                Task.objects.exclude(task_type='')
                .values_list('task_type', flat=True)
                .distinct()
                .order_by('task_type')
            )
            result = [str(t) for t in types if str(t).strip()]
            self._types_cache = result
            self._types_cache_at = now
            return result
        except Exception as exc:
            logging.error("获取任务类型失败: %s", exc)
            return []

    def get_summary(self, ttl: float = SUMMARY_CACHE_TTL) -> Dict[str, Any]:
        """按 task_type + status 聚合统计，返回总览数据（带短 TTL 缓存）。

        返回: {"total": N, "types": {类型: {total, 待处理, 处理中, ...}},
               "status_total": {状态: N}}
        """
        now = time.monotonic()
        cached = getattr(self, '_summary_cache', None)
        if cached is not None and (now - getattr(self, '_summary_cache_at', 0.0)) < ttl:
            return cached

        try:
            rows = (
                Task.objects.values('task_type', 'status')
                .annotate(count=Count('id'))
                .order_by()
            )
            summary: Dict[str, Any] = {
                "total": 0,
                "types": {},
                "status_total": {s: 0 for s in TASK_STATUSES},
            }
            for row in rows:
                task_type = row['task_type'] or '未分类'
                status = row['status'] or '未知'
                count = int(row['count'] or 0)

                if task_type not in summary["types"]:
                    summary["types"][task_type] = {"total": 0, **{s: 0 for s in TASK_STATUSES}}
                summary["types"][task_type]["total"] += count
                if status in summary["types"][task_type]:
                    summary["types"][task_type][status] = count
                if status in summary["status_total"]:
                    summary["status_total"][status] += count
                summary["total"] += count

            self._summary_cache = summary
            self._summary_cache_at = now
            return summary
        except Exception as exc:
            logging.error("获取任务总览失败: %s", exc)
            return {"total": 0, "types": {}, "status_total": {}}
