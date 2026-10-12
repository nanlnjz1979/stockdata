"""任务表（MongoDB tasks 集合）的 ORM 适配器。

QtasksOrm 是线程安全单例，供 BaseTask 与队列消费端使用；任务状态取值见
TASK_STATUSES。任务以 _id=task_id 存储，task_params 为 JSON 字符串。
"""
from typing import Optional, List, Dict, Any, Tuple
import threading
import weakref
import logging
import datetime
import re
import time

# 导入 MongoDB 连接池和配置工具
from db import get_mongo_conn, put_mongo_conn
from global_config import FileConfig

# 任务状态：单一真值源（后端常量）。前端从 /tasks/list 的 options.statuses 拉取，
# 不再各自硬编码，避免「UI 有列但库无值」一类漂移。
TASK_STATUSES = ["待处理", "处理中", "成功", "失败"]
# 任务总览 / 类型选项的短 TTL 缓存：避免每次 GET 都全集合 $group / distinct。
SUMMARY_CACHE_TTL = 5.0
# 常用查询字段的 MongoDB 索引（幂等创建，见 ensure_indexes）：
#   status / task_type 用于过滤与队列取任务，created_at 用于列表排序，task_id 用于单任务查询。
# 注意：param_contains 是对 task_params 的子串正则，普通索引无法加速——要索引化需把参数改存为
# 结构化对象并给常用键（如 code）建索引，属存储迁移，暂未做。
_TASK_INDEXES = [
    [('task_id', 1)],
    [('status', 1)],
    [('task_type', 1)],
    [('created_at', -1)],
    [('status', 1), ('created_at', -1)],
]


class QtasksOrm:
    """
    线程安全的 MongoDB ORM 适配器：提供任务表的常用操作，供 BaseTask 使用。
    实现为单例模式，确保全局唯一实例，避免多线程创建多个实例导致资源浪费。
    增加了线程安全机制，避免多线程并发操作任务表时的数据不一致问题。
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
    可复用外部连接或内部创建连接。
    """
    # 单例模式实现
    _instance = None
    _instance_lock = threading.RLock()
    
    def __new__(cls) -> 'QtasksOrm':
        # 使用双重检查锁定模式实现线程安全的单例
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    # 初始化连接和锁，只在第一次创建实例时执行
                    cls._instance._initialize()
        # 忽略传入的conn参数，始终使用连接池
        return cls._instance
    
    @classmethod
    def get_instance(cls) -> 'QtasksOrm':
        """
        类方法：获取单例实例
        """
        return cls()
    
    def _initialize(self) -> None:
        """
        初始化实例变量，只在第一次创建实例时调用
        直接使用 MongoDB 连接池获取连接
        """
        # 忽略外部传入的conn参数，始终使用连接池
        self._external_conn = False
        
        # 使用 MongoDB 连接池获取连接
        try:
            self._conn = get_mongo_conn()
        except Exception as e:
            logging.error(f"创建MongoDB连接失败: {e}")
            self._conn = None
        
        if not self._conn:
            raise RuntimeError("MongoDB 连接不可用")
        
        # 获取 MongoDB 数据库和集合
        self._db = self._conn[FileConfig.get('mongodb').get('database', 'stockdata')]
        self._tasks_col = self._db['tasks']
        
        # 添加线程锁，保证关键操作的线程安全
        self._lock = threading.RLock()
        # 任务级锁字典：值为弱引用，仅在调用方 with 持有期间存活，无人使用时自动回收，
        # 避免每处理过一个 task_id 就常驻一把 RLock 造成长跑进程内存缓慢增长。
        self._task_locks = weakref.WeakValueDictionary()
        self._task_locks_lock = threading.RLock()

        # 建常用查询索引（幂等）
        self.ensure_indexes()

    def ensure_indexes(self, force: bool = False) -> None:
        """幂等地为常用查询字段建索引；每个实例只跑一次（失败则下次初始化重试）。"""
        if getattr(self, '_indexes_ensured', False) and not force:
            return
        if not hasattr(self, '_tasks_col') or self._tasks_col is None:
            return
        try:
            for spec in _TASK_INDEXES:
                self._tasks_col.create_index(spec)
            self._indexes_ensured = True
        except Exception as e:
            logging.warning(f"创建任务索引失败: {e}")

    def __init__(self) -> None:
        # 重写__init__避免重复初始化
        pass
        

    def close(self) -> None:
        """
        关闭数据库连接并清理资源
        
        注意：由于是单例模式，调用close后实例仍然存在，但连接会被关闭。
        再次使用该实例时需要重新初始化连接。
        """
        with self._lock:
            if hasattr(self, '_conn') and self._conn:
                try:
                    # 使用连接池归还连接
                    put_mongo_conn(self._conn)
                except Exception:
                    pass
                self._conn = None
            
            # 清理任务锁资源
            with self._task_locks_lock:
                self._task_locks.clear()

    # 基础插入/更新
    def insert_task(self, task_id: str, task_type: str, task_desc: str, task_params: str, priority: int, status: str) -> None:
        """
        线程安全的任务插入方法
        """
        with self._get_task_lock(task_id):
            try:
                # 准备插入的数据
                now = datetime.datetime.now()
                task_data = {
                    '_id': task_id,
                    'task_id': task_id,
                    'task_type': task_type,
                    'task_desc': task_desc,
                    'task_params': task_params,
                    'priority': int(priority or 0),
                    'status': status,
                    'created_at': now,
                    'started_at': None,
                    'ended_at': None
                }
                
                # 插入到 MongoDB 集合
                self._tasks_col.insert_one(task_data)
                self._invalidate_caches()
                logging.debug(f"任务 {task_id} 已插入到 MongoDB")
            except Exception as e:
                logging.error(f"插入任务 {task_id} 失败: {str(e)}")
                raise e

    def update_task_status(self, task_id: str, status: str) -> None:
        """
        线程安全的任务状态更新方法
        """
        # 首先检查并确保连接有效
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                # 连接不存在或已关闭，重新初始化
                self._initialize()
                if not hasattr(self, '_conn') or not self._conn:
                    logging.error(f"无法获取有效数据库连接，任务 {task_id} 状态更新失败")
                    raise RuntimeError("数据库连接不可用")
        
        with self._get_task_lock(task_id):
            try:
                # 获取当前时间
                now = datetime.datetime.now()
                
                # 准备更新操作
                update_fields = {
                    '$set': {
                        'status': status
                    }
                }
                
                # 根据状态更新开始时间和结束时间
                if status == '待处理':
                    update_fields['$set']['started_at'] = None
                    update_fields['$set']['ended_at'] = None
                if status == '处理中':
                    update_fields['$set']['started_at'] = now
                    update_fields['$set']['ended_at'] = None
                elif status in ['成功', '失败', '已取消']:
                    update_fields['$set']['ended_at'] = now
                
                # 执行更新操作
                result = self._tasks_col.update_one(
                    {'task_id': task_id},  # 过滤条件
                    update_fields,         # 更新操作
                    upsert=False           # 不插入新文档
                )
                
                # 检查是否有文档受到影响
                if result.matched_count == 0:
                    logging.warning(f"未找到任务 {task_id} 或更新失败")
                else:
                    logging.debug(f"任务 {task_id} 状态已更新为 {status}")
                    
            except Exception as e:
                # 记录详细错误信息
                error_msg = f"更新任务 {task_id} 状态时出错: {str(e)}"
                logging.exception(error_msg)
                raise

    # 查询/列表
    def _build_task_query(self, status: Optional[str] = None, task_type: Optional[str] = None, task_params: Optional[str] = None, param_contains: Optional[str] = None) -> Dict[str, Any]:
        """组装查询条件；param_contains 做子串匹配，用 re.escape 转义以防正则注入。"""
        query: Dict[str, Any] = {}
        if status:
            query['status'] = status
        if task_type:
            query['task_type'] = task_type
        if task_params:
            query['task_params'] = task_params
        if param_contains:
            query['task_params'] = {'$regex': re.escape(param_contains)}
        return query

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """按 task_id 查询单条任务（不含 _id），不存在返回 None。"""
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                # 连接已关闭，重新初始化
                self._initialize()
                
            # 使用 MongoDB 查询获取单个任务
            task = self._tasks_col.find_one(
                {'task_id': task_id},
                {'_id': 0, 'task_id': 1, 'task_type': 1, 'task_desc': 1, 'task_params': 1, 'priority': 1, 'status': 1, 'created_at': 1, 'started_at': 1, 'ended_at': 1}
            )
            return task if task else None

    def list_tasks(self, status: Optional[str] = None, task_type: Optional[str] = None, task_params: Optional[str] = None, limit: int = 10000, offset: int = 0, param_contains: Optional[str] = None, sort_order: Optional[List[Tuple[str, int]]] = None) -> List[Dict[str, Any]]:
        """按条件分页列出任务；默认按优先级降序、开始时间降序。limit=0 表示不限量。"""
        
        if not hasattr(self, '_conn') or not self._conn:
            # 连接不存在或已关闭，重新初始化
            self._initialize()
                
        query = self._build_task_query(status, task_type, task_params, param_contains)
        
        # 构建排序条件
        sort_order = sort_order or [
            ('priority', -1),  # 按优先级降序
            ('started_at', -1)  # 按开始时间降序
        ]

        safe_limit = max(0, int(limit or 0))
        safe_offset = max(0, int(offset or 0))
        
        # 执行查询
        cursor = self._tasks_col.find(
            query,
            {'_id': 0, 'task_id': 1, 'task_type': 1, 'task_desc': 1, 'task_params': 1, 'priority': 1, 'status': 1, 'created_at': 1, 'started_at': 1, 'ended_at': 1}
        ).sort(sort_order).skip(safe_offset)

        if safe_limit:
            cursor = cursor.limit(safe_limit)
        
        # 将 MongoDB 游标转换为列表
        return list(cursor)

    def count_tasks(self, status: Optional[str] = None, task_type: Optional[str] = None, task_params: Optional[str] = None, param_contains: Optional[str] = None) -> int:
        """
        返回任务数量，避免前端轮询时把所有任务都查出来再计数。
        """
        if not hasattr(self, '_conn') or not self._conn:
            self._initialize()

        query = self._build_task_query(status, task_type, task_params, param_contains)

        try:
            return int(self._tasks_col.count_documents(query))
        except Exception as e:
            logging.error(f"统计任务数量失败: query={query}, error={str(e)}")
            return 0

    def reset_processing_tasks_to_pending(self, task_type: Optional[str] = None) -> int:
        """
        后端进程重启或队列异常退出后，数据库可能残留无人处理的“处理中”任务。
        将这些任务回收到“待处理”，方便下一次任务队列继续消费。
        """
        if not hasattr(self, '_conn') or not self._conn:
            self._initialize()

        query = {'status': '处理中'}
        if task_type:
            query['task_type'] = task_type

        try:
            result = self._tasks_col.update_many(
                query,
                {
                    '$set': {
                        'status': '待处理',
                        'started_at': None,
                        'ended_at': None,
                    }
                }
            )
            modified = int(getattr(result, 'modified_count', 0) or 0)
            if modified:
                self._invalidate_caches()
            return modified
        except Exception as e:
            logging.error(f"回收处理中任务失败: query={query}, error={str(e)}")
            return 0

    def bulk_reset_to_pending(self, statuses: List[str]) -> int:
        """
        把处于给定状态的任务批量改回「待处理」（清空 started_at/ended_at），返回修改条数。
        用于「失败重试」等批量操作，替代逐条 update_one。
        """
        wanted = [str(s).strip() for s in (statuses or []) if str(s).strip()]
        if not wanted:
            return 0
        if not hasattr(self, '_conn') or not self._conn:
            self._initialize()
        try:
            result = self._tasks_col.update_many(
                {'status': {'$in': wanted}},
                {'$set': {'status': '待处理', 'started_at': None, 'ended_at': None}},
            )
            modified = int(getattr(result, 'modified_count', 0) or 0)
            self._invalidate_caches()
            logging.info(f"批量重置为待处理: {wanted} -> {modified} 条")
            return modified
        except Exception as e:
            logging.error(f"批量重置任务失败: statuses={wanted}, error={str(e)}")
            return 0

    def _invalidate_caches(self) -> None:
        """写操作后清掉聚合/类型缓存，保证总览与筛选项及时更新。"""
        self._summary_cache = None
        self._summary_cache_at = 0.0
        self._types_cache = None
        self._types_cache_at = 0.0

    def list_task_types(self, ttl: float = SUMMARY_CACHE_TTL) -> List[str]:
        """
        返回全部任务类型，用于前端筛选项，不受任务列表分页限制。
        带短 TTL 缓存（distinct 扫全集合）。
        """
        now = time.monotonic()
        cached = getattr(self, '_types_cache', None)
        if cached is not None and (now - getattr(self, '_types_cache_at', 0.0)) < ttl:
            return cached

        if not hasattr(self, '_conn') or not self._conn:
            self._initialize()

        try:
            task_types = self._tasks_col.distinct('task_type', {'task_type': {'$nin': [None, '']}})
            result = sorted(str(task_type) for task_type in task_types if str(task_type).strip())
            self._types_cache = result
            self._types_cache_at = now
            return result
        except Exception as e:
            logging.error(f"获取任务类型失败: {str(e)}")
            return []

    def get_summary(self, ttl: float = SUMMARY_CACHE_TTL) -> Dict[str, Any]:
        """
        按 task_type + status 聚合统计，返回总览数据。
        返回: {"total": N, "types": {type_name: {total, 待处理, 处理中, ...}}, "status_total": {...}}
        带短 TTL 缓存（$group 扫全集合）；写操作通过 _invalidate_caches 失效。
        """
        now = time.monotonic()
        cached = getattr(self, '_summary_cache', None)
        if cached is not None and (now - getattr(self, '_summary_cache_at', 0.0)) < ttl:
            return cached

        if not hasattr(self, '_conn') or not self._conn:
            self._initialize()
        STATUSES = TASK_STATUSES
        try:
            pipeline = [{"$group": {"_id": {"task_type": "$task_type", "status": "$status"}, "count": {"$sum": 1}}}]
            results = list(self._tasks_col.aggregate(pipeline))
            summary: Dict[str, Any] = {"total": 0, "types": {}, "status_total": {s: 0 for s in STATUSES}}
            for r in results:
                tt = r["_id"].get("task_type") or "未分类"
                st = r["_id"].get("status") or "未知"
                cnt = r["count"]
                if tt not in summary["types"]:
                    summary["types"][tt] = {"total": 0, **{s: 0 for s in STATUSES}}
                summary["types"][tt]["total"] += cnt
                if st in summary["types"][tt]:
                    summary["types"][tt][st] = cnt
                if st in summary["status_total"]:
                    summary["status_total"][st] += cnt
                summary["total"] += cnt
            self._summary_cache = summary
            self._summary_cache_at = now
            return summary
        except Exception as e:
            logging.error(f"获取任务总览失败: {str(e)}")
            return {"total": 0, "types": {}, "status_total": {}}

    # 便捷创建/更新/删除
    def create_task(self, task_type: str, task_desc: str = "", task_params: str = "{}", priority: int = 0, status: str = "待处理", task_id: Optional[str] = None) -> str:
        """便捷创建：自动生成 task_id 并插入，返回 task_id。"""
        import uuid
        tid = uuid.uuid4().hex
        self.insert_task(tid, task_type, task_desc, task_params, priority, status)
        return tid

    def update_task(self, task_id: str, task_desc: Optional[str] = None, task_params: Optional[str] = None, priority: Optional[int] = None, status: Optional[str] = None) -> None:
        """
        线程安全的任务更新方法
        """
        if not any([task_desc is not None, task_params is not None, priority is not None, status is not None]):
            return
            
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                # 连接不存在或已关闭，重新初始化
                self._initialize()
                
        with self._get_task_lock(task_id):
            # 准备更新字段
            update_fields = {
                '$set': {}
            }
            
            if task_desc is not None:
                update_fields['$set']['task_desc'] = task_desc
            if task_params is not None:
                update_fields['$set']['task_params'] = task_params
            if priority is not None:
                update_fields['$set']['priority'] = int(priority)
            if status is not None:
                update_fields['$set']['status'] = status
            
            if not update_fields['$set']:
                return
            
            # 执行更新操作
            result = self._tasks_col.update_one(
                {'task_id': task_id},
                update_fields,
                upsert=False
            )
            
            # 检查是否有文档受到影响
            if result.matched_count == 0:
                logging.warning(f"未找到任务 {task_id} 或更新失败")
            else:
                logging.debug(f"任务 {task_id} 已更新")

    def delete_task(self, task_id: str) -> None:
        """
        线程安全的任务删除方法
        """
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                # 连接已关闭，重新初始化
                self._initialize()
                
        with self._get_task_lock(task_id):
            # 执行删除操作
            result = self._tasks_col.delete_one({'task_id': task_id})
            
            # 检查是否有文档受到影响
            if result.deleted_count == 0:
                logging.warning(f"未找到任务 {task_id} 或删除失败")
            else:
                self._invalidate_caches()
                logging.debug(f"任务 {task_id} 已删除")
                
            # 删除任务后清理对应的任务锁
            if hasattr(self, '_task_locks_lock') and hasattr(self, '_task_locks'):
                with self._task_locks_lock:
                    if task_id in self._task_locks:
                        del self._task_locks[task_id]

    def delete_all_tasks(self) -> int:
        """
        删除所有任务，不受 list_tasks 默认 limit 限制。
        """
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                self._initialize()

            result = self._tasks_col.delete_many({})
            deleted_count = int(getattr(result, 'deleted_count', 0) or 0)
            self._invalidate_caches()

            if hasattr(self, '_task_locks_lock') and hasattr(self, '_task_locks'):
                with self._task_locks_lock:
                    self._task_locks.clear()

            logging.info(f"已删除所有任务，数量: {deleted_count}")
            return deleted_count

    def delete_tasks(self, status: Optional[str] = None, task_type: Optional[str] = None, param_contains: Optional[str] = None) -> int:
        """
        按筛选条件删除任务，返回删除数量。

        至少需要一个筛选条件：无条件删除会清空整表，属于高危操作，必须显式走
        delete_all_tasks；这里直接拒绝空条件，避免调用方误传导致误删。
        """
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                self._initialize()

            query = self._build_task_query(status=status, task_type=task_type, param_contains=param_contains)
            if not query:
                raise ValueError("delete_tasks 需要至少一个筛选条件；删除全部请使用 delete_all_tasks")

            result = self._tasks_col.delete_many(query)
            deleted_count = int(getattr(result, 'deleted_count', 0) or 0)
            self._invalidate_caches()
            logging.info(f"按条件删除任务 {query}，数量: {deleted_count}")
            return deleted_count

    # 选择与认领/完成
    def next_pending_task(self, task_type: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """
        原子认领下一个待处理任务，并把状态置为“处理中”。

        多线程队列消费时，查询和认领必须在一次数据库操作里完成，否则多个
        worker 可能先后读到同一条“待处理”任务，再重复执行。
        """
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                # 连接不存在或已关闭，重新初始化
                self._initialize()
                
            # 构建查询条件
            query = {'status': '待处理'}
            if task_type:
                query['task_type'] = task_type
            
            # 构建排序条件
            sort_order = [
                ('priority', -1),  # 按优先级降序
                ('created_at', 1),
                ('task_id', 1)
            ]

            now = datetime.datetime.now()
            task = self._tasks_col.find_one_and_update(
                query,
                {
                    '$set': {
                        'status': '处理中',
                        'started_at': now
                    },
                    '$unset': {
                        'ended_at': ''
                    }
                },
                sort=sort_order,
                projection={'_id': 0, 'task_id': 1, 'task_type': 1, 'task_desc': 1, 'task_params': 1, 'priority': 1, 'status': 1, 'created_at': 1, 'started_at': 1, 'ended_at': 1}
            )
            return task if task else None

    def _get_task_lock(self, task_id: str) -> threading.RLock:
        """获取特定任务ID的锁，用于细粒度的任务级并发控制。

        锁以弱引用保存在 _task_locks 中：只要调用方在 with 语句里持有强引用，
        同一 task_id 的并发调用就拿到同一把锁（互斥语义不变）；当没有任何调用方
        再持有它时，锁被自动回收，不会随处理过的 task_id 数量无界增长。
        """
        # 确保锁字典和锁对象存在
        if not hasattr(self, '_task_locks'):
            self._task_locks = weakref.WeakValueDictionary()
        if not hasattr(self, '_task_locks_lock'):
            self._task_locks_lock = threading.RLock()

        with self._task_locks_lock:
            # 必须先取到强引用再返回：若中途无人持有，弱引用字典的条目会被回收
            lock = self._task_locks.get(task_id)
            if lock is None:
                lock = threading.RLock()
                self._task_locks[task_id] = lock
            return lock
    
    def claim_task(self, task_id: str) -> bool:
        """
        线程安全的任务认领方法，使用任务级锁和数据库事务确保并发安全
        """
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                # 连接已关闭，重新初始化
                self._initialize()
                
        # 使用任务级别的锁，避免同一任务被多个线程同时认领
        with self._get_task_lock(task_id):
            try:
                # 获取当前时间
                now = datetime.datetime.now()
                
                # 乐观锁式认领：仅当当前为待处理时更新为处理中，并记录开始时间
                result = self._tasks_col.update_one(
                    {
                        'task_id': task_id,
                        'status': '待处理'  # 乐观锁条件
                    },
                    {
                        '$set': {
                            'status': '处理中',
                            'started_at': now
                        }
                    }
                )
                
                # 检查是否有文档受到影响
                if result.modified_count > 0:
                    logging.debug(f"任务 {task_id} 已成功认领")
                    return True
                
                # 再次检查任务状态以确保结果准确性；若已是“处理中”，说明被别的
                # worker 抢先认领，当前调用方不能继续执行这条任务。
                t = self.get_task(task_id)
                if t and t.get("status") == "处理中":
                    logging.debug(f"任务 {task_id} 已被其他线程认领")
                    return False
                
                logging.warning(f"任务 {task_id} 认领失败，可能已被其他线程处理")
                return False
                
            except Exception as e:
                logging.error(f"认领任务 {task_id} 失败: {str(e)}")
                return False

    def complete_task(self, task_id: str, success: bool) -> None:
        """
        线程安全的任务完成方法
        """
        with self._lock:
            if not hasattr(self, '_conn') or not self._conn:
                # 连接已关闭，重新初始化
                self._initialize()
                
        with self._get_task_lock(task_id):
            # 完成时同时写入结束时间
            self.update_task_status(task_id, "成功" if success else "失败")
            # 任务锁由 _task_locks 的弱引用自动回收，无需在此手动清理。
