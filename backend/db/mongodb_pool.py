"""MongoDB 连接池（进程内全局单例）。

MongoDB 在 stockdata 里只承载**任务队列**（`stocks/tasks/tasksOrm.py` 的 tasks 集合）
与调度配置，不存业务行情数据（行情在 ClickHouse）。

- `get_mongo_conn()` 借出、`put_mongo_conn()` 归还；借出后必须在 finally 归还。
- 连接有存活上限（默认 1 小时）：`created_at` 记录连接的**真实创建时间**，借出/归还都
  不刷新，因此超龄回收依据的是连接存活时长而非「距上次归还的时长」。有效性按需探测：只有距上次使用（借出/归还）超过
  `IDLE_PROBE_SECONDS` 的连接，才在借出时用 `admin.command('ping')` 探活；空闲未超阈值
  的连接直接复用。归还时不再探活，只记录使用时间并入队。
- 驱动缺失时 `MONGO_AVAILABLE=False`，此时取连接会抛 ImportError——本机未装/未起
  MongoDB 时属预期，不影响 ClickHouse 链路。
"""

import threading
import logging
import time
from typing import Optional, Any

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# 空闲探活阈值（秒）：连接距上次使用未超过该时长时，借出时视为有效、跳过探活。
IDLE_PROBE_SECONDS = 30

# 尝试导入MongoDB驱动
try:
    from pymongo import MongoClient
    MONGO_AVAILABLE = True
    logger.info("MongoDB驱动加载成功")
except ImportError:
    logger.warning("MongoDB驱动未安装")
    MONGO_AVAILABLE = False

# 导入FileConfig类
from global_config.file_config import FileConfig

# 加载配置
mongo_config = FileConfig.get("mongodb", {
    "host": "localhost",
    "port": 27017,
    "user": "",
    "password": "",
    "database": "stockdata"
})


class MongoDBConnectionPool:
    """MongoDB数据库连接池管理类"""
    
    def __init__(self, min_connections: int = 5, max_connections: int = 20,
                 connection_timeout: float = 30.0, max_connection_age: float = 3600.0):
        """
        初始化连接池
        
        Args:
            min_connections: 最小连接数
            max_connections: 最大连接数
            connection_timeout: 连接超时时间（秒）
            max_connection_age: 连接最大存活时间（秒）
        """
        self.min_connections = min_connections
        self.max_connections = max_connections
        self.connection_timeout = connection_timeout
        self.max_connection_age = max_connection_age

        # 可用连接池
        self.available_connections: list = []
        # 总连接数计数器
        self.total_connections = 0
        # 锁，保证线程安全
        self.lock = threading.RLock()
        # 上次清理时间
        self.last_cleanup_time = time.time()
        # 每个连接的**真实创建时间**，键为 id(conn)。created_at 只在连接创建时
        # 记录，借出/归还都不刷新，因此 max_connection_age 是「连接存活上限」
        # 而非「距上次归还的时长」（后者会让频繁借还的连接永不超龄回收）。
        # 连接被剔除/关闭时同步移除，避免对象回收后 id 复用串号。
        self._created_at: dict = {}
    
    def _create_connection(self, **kwargs) -> Any:
        """
        创建新的MongoDB连接
        
        Returns:
            MongoDB客户端对象
        """
        try:
            if not MONGO_AVAILABLE:
                raise ImportError("MongoDB驱动未安装")
            
            # 提取必要的连接参数
            host = kwargs.get('host', 'localhost')
            port = kwargs.get('port', 27017)
            user = kwargs.get('user', '')
            password = kwargs.get('password', '')
            database = kwargs.get('database', 'stockdata')
            
            # 构建MongoDB连接字符串
            if user and password:
                conn_str = f"mongodb://{user}:{password}@{host}:{port}/{database}"
            else:
                conn_str = f"mongodb://{host}:{port}/{database}"
            
            # 创建MongoDB客户端
            client = MongoClient(
                conn_str,
                serverSelectionTimeoutMS=5000  # 服务器选择超时时间
            )
            
            # 验证连接是否成功
            client.admin.command('ping')
            
            logger.debug(f"创建新的MongoDB连接，当前总连接数: {self.total_connections + 1}")
            return client
        except Exception as e:
            logger.error(f"创建MongoDB连接失败: {str(e)}")
            raise
    
    def _is_valid_connection(self, conn_info: dict, force_probe: bool = False) -> bool:
        """
        检查连接是否有效（按需探活）

        距上次使用（借出或归还）未超过 IDLE_PROBE_SECONDS 时，直接判定为有效，
        省掉一次 ping 网络往返；超过阈值或 force_probe=True 时才真正探活。

        Args:
            conn_info: 连接信息字典，含 conn（连接对象）、created_at（真实创建时间）、
                last_used（最近一次借出或归还时间）
            force_probe: 忽略空闲阈值、强制探活（供 _cleanup_connections 回收长期空闲连接）

        Returns:
            连接是否有效
        """
        conn = conn_info['conn']
        created_at = conn_info['created_at']

        # 检查连接是否过期
        if time.time() - created_at > self.max_connection_age:
            logger.debug("MongoDB连接已过期")
            return False

        # 按需探活：空闲未超阈值视为有效，直接复用
        if not force_probe:
            last_used = conn_info.get('last_used', created_at)
            if time.time() - last_used <= IDLE_PROBE_SECONDS:
                return True

        # 检查连接是否有效
        try:
            conn.admin.command('ping')
            return True
        except Exception as e:
            logger.debug(f"MongoDB连接无效: {e}")
            return False

    def _cleanup_connections(self):
        """
        清理无效或过期的连接

        每 60 秒节流一次；此处保留强制探活（force_probe），用于回收长期空闲/失效连接。
        """
        current_time = time.time()
        # 每60秒清理一次，避免频繁清理
        if current_time - self.last_cleanup_time < 60:
            return

        logger.debug("开始清理过期或无效的MongoDB连接")
        self.last_cleanup_time = current_time

        valid_connections = []
        for conn_info in self.available_connections:
            if self._is_valid_connection(conn_info, force_probe=True):
                valid_connections.append(conn_info)
            else:
                # 关闭无效连接
                try:
                    conn_info['conn'].close()
                    self.total_connections -= 1
                    self._created_at.pop(id(conn_info['conn']), None)
                    logger.debug(f"关闭无效MongoDB连接，当前总连接数: {self.total_connections}")
                except Exception:
                    pass

        self.available_connections = valid_connections
    
    def get_connection(self, **kwargs) -> Any:
        """
        获取MongoDB连接
        
        Returns:
            MongoDB客户端对象
        """
        with self.lock:
            # 清理过期连接
            self._cleanup_connections()

            # 从可用连接池获取连接
            while self.available_connections:
                conn_info = self.available_connections.pop()
                if self._is_valid_connection(conn_info):
                    # 记录最近一次使用时间，供下一次借出时的空闲阈值判断
                    conn_info['last_used'] = time.time()
                    logger.debug("从连接池获取有效MongoDB连接")
                    return conn_info['conn']
                else:
                    # 关闭无效连接
                    try:
                        conn_info['conn'].close()
                        self.total_connections -= 1
                        self._created_at.pop(id(conn_info['conn']), None)
                        logger.debug(f"关闭无效MongoDB连接，当前总连接数: {self.total_connections}")
                    except Exception:
                        pass

            # 如果连接数未达到上限，创建新连接
            if self.total_connections < self.max_connections:
                conn = self._create_connection(**kwargs)
                self.total_connections += 1
                self._created_at[id(conn)] = time.time()
                return conn

        # 池已满：必须在锁外等待——归还方 return_connection 需要同一把锁，
        # 持锁等待会让归还永远进不来、等待必然超时。每轮短暂取锁重试。
        start_time = time.time()
        while time.time() - start_time < self.connection_timeout:
            time.sleep(0.1)
            with self.lock:
                self._cleanup_connections()
                if self.available_connections:
                    conn_info = self.available_connections.pop()
                    if self._is_valid_connection(conn_info):
                        conn_info['last_used'] = time.time()
                        logger.debug("等待后从连接池获取有效MongoDB连接")
                        return conn_info['conn']
                    try:
                        conn_info['conn'].close()
                        self.total_connections -= 1
                        self._created_at.pop(id(conn_info['conn']), None)
                        logger.debug(f"关闭无效MongoDB连接，当前总连接数: {self.total_connections}")
                    except Exception:
                        pass

        # 超时抛出异常
        raise TimeoutError("获取MongoDB连接超时")
    
    def return_connection(self, conn: Any):
        """
        归还MongoDB连接到连接池

        归还时不再探活，只记录使用时间并入队；连接是否仍然有效，交给下一次借出时
        按空闲阈值判断（超过 IDLE_PROBE_SECONDS 才会真正 ping）。

        Args:
            conn: MongoDB客户端对象
        """
        with self.lock:
            if conn:
                # 记录 last_used（最近一次使用时间）；created_at 保留连接的**真实
                # 创建时间**（借用期间暂存在 _created_at），归还时不再刷新——否则
                # 频繁借还会让 max_connection_age 失效、连接永不超龄回收。
                now = time.time()
                conn_info = {
                    'conn': conn,
                    'created_at': self._created_at.get(id(conn), now),
                    'last_used': now
                }
                self.available_connections.append(conn_info)
                logger.debug(f"MongoDB连接已归还到连接池，当前可用连接数: {len(self.available_connections)}")
    
    def close_all_connections(self):
        """
        关闭所有连接
        """
        with self.lock:
            logger.debug("关闭所有MongoDB连接")
            for conn_info in self.available_connections:
                try:
                    conn = conn_info['conn']
                    conn.close()
                except Exception as e:
                    logger.debug(f"关闭MongoDB连接失败: {e}")
            
            self.available_connections = []
            self.total_connections = 0
            self._created_at.clear()
            logger.debug("所有MongoDB连接已关闭")
    
    def get_stats(self) -> dict:
        """
        获取连接池状态信息
        
        Returns:
            连接池状态字典
        """
        with self.lock:
            return {
                'available_connections': len(self.available_connections),
                'total_connections': self.total_connections,
                'min_connections': self.min_connections,
                'max_connections': self.max_connections
            }


# 全局连接池实例
_global_mongo_pool: Optional[MongoDBConnectionPool] = None
_mongo_pool_lock = threading.RLock()


def get_mongo_pool() -> MongoDBConnectionPool:
    """
    获取全局MongoDB连接池实例
    
    Returns:
        MongoDB连接池实例
    """
    global _global_mongo_pool
    
    with _mongo_pool_lock:
        if _global_mongo_pool is None:
            _global_mongo_pool = MongoDBConnectionPool()
        return _global_mongo_pool


def get_mongo_conn(**kwargs) -> Any:
    """
    获取MongoDB连接
    
    Returns:
        MongoDB客户端对象
    """
    # 如果kwargs为空，从配置文件读取MongoDB连接参数
    if not kwargs:
        kwargs = {
            'host': mongo_config.get('host', 'localhost'),
            'port': mongo_config.get('port', 27017),
            'user': mongo_config.get('user', ''),
            'password': mongo_config.get('password', ''),
            'database': mongo_config.get('database', 'stockdata')
        }
    pool = get_mongo_pool()
    return pool.get_connection(**kwargs)


def put_mongo_conn(conn: Any):
    """
    归还MongoDB连接
    
    Args:
        conn: MongoDB客户端对象
    """
    pool = get_mongo_pool()
    pool.return_connection(conn)


def close_mongo_pool():
    """
    关闭MongoDB连接池
    """
    global _global_mongo_pool
    
    with _mongo_pool_lock:
        if _global_mongo_pool is not None:
            _global_mongo_pool.close_all_connections()
            _global_mongo_pool = None


def get_mongo_pool_stats() -> dict:
    """
    获取MongoDB连接池状态

    Returns:
        连接池状态字典
    """
    pool = get_mongo_pool()
    return pool.get_stats()
