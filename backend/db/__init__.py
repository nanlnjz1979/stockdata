"""数据库连接池模块。

导入约定：项目内统一使用 Django 原生的顶层导入（db / global_config / stocks /
views），不再使用 `from backend.xxx import ...` 这种带项目根前缀的形式。

历史上两种约定并存，导致 `backend` 包的存在依赖 global_config 的 sys.path
自举先执行——导入顺序一变（如增删某个 app）就会失败。现已统一，无需任何
sys.path 操作。
"""

# 从db_pool导入核心函数以便直接从db包访问
from .db_pool import (
    get_pool,
    get_conn,
    put_conn,
    close_pool,
    get_pool_stats,
    DatabaseConnectionPool
)

# 从mongodb_pool导入MongoDB连接池函数
from .mongodb_pool import (
    get_mongo_pool,
    get_mongo_conn,
    put_mongo_conn,
    close_mongo_pool,
    get_mongo_pool_stats,
    MongoDBConnectionPool
)

# Redis连接池已移除

# 模块版本信息
__version__ = "1.0.0"
__all__ = [
    # db_pool functions
    'get_pool',
    'get_conn',
    'put_conn',
    'close_pool',
    'get_pool_stats',
    'DatabaseConnectionPool',
    # mongodb_pool functions
    'get_mongo_pool',
    'get_mongo_conn',
    'put_mongo_conn',
    'close_mongo_pool',
    'get_mongo_pool_stats',
    'MongoDBConnectionPool',
]