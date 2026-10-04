"""数据库连接池模块"""

import os
import sys


def _ensure_project_root_on_path():
    """把 backend 目录与项目根加入 sys.path。

    项目内多处使用 `from backend.xxx import ...` 这种带 backend 前缀的绝对
    导入，需要项目根（stockdata/）在 sys.path 上，否则 `import backend` 会失败。

    原先这段逻辑在 db/import_utils.py 的 add_project_paths()，但该模块除被此处
    重新导出外无人调用，故内联。**必须在导入 db_pool 之前执行**——db_pool 自身
    就有 `from backend.global_config.file_config import FileConfig`，晚于导入
    调用则无效（原实现即存在此顺序问题，直接 `import db.db_pool` 会失败）。
    """
    backend_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    project_root = os.path.dirname(backend_dir)
    for path in (backend_dir, project_root):
        if path not in sys.path:
            sys.path.insert(0, path)


_ensure_project_root_on_path()

# 从db_pool导入核心函数以便直接从db包访问
from .db_pool import (  # noqa: E402  (需先完成路径设置)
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