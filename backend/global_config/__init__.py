"""全局配置包。

注意：本包内多处使用 `from backend.xxx import ...` 这种带 backend 前缀的绝对
导入（config.py、stock_info.py、data_fetch.py），需要项目根在 sys.path 上。
原先这依赖 db/__init__.py 的副作用——它恰好在更早被导入。但导入顺序会随
无关改动而变化（例如移除某个 app 后），一旦 global_config 先被导入就会失败。

因此这里自行完成路径自举，不再依赖导入顺序。
"""

import os
import sys


def _ensure_project_root_on_path():
    backend_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    project_root = os.path.dirname(backend_dir)
    for path in (backend_dir, project_root):
        if path not in sys.path:
            sys.path.insert(0, path)


_ensure_project_root_on_path()

from .config import GlobalConfig  # noqa: E402  (需先完成路径设置)
from .utils import norm_date  # noqa: E402
from .file_config import FileConfig  # noqa: E402

__all__ = ['GlobalConfig', 'norm_date', 'FileConfig']
