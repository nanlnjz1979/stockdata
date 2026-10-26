"""全局配置包。

导入约定：项目内统一使用 Django 原生的顶层导入（db / global_config / stocks /
views）。历史上这里曾需要把项目根加入 sys.path，以便支持
`from backend.xxx import ...` 形式的导入；该形式已全部消除，故不再需要任何
sys.path 操作。

调度配置（原 GlobalConfig）已迁出：定义只存在 SQLite 的 scheduled_jobs 表，
读写见 stocks/schedule_configs.py。
"""

from .utils import norm_date
from .file_config import FileConfig

__all__ = ['norm_date', 'FileConfig']
