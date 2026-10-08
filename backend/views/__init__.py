"""视图模块包。

按功能拆分的视图模块集中于此。导入 ``restore_backup`` 子模块，保证包初始化后
``views.restore_backup`` 即可被引用（urls.py 与其它视图都按该路径导入）。
"""
from . import restore_backup