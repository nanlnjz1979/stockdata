"""按模型定义补齐缺失的 SQLite 表。

历史遗留脚本：早期用 schema_editor 绕过 migrations 直接建表。现在迁移已完整
（见 stocks/migrations/），正常情况下用 `python manage.py migrate` 即可，本脚本
仅在需要补建个别表时使用。

原先还包含 StockDaily、StockUpdateStatus，这两个模型已删除——它们的字段是
CSV/SQLite 时代的遗留，与 ClickHouse 的 stock_daily 结构不一致，且从未被写入。
"""
import os
import django
from django.db import connection

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'stockserver.settings')
django.setup()

from stocks.models import StockBasic, StockFinance

models = [StockBasic, StockFinance]

existing = set(connection.introspection.table_names())
created = []

with connection.schema_editor() as schema:
    for m in models:
        table = m._meta.db_table
        if table not in existing:
            schema.create_model(m)
            created.append(table)

print('Created tables:', created)
print('All tables:', connection.introspection.table_names())
