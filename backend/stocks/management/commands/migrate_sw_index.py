"""把 `sw_index` 表从旧 44 列迁移到新 14 列（akshare 源），并重建 `sw_index_v` 视图。

背景：`db_script/sw_index.sql` 用的是 `CREATE TABLE IF NOT EXISTS`——旧表已存在时
不会重建，导致表其实一直是旧的 44 列，而 `sw_akshare_update` 写 14 列会报
``No such column volume``。本命令负责真正完成这次迁移。

默认只**预检**（打印将要做什么），加 ``--apply`` 才执行。迁移步骤：

1. 校验当前 `sw_index` 是旧 44 列结构，且 `sw_index_legacy` 尚不存在（存在则中止，避免覆盖）。
2. `RENAME TABLE default.sw_index TO default.sw_index_legacy`（旧数据归档，不删）。
3. 执行 `db_script/sw_index.sql` 建新 14 列表。
4. 执行 `db_script/sw_index_v.sql` 重建视图。

用法::

    python manage.py migrate_sw_index                        # 预检
    python manage.py migrate_sw_index --apply                # 执行迁移
    python manage.py migrate_sw_index --drop-legacy --apply  # 迁移后删除归档表 sw_index_legacy
"""

import os

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from db.db_pool import get_conn, put_conn

NEW_MARKER = "volume"      # 新 14 列独有
OLD_MARKER = "lyrPe"       # 旧 44 列独有


def _columns(conn, table):
    try:
        return [row[0] for row in conn.execute(f"DESCRIBE TABLE default.{table}")]
    except Exception:
        return None


def _table_exists(conn, table):
    rows = conn.execute(f"EXISTS TABLE default.{table}")
    return bool(rows and rows[0][0])


def _statements(sql_text):
    """去掉 `--` 行注释后按分号切分，返回非空语句列表。"""
    lines = [line.split("--", 1)[0] for line in sql_text.splitlines()]
    body = "\n".join(lines)
    return [stmt.strip() for stmt in body.split(";") if stmt.strip()]


def _run_sql_file(conn, filename):
    path = os.path.join(str(settings.BASE_DIR), "db_script", filename)
    with open(path, encoding="utf-8") as handle:
        sql_text = handle.read()
    count = 0
    for stmt in _statements(sql_text):
        conn.execute(stmt)
        count += 1
    return count


class Command(BaseCommand):
    help = "把 sw_index 从旧 44 列迁移到新 14 列并重建 sw_index_v 视图"

    def add_arguments(self, parser):
        parser.add_argument("--apply", action="store_true", help="真正执行迁移（缺省仅预检）")
        parser.add_argument("--drop-legacy", action="store_true",
                            help="删除归档表 sw_index_legacy（不可恢复；仅当 sw_index 已是新结构时允许）")

    def handle(self, *args, **options):
        apply = options["apply"]
        conn = get_conn()
        try:
            cols = _columns(conn, "sw_index")
            if cols is None:
                raise CommandError("default.sw_index 不存在，请先确认实例与库名")

            has_new = NEW_MARKER in cols
            has_old = OLD_MARKER in cols

            if options["drop_legacy"]:
                self._drop_legacy(conn, has_new, apply)
                return

            if has_new and not has_old:
                self.stdout.write(self.style.SUCCESS(
                    f"sw_index 已是新结构（{len(cols)} 列），无需迁移表。"))
                if apply:
                    n = _run_sql_file(conn, "sw_index_v.sql")
                    self.stdout.write(f"已重建 sw_index_v（{n} 条语句）")
                else:
                    self.stdout.write("（--apply 时才会重建 sw_index_v 视图）")
                return

            if not (has_old and not has_new):
                raise CommandError(
                    f"sw_index 结构无法识别（列数={len(cols)}），请人工检查后处理")

            legacy_exists = _table_exists(conn, "sw_index_legacy")
            self.stdout.write(f"当前 sw_index：旧结构（{len(cols)} 列）")
            self.stdout.write(f"sw_index_legacy 是否已存在：{legacy_exists}")
            self.stdout.write("将执行：RENAME sw_index -> sw_index_legacy，建新 14 列表，重建视图")

            if not apply:
                self.stdout.write(self.style.WARNING(
                    "预检完成。确认无误后加 --apply 执行。"))
                return

            if legacy_exists:
                raise CommandError(
                    "sw_index_legacy 已存在，可能是上次迁移未完成；请人工确认后再处理")

            conn.execute("RENAME TABLE default.sw_index TO default.sw_index_legacy")
            self.stdout.write("已重命名 sw_index -> sw_index_legacy")

            created = _run_sql_file(conn, "sw_index.sql")
            self.stdout.write(f"已建新表（{created} 条语句）")

            view = _run_sql_file(conn, "sw_index_v.sql")
            self.stdout.write(f"已重建视图（{view} 条语句）")

            new_cols = _columns(conn, "sw_index") or []
            self.stdout.write(self.style.SUCCESS(
                f"迁移完成：sw_index 现有 {len(new_cols)} 列；旧数据在 sw_index_legacy"))
        finally:
            put_conn(conn)

    def _drop_legacy(self, conn, sw_index_is_new, apply):
        """删除归档表 sw_index_legacy（不可恢复）。"""
        if not _table_exists(conn, "sw_index_legacy"):
            self.stdout.write("sw_index_legacy 不存在，无需删除。")
            return
        if not sw_index_is_new:
            raise CommandError(
                "当前 sw_index 仍是旧结构，不能删归档表（否则旧数据无处可回退）")
        self.stdout.write("将执行：DROP TABLE default.sw_index_legacy（不可恢复）")
        if not apply:
            self.stdout.write(self.style.WARNING("预检完成。确认后加 --apply 执行。"))
            return
        conn.execute("DROP TABLE default.sw_index_legacy")
        self.stdout.write(self.style.SUCCESS("已删除 sw_index_legacy"))
