"""DDL 内省与摘要测试。

重点验证：
- 规范化对「不改变语义的书写差异」稳定（缩进、空白、注释、结尾分号）
- 规范化**不**误伤引号内的内容（字符串字面量、含空格的标识符）
- 结构变化必须改变摘要
- 表名/库名做标识符校验，防止拼接 SQL
"""

from django.test import SimpleTestCase

from stocks.ddl_introspection import (
    DdlIntrospectionError,
    collect_structure_catalog,
    components_ddl_sha256,
    ddl_sha256,
    fetch_create_statement,
    normalize_ddl,
    structure_catalog_sha256,
)
from stocks.tests.manifest_fixture_conn import ManifestFixtureConn

TABLE_DDL = """CREATE TABLE default.stock_daily
(
    `code` String,
    `date` DateTime,
    `open` Float64 CODEC(Delta(8), ZSTD(1)),
    `volume` Int64
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
ORDER BY (code, date)
SETTINGS index_granularity = 8192"""

VIEW_DDL = """CREATE VIEW default.stock_daily_qfq_v
(
    `code` String,
    `date` DateTime
)
AS SELECT
    code,
    date
FROM default.stock_daily"""


class FakeConn:
    """按 SHOW CREATE TABLE 的目标对象返回预置 DDL。"""

    def __init__(self, mapping):
        self.mapping = mapping
        self.queries = []

    def execute(self, sql, *args, **kwargs):
        self.queries.append(sql)
        key = sql.split()[-1]
        if key not in self.mapping:
            raise RuntimeError(f"Table {key} doesn't exist")
        return [(self.mapping[key],)]


class NormalizeDdlTests(SimpleTestCase):
    def test_collapses_indentation_and_newlines(self):
        one = "CREATE TABLE t\n(\n  a Int\n)"
        two = "CREATE TABLE t (a Int)"
        self.assertEqual(normalize_ddl(one), normalize_ddl(two))

    def test_removes_trailing_semicolon(self):
        self.assertEqual(normalize_ddl("SELECT 1;"), normalize_ddl("SELECT 1"))

    def test_strips_line_comments(self):
        with_comment = "CREATE TABLE t\n(\n  a Int -- 主键\n)"
        without = "CREATE TABLE t (a Int)"
        self.assertEqual(normalize_ddl(with_comment), normalize_ddl(without))

    def test_double_dash_inside_string_is_preserved(self):
        ddl = "CREATE TABLE t (a String DEFAULT 'x--y')"
        self.assertIn("'x--y'", normalize_ddl(ddl))

    def test_preserves_whitespace_inside_string_literal(self):
        ddl = "CREATE TABLE t (a String DEFAULT 'hello   world')"
        self.assertIn("'hello   world'", normalize_ddl(ddl))

    def test_preserves_backtick_identifier(self):
        ddl = "CREATE TABLE t (`my col` Int)"
        self.assertIn("`my col`", normalize_ddl(ddl))

    def test_escaped_quote_does_not_end_literal(self):
        ddl = "CREATE TABLE t (a String DEFAULT 'it\\'s fine')"
        normalized = normalize_ddl(ddl)
        self.assertIn("it\\'s fine", normalized)

    def test_normalization_is_idempotent(self):
        once = normalize_ddl(TABLE_DDL)
        self.assertEqual(once, normalize_ddl(once))

    def test_non_string_is_rejected(self):
        with self.assertRaises(DdlIntrospectionError):
            normalize_ddl(None)


class FetchCreateStatementTests(SimpleTestCase):
    def test_returns_ddl(self):
        conn = FakeConn({"default.stock_daily": TABLE_DDL})
        self.assertEqual(fetch_create_statement(conn, "default", "stock_daily"), TABLE_DDL)

    def test_missing_object_raises(self):
        conn = FakeConn({})
        with self.assertRaises(DdlIntrospectionError):
            fetch_create_statement(conn, "default", "nope")

    def test_rejects_unsafe_identifier(self):
        conn = FakeConn({})
        for bad in ("stock_daily; DROP TABLE x", "a b", "", None, "1abc"):
            with self.assertRaises(DdlIntrospectionError):
                fetch_create_statement(conn, "default", bad)

    def test_rejects_unsafe_database(self):
        conn = FakeConn({})
        with self.assertRaises(DdlIntrospectionError):
            fetch_create_statement(conn, "default; --", "stock_daily")


class DdlSha256Tests(SimpleTestCase):
    def test_same_structure_same_hash(self):
        conn_a = FakeConn({"default.stock_daily": TABLE_DDL})
        conn_b = FakeConn({"default.stock_daily": TABLE_DDL.replace("    ", "  ")})
        self.assertEqual(
            ddl_sha256(conn_a, "default", "stock_daily"),
            ddl_sha256(conn_b, "default", "stock_daily"),
        )

    def test_structure_change_changes_hash(self):
        changed = TABLE_DDL.replace("`volume` Int64", "`volume` Int32")
        conn_a = FakeConn({"default.stock_daily": TABLE_DDL})
        conn_b = FakeConn({"default.stock_daily": changed})
        self.assertNotEqual(
            ddl_sha256(conn_a, "default", "stock_daily"),
            ddl_sha256(conn_b, "default", "stock_daily"),
        )

    def test_engine_change_changes_hash(self):
        changed = TABLE_DDL.replace("ReplacingMergeTree", "MergeTree")
        conn_a = FakeConn({"default.stock_daily": TABLE_DDL})
        conn_b = FakeConn({"default.stock_daily": changed})
        self.assertNotEqual(
            ddl_sha256(conn_a, "default", "stock_daily"),
            ddl_sha256(conn_b, "default", "stock_daily"),
        )

    def test_hash_format(self):
        conn = FakeConn({"default.stock_daily": TABLE_DDL})
        digest = ddl_sha256(conn, "default", "stock_daily")
        self.assertTrue(digest.startswith("sha256:"))
        self.assertEqual(len(digest), len("sha256:") + 64)
        self.assertEqual(digest, digest.lower())

    def test_view_ddl_is_supported(self):
        conn = FakeConn({"default.stock_daily_qfq_v": VIEW_DDL})
        digest = ddl_sha256(conn, "default", "stock_daily_qfq_v")
        self.assertTrue(digest.startswith("sha256:"))

    def test_same_ddl_different_name_differs(self):
        # 表名参与摘要，避免把两张同名结构不同用途的表混为一谈
        conn_a = FakeConn({"default.a": TABLE_DDL})
        conn_b = FakeConn({"default.b": TABLE_DDL})
        self.assertNotEqual(
            ddl_sha256(conn_a, "default", "a"), ddl_sha256(conn_b, "default", "b")
        )


class ComponentsDdlSha256Tests(SimpleTestCase):
    TABLES = {
        "none": "stock_daily",
        "qfq": "stock_daily_qfq_v",
        "hfq": "stock_daily_hfq_v",
    }

    def _conn(self, suffix=""):
        return FakeConn({
            "default.stock_daily": TABLE_DDL,
            "default.stock_daily_qfq_v": VIEW_DDL + suffix,
            "default.stock_daily_hfq_v": VIEW_DDL + suffix,
        })

    def test_combined_hash_is_stable(self):
        self.assertEqual(
            components_ddl_sha256(self._conn(), self.TABLES),
            components_ddl_sha256(self._conn(), self.TABLES),
        )

    def test_any_component_change_changes_combined_hash(self):
        base = components_ddl_sha256(self._conn(), self.TABLES)
        changed = components_ddl_sha256(self._conn(" -- touched"), self.TABLES)
        # 注释不影响规范化，故此处应相等；改用真实结构变化验证
        self.assertEqual(base, changed)

        structural = FakeConn({
            "default.stock_daily": TABLE_DDL,
            "default.stock_daily_qfq_v": VIEW_DDL.replace("DateTime", "Date"),
            "default.stock_daily_hfq_v": VIEW_DDL,
        })
        self.assertNotEqual(base, components_ddl_sha256(structural, self.TABLES))

    def test_key_order_does_not_matter(self):
        reversed_tables = {
            "hfq": "stock_daily_hfq_v",
            "qfq": "stock_daily_qfq_v",
            "none": "stock_daily",
        }
        self.assertEqual(
            components_ddl_sha256(self._conn(), self.TABLES),
            components_ddl_sha256(self._conn(), reversed_tables),
        )

    def test_empty_mapping_is_rejected(self):
        with self.assertRaises(DdlIntrospectionError):
            components_ddl_sha256(self._conn(), {})

    def test_unsafe_table_name_is_rejected(self):
        with self.assertRaises(DdlIntrospectionError):
            components_ddl_sha256(self._conn(), {"none": "x; DROP TABLE y"})

    def test_unsafe_mode_key_is_rejected(self):
        with self.assertRaises(DdlIntrospectionError):
            components_ddl_sha256(self._conn(), {"no ne": "stock_daily"})


class StructureCatalogTests(SimpleTestCase):
    def test_catalog_contains_all_objects_columns_and_ddl(self):
        catalog = collect_structure_catalog(ManifestFixtureConn())

        self.assertEqual(catalog["database"], "default")
        self.assertEqual(
            [item["name"] for item in catalog["objects"]],
            ["stock_daily", "stock_daily_hfq_v", "stock_daily_qfq_v", "stock_fin"],
        )
        self.assertEqual(
            catalog["objects"][0]["columns"][0],
            {
                "position": 1,
                "name": "code",
                "type": "String",
                "defaultKind": "",
                "defaultExpression": "",
                "comment": "",
            },
        )
        self.assertTrue(catalog["objects"][0]["ddl"].startswith("CREATE TABLE"))
        self.assertTrue(catalog["objects"][0]["ddlHash"].startswith("sha256:"))
        self.assertEqual(catalog["catalogHash"], structure_catalog_sha256(catalog))

    def test_catalog_reads_each_object_ddl_exactly_once(self):
        conn = ManifestFixtureConn()

        collect_structure_catalog(conn)

        show_create = [sql for sql, _ in conn.queries if sql.startswith("SHOW CREATE TABLE")]
        self.assertEqual(len(show_create), len(conn.objects))
        self.assertEqual(len(show_create), len(set(show_create)))

    def test_catalog_hash_changes_with_any_object_ddl(self):
        base_objects = {
            "stock_info": {
                "engine": "ReplacingMergeTree",
                "columns": ("code", "name"),
                "ddl": "CREATE TABLE default.stock_info (code String, name String) ENGINE = ReplacingMergeTree ORDER BY code",
            },
            "stock_fin": {
                "engine": "ReplacingMergeTree",
                "columns": ("code", "report_date", "revenue"),
                "ddl": "CREATE TABLE default.stock_fin (code String, report_date Date, revenue Float64) ENGINE = ReplacingMergeTree ORDER BY (code, report_date)",
            },
        }
        base = collect_structure_catalog(ManifestFixtureConn(objects=base_objects))
        changed_objects = {
            **base_objects,
            "stock_fin": {
                **base_objects["stock_fin"],
                "ddl": base_objects["stock_fin"]["ddl"].replace("Float64", "Decimal(18, 4)"),
            },
        }
        changed = collect_structure_catalog(ManifestFixtureConn(objects=changed_objects))

        self.assertNotEqual(base["catalogHash"], changed["catalogHash"])

    def test_unknown_object_is_explicitly_unclassified(self):
        objects = {
            "mystery": {
                "engine": "Log",
                "columns": ("value",),
                "ddl": "CREATE TABLE default.mystery (value String) ENGINE = Log",
            },
        }
        catalog = collect_structure_catalog(ManifestFixtureConn(objects=objects))
        item = catalog["objects"][0]
        self.assertEqual(item["semanticRole"], "unclassified")
        self.assertFalse(item["pointInTimeSafe"])
        self.assertTrue(item["limitations"])

    def test_catalog_can_be_scoped_to_the_dataset_objects(self):
        objects = {
            "stock_daily": {
                "engine": "ReplacingMergeTree",
                "columns": ("code", "date"),
                "ddl": "CREATE TABLE default.stock_daily (code String, date Date) ENGINE = ReplacingMergeTree ORDER BY (code, date)",
            },
            "stock_daily_hfq_v": {
                "engine": "View",
                "columns": ("code", "date"),
                "ddl": "CREATE VIEW default.stock_daily_hfq_v AS SELECT * FROM default.stock_daily",
            },
            "stock_fin": {
                "engine": "ReplacingMergeTree",
                "columns": ("code", "report_date"),
                "ddl": "CREATE TABLE default.stock_fin (code String, report_date Date) ENGINE = ReplacingMergeTree ORDER BY (code, report_date)",
            },
        }
        conn = ManifestFixtureConn(objects=objects)

        catalog = collect_structure_catalog(
            conn,
            object_names=("stock_daily_hfq_v", "stock_daily"),
        )

        self.assertEqual(
            [item["name"] for item in catalog["objects"]],
            ["stock_daily", "stock_daily_hfq_v"],
        )
        show_create = [sql for sql, _ in conn.queries if sql.startswith("SHOW CREATE TABLE")]
        self.assertNotIn("SHOW CREATE TABLE default.stock_fin", show_create)

    def test_catalog_rejects_requested_object_missing_from_database(self):
        with self.assertRaises(DdlIntrospectionError):
            collect_structure_catalog(
                ManifestFixtureConn(),
                object_names=("stock_daily", "missing_table"),
            )
