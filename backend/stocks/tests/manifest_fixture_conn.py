"""Shared ClickHouse connection fake for Manifest construction tests."""

from datetime import date


DAILY_COLUMNS = ("code", "date", "open", "high", "low", "close", "volume")


def _default_objects():
    return {
        "stock_daily": {
            "engine": "ReplacingMergeTree",
            "columns": DAILY_COLUMNS,
            "ddl": (
                "CREATE TABLE default.stock_daily (code String, date DateTime, "
                "open Float64, high Float64, low Float64, close Float64, volume Int64) "
                "ENGINE = ReplacingMergeTree ORDER BY (code, date)"
            ),
        },
        "stock_daily_qfq_v": {
            "engine": "View",
            "columns": DAILY_COLUMNS,
            "ddl": "CREATE VIEW default.stock_daily_qfq_v AS SELECT * FROM default.stock_daily",
        },
        "stock_daily_hfq_v": {
            "engine": "View",
            "columns": DAILY_COLUMNS,
            "ddl": "CREATE VIEW default.stock_daily_hfq_v AS SELECT * FROM default.stock_daily",
        },
        "stock_fin": {
            "engine": "ReplacingMergeTree",
            "columns": ("code", "date", "CM_ROE", "CM_NPAS"),
            "ddl": (
                "CREATE TABLE default.stock_fin (code String, date Date, "
                "CM_ROE Float64, CM_NPAS Float64) "
                "ENGINE = ReplacingMergeTree ORDER BY (code, date)"
            ),
        },
    }


class ManifestFixtureConn:
    """Return deterministic catalog, quality, and DDL query results.

    The catalog intentionally includes every configured object, not only the three
    daily component tables. Tests can therefore verify that the complete database
    structure enters the Manifest.
    """

    def __init__(
        self,
        *,
        count=100,
        span=(date(2024, 1, 1), date(2024, 12, 31)),
        objects=None,
    ):
        self.count = count
        self.span = span
        self.objects = objects or _default_objects()
        self.queries = []

    def _target(self, sql):
        target = sql.split("FROM")[-1].strip() if "FROM" in sql else sql.split()[-1]
        return target.split(".")[-1]

    def execute(self, sql, params=None, *args, **kwargs):
        self.queries.append((sql, params))
        if sql.startswith("SELECT name, engine FROM system.tables"):
            return [(name, spec["engine"]) for name, spec in sorted(self.objects.items())]
        if sql.startswith("SELECT table, position"):
            rows = []
            for table, spec in sorted(self.objects.items()):
                for position, name in enumerate(spec["columns"], start=1):
                    rows.append((table, position, name, "String", "", "", ""))
            return rows

        table = self._target(sql)
        spec = self.objects.get(table)
        if spec is None:
            raise RuntimeError(f"Table {table} doesn't exist")
        if sql.startswith("SELECT count()"):
            return [(self.count,)]
        if sql.startswith("SELECT min(date)"):
            return [self.span]
        if sql.startswith("DESCRIBE"):
            return [(column,) for column in spec["columns"]]
        if sql.startswith("SHOW CREATE"):
            return [(spec["ddl"],)]
        raise RuntimeError(f"unexpected SQL: {sql}")
