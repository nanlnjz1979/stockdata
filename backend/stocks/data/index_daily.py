"""指数日线数据接口。

IndexDailyDataView 返回单只指数的时间序列；IndexDailySummaryView 返回全部指数
的概况（数量/最新日期/最新收盘）。数据来自 ClickHouse 的 index_daily 表。
"""

from datetime import datetime

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView


def _day_text(value) -> str:
    """把 ClickHouse 返回的日期/时间截断为 'YYYY-MM-DD' 文本。"""
    text = str(value)
    if "T" in text or " " in text:
        text = text.split("T")[0].split(" ")[0]
    return text


class IndexDailySummaryView(APIView):
    """指数概况：指数数量、总行数、最新日期，以及各指数最新收盘。"""

    def get(self, request):
        from db.db_pool import get_conn, put_conn

        conn = None
        try:
            conn = get_conn()
            totals = conn.execute("SELECT uniqExact(code), count(), max(date) FROM index_daily")
            index_count, row_count, latest = (totals[0] if totals else (0, 0, None))
            # index_daily 是 ReplacingMergeTree(_version)，ORDER BY (code, date)：
            # 同一 (code, date) 允许多版本共存，需按 _version 取最新。概况要的是
            # 「每个指数最新日期那一行」，故用 tuple(date, _version) —— date 定最新
            # 日期、_version 作同键去重 tie-break（与明细视图口径一致；参见
            # db_script/stock_data_vv.sql 的 argMax(close, tuple(date, _version))）。
            rows = conn.execute(
                """
                SELECT
                    code,
                    argMax(name, tuple(date, _version)) AS name,
                    max(date) AS last_date,
                    argMax(close, tuple(date, _version)) AS close
                FROM index_daily
                GROUP BY code
                ORDER BY code
                """
            )
            indices = [
                {
                    "code": row[0],
                    "name": row[1],
                    "last_date": _day_text(row[2]) if row[2] else "",
                    "close": row[3],
                }
                for row in rows or []
            ]
            return Response({
                "index_count": int(index_count or 0),
                "row_count": int(row_count or 0),
                "latest_date": _day_text(latest) if latest else "",
                "indices": indices,
            })
        except Exception as exc:
            return Response({"error": f"查询指数概况失败: {exc}"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class IndexDailyDataView(APIView):
    """单只指数的日线序列，按日期倒序返回。"""

    def get(self, request):
        from db.db_pool import get_conn, put_conn

        code = (request.query_params.get("code") or "").strip()
        if not code.isdigit() or len(code) != 6:
            return Response({"error": "code 需要是 6 位指数代码，如 000001"}, status=status.HTTP_400_BAD_REQUEST)
        start_s = request.query_params.get("start_date") or "19900101"
        end_s = request.query_params.get("end_date") or "21000101"
        try:
            start_date = datetime.strptime(start_s, "%Y%m%d").strftime("%Y-%m-%d")
            end_date = datetime.strptime(end_s, "%Y%m%d").strftime("%Y-%m-%d")
        except ValueError:
            return Response({"error": "start_date 或 end_date 格式应为 YYYYMMDD"}, status=status.HTTP_400_BAD_REQUEST)

        conn = None
        try:
            conn = get_conn()
            # code 已校验为 6 位数字、日期已格式化为 YYYY-MM-DD；仍走 dict 参数化
            # 而非 f-string 拼接，与 dragon_tiger.py 保持一致、杜绝注入面。
            rows = conn.execute(
                """
                SELECT
                    date,
                    argMax(name, _version) AS name,
                    argMax(open, _version) AS open,
                    argMax(close, _version) AS close,
                    argMax(high, _version) AS high,
                    argMax(low, _version) AS low,
                    argMax(volume, _version) AS volume
                FROM index_daily
                WHERE code = %(code)s AND date >= %(start_date)s AND date <= %(end_date)s
                GROUP BY date
                ORDER BY date DESC
                """,
                {'code': code, 'start_date': start_date, 'end_date': f"{end_date} 23:59:59"},
            )
            items = [
                {
                    "date": _day_text(row[0]),
                    "name": row[1],
                    "open": row[2],
                    "close": row[3],
                    "high": row[4],
                    "low": row[5],
                    "volume": row[6],
                }
                for row in rows or []
            ]
            return Response({"code": code, "count": len(items), "rows": items})
        except Exception as exc:
            return Response({"error": f"查询指数日线失败: {exc}"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)
