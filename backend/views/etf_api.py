"""ETF 数据查询接口。

路由：``/api/stocks/etf/...``。数据由 ``stocks/tasks/etf_update.py`` 每日采集，
这里提供只读查询，以及「生成 ETF 日线增量任务」的入口；日线行序与
``/api/stocks/data/daily`` 保持一致的列表形式，方便前端复用同一套渲染逻辑。
"""

import logging
import re
from datetime import date, datetime

from rest_framework import status
from rest_framework.exceptions import ValidationError
from rest_framework.response import Response
from rest_framework.views import APIView

from views.manual_job import ManualJobView

logger = logging.getLogger(__name__)

# 单次日线查询的返回上限：ETF 十年也就 2400 行左右，5000 足够且能防异常参数
MAX_DAILY_ROWS = 5000



def _parse_date(value):
    """接受 'YYYY-MM-DD' / 'YYYY-MM-DDTHH:MM:SS' / date；无法解析返回 None。"""
    if value in (None, ""):
        return None
    text = str(value).strip().split("T")[0].split(" ")[0]
    try:
        return datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        return None


class EtfListView(APIView):
    """GET /api/stocks/etf/list —— ETF 基础信息 + 最近交易日行情。

    当日快照（价格/成交额/规模）来自 ``etf_info_v``；涨跌幅与最近收盘只有存在
    日线时才有，故左连 ``etf_daily_v`` 的最新一行，没有历史的返回 null。
    列表按成交额降序，前端可再按涨跌幅等重排。
    """

    def get(self, request):
        from db.db_pool import get_conn, put_conn

        conn = None
        try:
            conn = get_conn()
            rows = conn.execute(
                """
                SELECT
                    i.code, i.name, i.market, i.price, i.amount,
                    i.total_mv, i.float_mv, i.data_date,
                    d.pct_change, d.close, d.last_date
                FROM default.etf_info_v AS i
                LEFT JOIN (
                    SELECT code,
                           argMax(pct_change, date) AS pct_change,
                           argMax(close, date)      AS close,
                           max(date)                AS last_date
                    FROM default.etf_daily_v
                    GROUP BY code
                ) AS d USING code
                ORDER BY i.amount DESC, i.code
                """
            )
            etfs = []
            for row in rows or []:
                # LEFT JOIN 未命中时 ClickHouse 用类型默认值填充：Date 是 1970-01-01
                last_date = str(row[10] or "")
                has_history = bool(last_date) and not last_date.startswith("1970-01-01")
                etfs.append({
                    "code": row[0],
                    "name": row[1],
                    "market": row[2],
                    "price": row[3],
                    "amount": row[4],
                    "total_mv": row[5],
                    "float_mv": row[6],
                    "date": str(row[7] or ""),
                    "pct_change": row[8] if has_history else None,
                    "last_close": row[9] if has_history else None,
                    "last_date": last_date if has_history else None,
                    "has_history": has_history,
                })
            return Response({
                "count": len(etfs),
                "with_history": sum(1 for item in etfs if item["has_history"]),
                "amount_total": sum(float(item["amount"] or 0) for item in etfs),
                "etfs": etfs,
            })
        except Exception:
            logger.exception("查询 ETF 列表失败")
            return Response({"error": "查询 ETF 列表失败"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class EtfDailyView(APIView):
    """GET /api/stocks/etf/daily?code=510300&start_date=&end_date= —— ETF 日线。

    返回行序：[date, open, high, low, close, volume, amount, pct_change]，
    volume 单位是「份」（新浪源本身就是份；东财兜底侧已 ×100 对齐），pct_change 是百分数。
    """

    def get(self, request):
        from db.db_pool import get_conn, put_conn

        code = str(request.query_params.get("code") or "").strip()
        if not re.fullmatch(r"\d{6}", code):
            return Response({"error": "code 需要是 6 位 ETF 代码"}, status=status.HTTP_400_BAD_REQUEST)

        start = _parse_date(request.query_params.get("start_date"))
        end = _parse_date(request.query_params.get("end_date"))
        if start and end and start > end:
            return Response({"error": "start_date 不能晚于 end_date"}, status=status.HTTP_400_BAD_REQUEST)

        where = ["code = %(code)s"]
        params = {"code": code, "limit": MAX_DAILY_ROWS}
        if start:
            where.append("date >= %(start)s")
            params["start"] = start
        if end:
            where.append("date <= %(end)s")
            params["end"] = end

        conn = None
        try:
            conn = get_conn()
            rows = conn.execute(
                f"""
                SELECT date, open, high, low, close, volume, amount, pct_change
                FROM default.etf_daily_v
                WHERE {' AND '.join(where)}
                ORDER BY date
                LIMIT %(limit)s
                """,
                params,
            )
            return Response([
                [str(row[0]), row[1], row[2], row[3], row[4], row[5], row[6], row[7]]
                for row in rows or []
            ])
        except Exception:
            logger.exception("查询 ETF 日线失败 code=%s", code)
            return Response({"error": "查询 ETF 日线失败"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class EtfGenerateView(APIView):
    """生成 ETF 日线任务（入队，不执行）。

    POST ``/api/stocks/etf/generate``
      - 不带参数：增量，按每只 ETF 的 ``max(date)+1`` 补到今天
      - ``start=YYYY-MM-DD``：增量起点，已有数据的仍从下一天继续
      - ``backfill=1``：真全量回填，每只 ETF 一律从 ``start``（缺省
        2015-01-01）拉起，不按库里最新日期截断；同日覆盖保证幂等
      - ``dry_run=1``：只预览将生成的条数

    与指数日线同一套模式：任务写进 ``tasks`` 表，由队列消费（数据更新页启动
    队列），「计划任务」页能看到每一条。
    """

    def post(self, request):
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import EtfUpdateTask, QtasksOrm

        data = getattr(request, "data", None) or {}
        raw_start = str(request.query_params.get("start") or data.get("start") or "").strip()
        dry_run = str(
            request.query_params.get("dry_run") or data.get("dry_run") or ""
        ).lower() in ("1", "true", "yes")
        # backfill=true：真全量回填，每只 ETF 一律从 start（缺省 2015-01-01）拉起，
        # 不按库里最新日期截断。增量入口不传这个参数。
        backfill = str(
            request.query_params.get("backfill") or data.get("backfill") or ""
        ).lower() in ("1", "true", "yes")

        start = None
        if raw_start:
            start = _parse_date(raw_start)
            if start is None:
                raise ValidationError({"start": "start 需要是 YYYY-MM-DD"})
            if start > date.today():
                raise ValidationError({"start": "start 不能晚于今天"})

        conn = None
        try:
            from stocks.tasks.etf_update import DEFAULT_START as ETF_DEFAULT_START

            orm = QtasksOrm.get_instance()
            conn = get_conn()
            task = EtfUpdateTask(orm)
            task_params = {"start": start.isoformat()} if start else {}
            if backfill:
                task_params["backfill"] = True
                if not start:
                    task_params["start"] = ETF_DEFAULT_START.isoformat()
            result = task.generate(
                EtfUpdateTask.taskID(),
                "生成 ETF 日线任务",
                params=task_params,
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )
            generated = int(result.get("generated", 0))
            if backfill:
                message = (f"将生成 {generated} 个 ETF 回填任务（从 "
                           f"{task_params['start']} 全量拉取）" if dry_run
                           else f"已生成 {generated} 个 ETF 回填任务（从 {task_params['start']} 全量拉取）")
            else:
                message = (f"将生成 {generated} 个 ETF 更新任务" if dry_run
                           else f"已生成 {generated} 个 ETF 更新任务")
            if result.get("skipped_duplicate"):
                message += f"，跳过重复 {result['skipped_duplicate']} 个"
            if result.get("skipped_no_range"):
                message += f"，无新日期 {result['skipped_no_range']} 个"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "message": message,
                **result,
            })
        except ValidationError:
            raise
        except Exception as exc:
            logger.exception("生成 ETF 更新任务失败")
            return Response(
                {"success": False, "message": f"生成失败: {exc}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)


class EtfFactorSyncView(ManualJobView):
    """ETF 复权因子刷新的手动入口。

    GET  ``/api/stocks/etf/factors[?task_id=]``  查询最近一次执行记录
    POST ``/api/stocks/etf/factors``             触发一次全量刷新

    与每周六 19:30 的 ``ETF_FACTOR_SYNC`` 共用同一个函数；因子表为空或落后
    行情超过 10 天时，定时任务在工作日也会补跑。
    """

    job_func = "stocks.tasks.etf_factors:refresh_factors"
    job_name = "ETF 复权因子刷新"

    def running_check(self):
        from stocks.tasks import etf_factors

        return etf_factors.is_running()

    def extra_payload(self, request):
        from stocks.tasks import etf_factors

        return {"progress": etf_factors.get_progress()}
