"""财务数据抓取（生成队列任务 -> 逐只抓取写 CSV -> 队列跑空后装载）。

路由：``/api/stocks/update/financial_data/generate``。

和指数日线同一套模式：接口只把任务写进 ``tasks`` 表，真正抓取由任务队列消费，
每只股票一条任务，「计划任务」页能看到每一条。装载是整目录的批量操作，由队列
跑空后的收尾统一触发（见 ``FinancialDataTask.finalize``），不在单个任务里做。

``fetch_financial_csv`` 是抓取单只股票的唯一实现，队列任务直接调用它。
"""

import logging
import os

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from django.conf import settings

from global_config.data_fetch import AkshareFetcher

logger = logging.getLogger(__name__)


def select_pending_stock_codes(mode='incremental'):
    """按模式挑出这次要抓的股票代码。

    incremental 跳过已落盘的 CSV（断点续传），refresh 强制全量重下。抽成函数是
    为了让生成任务与任何手工补数入口走同一份逻辑——两边各写一遍很容易只改一处。
    """
    from global_config.stock_info import StockInfo

    basics = StockInfo.get_all_stocks()
    stock_codes = [stock.get('code', '') for stock in basics if stock.get('code')]

    financial_data_dir = os.path.join(settings.BASE_DIR, 'data', 'financial_data')
    os.makedirs(financial_data_dir, exist_ok=True)

    downloaded_codes = {
        os.path.splitext(name)[0]
        for name in os.listdir(financial_data_dir)
        if name.endswith('.csv')
    }
    if mode == 'incremental':
        stock_codes = [code for code in stock_codes if code not in downloaded_codes]
        logger.info("已下载%d只股票的金融数据，本次需要下载%d只股票",
                    len(downloaded_codes), len(stock_codes))
    else:
        logger.info("refresh 模式：全量重下 %d 只股票的金融数据", len(stock_codes))
    return stock_codes, downloaded_codes


def fetch_financial_csv(code):
    """抓单只股票的财务数据并写 CSV，返回 (成功, 行数, 错误信息)。

    财务数据一年只有几次更新，没有增量接口，只能整份重下后覆盖同名 CSV。
    """
    financial_data_dir = os.path.join(settings.BASE_DIR, 'data', 'financial_data')
    os.makedirs(financial_data_dir, exist_ok=True)
    try:
        fetcher = AkshareFetcher()
        df = fetcher.fetch_stock_financial_data(code)
        if df.empty:
            return (False, 0, "没有获取到有效数据")

        csv_file_path = os.path.join(financial_data_dir, f"{code}.csv")
        df.to_csv(csv_file_path, index=False, encoding='utf-8')
        logger.info("成功保存股票%s的金融数据到%s，共%d条记录", code, csv_file_path, len(df))
        return (True, len(df), None)
    except Exception as e:
        logger.exception("处理股票%s的金融数据失败", code)
        return (False, 0, str(e))


class FinancialDataGenerateView(APIView):
    """生成财务数据更新任务（入队，不执行）。

    POST ``/api/stocks/update/financial_data/generate``
      - 默认 incremental：只给本地还没有 CSV 的股票生成任务（断点续传）
      - ``mode=refresh``：全部股票重新生成，用于财报季刷新
      - ``dry_run=1``：只预览将生成的条数

    抓取只写 CSV，装载要等队列跑空后统一做。
    """

    def post(self, request):
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import FinancialDataTask, QtasksOrm

        data = getattr(request, "data", None) or {}
        mode = str(request.query_params.get("mode") or data.get("mode") or "incremental").strip().lower()
        if mode not in ("incremental", "refresh"):
            mode = "incremental"
        dry_run = str(
            request.query_params.get("dry_run") or data.get("dry_run") or ""
        ).lower() in ("1", "true", "yes")

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            conn = get_conn()
            result = FinancialDataTask(orm).generate(
                FinancialDataTask.taskID(),
                "更新财务数据",
                params={"mode": mode},
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )
            generated = int(result.get("generated", 0))
            label = "强制刷新" if mode == "refresh" else "增量"
            if not generated and result.get("nothing_pending"):
                message = "所有股票的财务数据都已下载，无需增量更新；如需强制刷新请用 mode=refresh"
            elif dry_run:
                message = f"将生成 {generated} 个财务数据任务（{label}）"
            else:
                message = f"已生成 {generated} 个财务数据任务（{label}）"
            if result.get("skipped_duplicate"):
                message += f"，跳过重复 {result['skipped_duplicate']} 个"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "mode": mode,
                "message": message,
                **result,
            })
        except Exception as exc:
            logger.exception("生成财务数据任务失败")
            return Response(
                {"success": False, "message": f"生成失败: {exc}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)
