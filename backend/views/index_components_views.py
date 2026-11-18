"""指数成份抓取（生成队列任务 -> 逐个指数抓取写 CSV -> 队列跑空后装载）。

路由：``/api/stocks/update/index_components/generate``。

和指数日线同一套模式：接口只把任务写进 ``tasks`` 表，真正抓取由任务队列消费，
每个指数一条任务，「计划任务」页能看到每一条。装载是整目录的批量操作，由队列
跑空后的收尾统一触发（见 ``IndexComponentsTask.finalize``），不在单个任务里做。

``fetch_index_components_csv`` 是抓取单个指数的唯一实现，队列任务直接调用它。
"""

import logging
import os

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from django.conf import settings

from global_config.data_fetch import AkshareFetcher

logger = logging.getLogger(__name__)

# 指数成份 CSV 的落地目录（相对 BASE_DIR）
INDEX_COMPONENTS_DIR = os.path.join('data', 'index_components')


def components_csv_path(index_code):
    """某个指数的成份 CSV 路径。"""
    return os.path.join(settings.BASE_DIR, INDEX_COMPONENTS_DIR, f"{index_code}.csv")


def fetch_index_components_csv(index_code, index_name):
    """抓单个指数的成份股并写 CSV。

    返回 ``(成功, 行数, 错误信息, 失败分类, 元数据)``；兼容历史调用方的三元组
    mock 由任务层处理。成份股是整份快照，每次重抓覆盖同名 CSV。
    """
    os.makedirs(os.path.join(settings.BASE_DIR, INDEX_COMPONENTS_DIR), exist_ok=True)
    metadata = {'retryable': True, 'counts_toward_circuit': True}
    try:
        fetcher = AkshareFetcher()
        index_stocks, failure_kind, fetch_error = (
            fetcher.fetch_index_stock_cons_with_status(symbol=index_code)
        )
        if not index_stocks:
            no_components = failure_kind == 'NO_COMPONENTS'
            metadata = {
                'retryable': not no_components,
                'counts_toward_circuit': not no_components,
            }
            error = fetch_error or f"指数 {index_code} 没有获取到有效成份股数据"
            return (False, 0, error, failure_kind or 'SOURCE_ERROR', metadata)

        import pandas as pd

        df = pd.DataFrame(index_stocks)
        # 补上指数自身信息：装载进 stock_index 时要靠这两列区分所属指数
        df['index_code'] = index_code
        df['index_name'] = index_name
        df.to_csv(components_csv_path(index_code), index=False, encoding='utf-8')
        logger.info("成功处理指数%s(%s)成份股，共%d条记录", index_code, index_name, len(df))
        return (True, len(df), None, None, metadata)
    except Exception as e:
        logger.exception("处理指数%s的成份股数据失败", index_code)
        return (False, 0, f"指数 {index_code} 成份股处理失败: {e}",
                'SOURCE_ERROR', metadata)


class IndexComponentsGenerateView(APIView):
    """生成指数成份更新任务（入队，不执行）。

    POST ``/api/stocks/update/index_components/generate``
      - 默认 incremental：跳过本地已有 CSV 的指数（断点续传）
      - ``mode=refresh``：全部指数重新生成，用于指数调样后的刷新
      - 默认按手工触发处理；``force=0`` 才退回「只在周六」的定时口径
      - ``dry_run=1``：只预览将生成的条数

    抓取只写 CSV，装载要等队列跑空后统一做。
    """

    def post(self, request):
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import IndexComponentsTask, QtasksOrm

        data = getattr(request, "data", None) or {}
        mode = str(request.query_params.get("mode") or data.get("mode") or "incremental").strip().lower()
        if mode not in ("incremental", "refresh"):
            mode = "incremental"
        dry_run = str(
            request.query_params.get("dry_run") or data.get("dry_run") or ""
        ).lower() in ("1", "true", "yes")
        # 缺省视为手工触发；只有显式 force=0 才退回「只在周六」的定时口径
        raw_force = str(request.query_params.get("force") or data.get("force") or "").strip()
        force = raw_force.lower() not in ("0", "false", "no")

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            conn = get_conn()
            result = IndexComponentsTask(orm).generate(
                IndexComponentsTask.taskID(),
                "更新指数成份",
                params={"mode": mode, "force": force},
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )
            generated = int(result.get("generated", 0))
            label = "全量重抓" if mode == "refresh" else "增量"
            if result.get("skipped_reason"):
                message = f"未生成任务：{result['skipped_reason']}（需要立即更新请带 force=1）"
            elif not generated and result.get("skipped_no_range"):
                message = "所有指数的成份数据都已下载，无需增量更新；如需重抓请用 mode=refresh"
            elif dry_run:
                message = f"将生成 {generated} 个指数成份任务（{label}）"
            else:
                message = f"已生成 {generated} 个指数成份任务（{label}）"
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
            logger.exception("生成指数成份任务失败")
            return Response(
                {"success": False, "message": f"生成失败: {exc}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)
