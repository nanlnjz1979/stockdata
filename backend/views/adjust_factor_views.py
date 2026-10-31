"""复权因子抓取（生成队列任务 -> 逐只抓取写 CSV -> 队列跑空后装载）。

路由：``/api/stocks/update/adjust_factor/generate``。

和指数日线同一套模式：接口只把任务写进 ``tasks`` 表，真正抓取由任务队列消费，
每只股票一条任务，「计划任务」页能看到每一条。装载是整目录的批量操作，由队列
跑空后的收尾统一触发（见 ``AdjustFactorTask.finalize``），不在单个任务里做。

``fetch_adjust_factor_csv`` 是抓取单只股票的唯一实现，队列任务直接调用它。
"""

from typing import Optional, Tuple

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

import logging
import os

from django.conf import settings

from global_config.data_fetch import AkshareFetcher

logger = logging.getLogger(__name__)


def fetch_adjust_factor_csv(code: str) -> Tuple[bool, int, Optional[str]]:
    """抓单只股票的前/后复权因子并写 CSV，返回 (成功, 行数, 错误信息)。

    队列任务与任何手工补数入口都走这一段，避免抓取口径分叉。
    """
    adjust_factor_dir = os.path.join(settings.BASE_DIR, 'data', 'adjust_factors')
    os.makedirs(adjust_factor_dir, exist_ok=True)
    try:
        fetcher = AkshareFetcher()
        qfq_df = fetcher.fetch_stock_adjust_factor(code, adjust="qfq-factor")
        hfq_df = fetcher.fetch_stock_adjust_factor(code, adjust="hfq-factor")

        if not qfq_df.empty and not hfq_df.empty:
            if '日期' in qfq_df.columns:
                qfq_df = qfq_df[['日期', '复权因子']].rename(
                    columns={'日期': 'date', '复权因子': 'qfq_factor'})
            if '日期' in hfq_df.columns:
                hfq_df = hfq_df[['日期', '复权因子']].rename(
                    columns={'日期': 'date', '复权因子': 'hfq_factor'})

            merged_df = qfq_df.merge(hfq_df, on='date', how='inner')
            if not merged_df.empty:
                merged_df['code'] = code
                merged_df = merged_df.rename(columns={'hfq_factor': 'hfq', 'qfq_factor': 'qfq'})
                merged_df = merged_df[['code', 'date', 'hfq', 'qfq']]
                csv_file_path = os.path.join(adjust_factor_dir, f"{code}.csv")
                merged_df.to_csv(csv_file_path, index=False, encoding='utf-8')
                logger.info("成功保存股票%s的复权因子数据到文件: %s，共%d条记录",
                            code, csv_file_path, len(merged_df))
                return (True, len(merged_df), None)
        return (False, 0, "没有获取到有效数据")
    except Exception as e:
        logger.exception("处理股票%s的复权因子数据失败", code)
        return (False, 0, str(e))


class AdjustFactorGenerateView(APIView):
    """生成复权因子刷新任务（入队，不执行）。

    POST ``/api/stocks/update/adjust_factor/generate``
      - 默认按手工触发处理：无视「周六/过期」限制，全量生成
      - ``force=0``：改按定时计划的口径，非周六且因子未过期时返回 0 个
      - ``dry_run=1``：只预览将生成的条数
      - ``codes=688111,688001``：只补指定代码；缺省时仍全量生成

    抓取只写 CSV，装载要等队列跑空后统一做，所以界面上看到「队列执行完成」
    之后数据才真正进 ClickHouse。
    """

    def post(self, request):
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import AdjustFactorTask, QtasksOrm

        data = getattr(request, "data", None) or {}
        raw_force = str(request.query_params.get("force") or data.get("force") or "").strip()
        dry_run = str(
            request.query_params.get("dry_run") or data.get("dry_run") or ""
        ).lower() in ("1", "true", "yes")
        raw_codes = request.query_params.get("codes") or data.get("codes")
        if isinstance(raw_codes, str):
            codes = [code.strip() for code in raw_codes.split(',') if code.strip()]
        elif isinstance(raw_codes, (list, tuple, set)):
            codes = [str(code).strip() for code in raw_codes if str(code).strip()]
        elif raw_codes is None:
            codes = []
        else:
            codes = [str(raw_codes).strip()]
        # 缺省视为手工触发；只有显式 force=0 才退回「周六/过期」的定时口径
        force = raw_force.lower() not in ("0", "false", "no")
        params = {"force": True} if force else {}
        if codes:
            params["codes"] = list(dict.fromkeys(codes))

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            conn = get_conn()
            result = AdjustFactorTask(orm).generate(
                AdjustFactorTask.taskID(),
                "刷新复权因子",
                params=params,
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )
            generated = int(result.get("generated", 0))
            if result.get("skipped_reason"):
                message = f"未生成任务：{result['skipped_reason']}（需要立即刷新请带 force=1）"
            elif dry_run:
                message = f"将生成 {generated} 个复权因子任务"
            else:
                message = f"已生成 {generated} 个复权因子任务"
            if result.get("skipped_duplicate"):
                message += f"，跳过重复 {result['skipped_duplicate']} 个"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "message": message,
                **result,
            })
        except Exception as exc:
            logger.exception("生成复权因子任务失败")
            return Response(
                {"success": False, "message": f"生成失败: {exc}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)
