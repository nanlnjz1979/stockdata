"""金融（财务）数据更新接口（抓取 -> CSV -> 可选自动装载）。

路由：``/api/stocks/update/financial_data/{start,status,pause,resume}``。
支持 incremental（跳过已下载）/refresh（全量重下）两种模式。

``start`` 只做参数校验与占用检查，随即起一个后台线程执行抓取并立即返回；
真正的抓取进度写入模块级 ``financial_update_status``，由 ``status`` 读取。
"""

from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status
import logging
import traceback
from datetime import datetime
import os
import threading
from django.conf import settings
from global_config.data_fetch import AkshareFetcher

logger = logging.getLogger(__name__)

# 进程内共享的更新进度；读写需持有 financial_status_lock
financial_update_status = {
    "running": False,
    "paused": False,
    "total_count": 0,
    "updated_count": 0,
    "status": "idle",
    "last_update_time": datetime.now().isoformat(),
    "current_code": "-",
    "message": "",
}
# 保护 financial_update_status 与后台线程句柄的跨线程读写
financial_status_lock = threading.Lock()
# 当前正在跑的后台抓取线程（用于「已有更新在进行中」判断）
financial_thread = None


def _run_financial_update(stock_codes, auto_load):
    """后台线程主体：并行抓取财务数据落 CSV，全部完成后（可选）触发装载。

    进度写入 financial_update_status；异常不抛出，结束时复位状态。
    暂停通过状态字典的 paused 标志生效（process_stock 内自旋等待）。
    """
    import concurrent.futures
    import time

    # 创建保存金融数据的目录
    financial_data_dir = os.path.join(settings.BASE_DIR, 'data', 'financial_data')
    os.makedirs(financial_data_dir, exist_ok=True)

    def process_stock(code):
        """
        处理单个股票的金融数据
        返回处理结果：(成功标志, 记录数, 错误信息)
        """
        try:
            # 检查是否暂停，如果暂停则等待恢复
            while True:
                with financial_status_lock:
                    should_wait = (
                        financial_update_status.get("paused")
                        and financial_update_status.get("running")
                    )
                if not should_wait:
                    break
                time.sleep(0.5)

            # 更新当前处理的股票代码
            with financial_status_lock:
                financial_update_status["current_code"] = code

            logger.info(f"线程开始处理股票{code}的金融数据")

            # 每个线程创建自己的AkshareFetcher实例
            fetcher = AkshareFetcher()

            # 调用fetch_stock_financial_data方法获取并处理金融数据
            df = fetcher.fetch_stock_financial_data(code)

            if not df.empty:
                # 保存处理后的数据到文件，文件名就是股票代码
                csv_file_path = os.path.join(financial_data_dir, f"{code}.csv")
                df.to_csv(csv_file_path, index=False, encoding='utf-8')
                logger.info(f"线程成功处理并保存股票{code}的金融数据到{csv_file_path}，共{len(df)}条记录")
                # 更新已处理股票数量
                with financial_status_lock:
                    financial_update_status["updated_count"] += 1
                return (True, len(df), None)
            # 即使没有获取到数据，也更新已处理股票数量
            with financial_status_lock:
                financial_update_status["updated_count"] += 1
            return (False, 0, "没有获取到有效数据")
        except Exception as e:
            error_msg = f"处理股票{code}的金融数据失败: {str(e)}"
            logger.error(error_msg)
            traceback.print_exc()
            # 即使处理失败，也更新已处理股票数量
            with financial_status_lock:
                financial_update_status["updated_count"] += 1
            return (False, 0, error_msg)

    start_time = datetime.now()
    # 统计结果
    successful_stocks = 0
    total_processed_records = 0
    errors = []

    try:
        # 使用线程池并行处理股票
        thread_count = min(5, len(stock_codes))  # 限制线程数量，避免API限制
        logger.info(f"使用{thread_count}个线程并行处理{len(stock_codes)}只股票")

        with concurrent.futures.ThreadPoolExecutor(max_workers=thread_count) as executor:
            future_to_code = {executor.submit(process_stock, code): code for code in stock_codes}

            # 获取结果
            for future in concurrent.futures.as_completed(future_to_code):
                code = future_to_code[future]
                try:
                    success, record_count, error = future.result()
                    if success:
                        successful_stocks += 1
                        total_processed_records += record_count
                    elif error:
                        errors.append(f"股票{code}: {error}")
                except Exception as e:
                    error_msg = f"获取股票{code}的处理结果时发生错误: {str(e)}"
                    logger.error(error_msg)
                    errors.append(error_msg)

        # 计算耗时
        end_time = datetime.now()
        time_cost = (end_time - start_time).total_seconds()
        message = (
            f"更新完成：处理{len(stock_codes)}只股票，成功{successful_stocks}只，"
            f"保存{total_processed_records}条记录，耗时{time_cost:.2f}秒"
        )
        with financial_status_lock:
            financial_update_status.update({
                "running": False,
                "paused": False,
                "total_count": len(stock_codes),
                "updated_count": len(stock_codes),
                "status": "completed",
                "last_update_time": end_time.isoformat(),
                "current_code": "-",
                "message": message,
            })

        logger.info(f"金融数据更新完成，共处理{len(stock_codes)}只股票，成功{successful_stocks}只，保存{total_processed_records}条记录，耗时{time_cost:.2f}秒")

        # 抓取只写 CSV，装载后才进 ClickHouse。
        if auto_load and successful_stocks > 0:
            from views.restore_backup import trigger_load_after_download
            response_data = {
                "total_stocks": len(stock_codes),
                "successful_stocks": successful_stocks,
                "total_records": total_processed_records,
            }
            trigger_load_after_download(
                response_data, 'data/financial_data', 'data/financial_data', 'stock_fin'
            )
            if response_data.get('load_message'):
                with financial_status_lock:
                    financial_update_status["message"] = (
                        message + "；" + response_data['load_message']
                    )
    except Exception as e:
        with financial_status_lock:
            financial_update_status.update({
                "running": False,
                "paused": False,
                "status": "failed",
                "last_update_time": datetime.now().isoformat(),
                "current_code": "-",
                "message": f"更新失败: {str(e)}",
            })
        logger.error(f"更新金融数据失败: {str(e)}")
        logger.error(traceback.format_exc())


class FinancialDataUpdateView(APIView):
    """
    金融数据更新API视图
    调用方式: POST /api/stocks/update/financial_data/start
    请求体（可选）: {"mode": "incremental" | "refresh"}
      - incremental（默认）：只下载本地还没有的股票，用于断点续传
      - refresh：重新下载全部股票，用于财务数据定期刷新
    功能: 更新股票的金融数据到CSV文件

    抓取在后台线程执行，本接口校验参数后立即返回；进度查 /status。
    """

    def post(self, request):
        global financial_thread
        try:
            # 解析刷新模式。财务数据每季度都会出新一期，若只按「文件已存在就跳过」，
            # 首次下载完成后再也不会更新，回测会一直用陈旧报表。
            mode = str((request.data or {}).get('mode') or 'incremental').strip().lower()
            if mode not in ('incremental', 'refresh'):
                mode = 'incremental'
            logger.info(f"金融数据更新模式: {mode}")

            # 默认抓取完自动装载；传 auto_load=false 可只下载不装载。
            auto_load = str((request.data or {}).get('auto_load', 'true')).strip().lower() \
                not in ('false', '0', 'no')

            dry_run = str((request.data or {}).get('dry_run', request.GET.get('dry_run', ''))).strip().lower() \
                in ('1', 'true', 'yes')

            # 已在运行则直接返回，不重复起线程
            with financial_status_lock:
                if financial_update_status.get("running"):
                    return Response({
                        "success": True,
                        "started": False,
                        "already_running": True,
                        "message": "已有更新在进行中",
                    })

            from global_config.stock_info import StockInfo

            basics = StockInfo.get_all_stocks()    #基础股票代码库

            # 从股票基础信息中提取股票代码列表
            stock_codes = [stock.get('code', '') for stock in basics if stock.get('code')]

            # 创建保存金融数据的目录
            financial_data_dir = os.path.join(settings.BASE_DIR, 'data', 'financial_data')
            os.makedirs(financial_data_dir, exist_ok=True)

            # 检查已下载的文件
            existing_files = os.listdir(financial_data_dir)
            downloaded_codes = set()
            for file_name in existing_files:
                if file_name.endswith('.csv'):
                    # 提取股票代码（去掉.csv扩展名）
                    code = os.path.splitext(file_name)[0]
                    downloaded_codes.add(code)

            # 只有增量模式才过滤掉已下载的股票；refresh 模式强制全量重下。
            if mode == 'incremental':
                stock_codes = [code for code in stock_codes if code not in downloaded_codes]
                logger.info(f"已下载{len(downloaded_codes)}只股票的金融数据，本次需要下载{len(stock_codes)}只股票")
            else:
                logger.info(f"refresh 模式：全量重下 {len(stock_codes)} 只股票的金融数据")

            # dry_run：只预览将处理的股票数量，不实际下载
            if dry_run:
                return Response({
                    "success": True,
                    "dry_run": True,
                    "mode": mode,
                    "generated": len(stock_codes),
                    "total_stocks": len(stock_codes),
                    "already_downloaded": len(downloaded_codes),
                    "message": f"将更新 {len(stock_codes)} 只股票的金融数据（模式：{'强制刷新' if mode == 'refresh' else '增量'}）",
                })

            # 如果没有需要下载的股票，直接返回
            if not stock_codes:
                return Response({
                    "success": True,
                    "started": False,
                    "message": "所有股票的金融数据已下载完成，无需增量更新；如需强制刷新请使用 mode=refresh",
                    "mode": mode,
                    "total_stocks": 0,
                    "successful_stocks": 0,
                    "total_records": 0,
                    "time_cost": 0
                })

            # 校验与起线程之间再查一次 running，避免并发双击起两个线程
            with financial_status_lock:
                if financial_update_status.get("running"):
                    return Response({
                        "success": True,
                        "started": False,
                        "already_running": True,
                        "message": "已有更新在进行中",
                    })
                financial_update_status.update({
                    "running": True,
                    "paused": False,
                    "total_count": len(stock_codes),
                    "updated_count": 0,
                    "status": "running",
                    "last_update_time": datetime.now().isoformat(),
                    "current_code": "-",
                    "message": "已启动",
                })

            financial_thread = threading.Thread(
                target=_run_financial_update,
                args=(stock_codes, auto_load),
                name="financial-data-update",
                daemon=True,
            )
            financial_thread.start()

            return Response({
                "success": True,
                "started": True,
                "message": "已启动",
                "mode": mode,
                "total_stocks": len(stock_codes),
            })

        except Exception as e:
            # 更新全局状态为失败
            with financial_status_lock:
                financial_update_status.update({
                    "running": False,
                    "paused": False,
                    "total_count": 0,
                    "updated_count": 0,
                    "status": "failed",
                    "last_update_time": datetime.now().isoformat(),
                    "current_code": "-",
                    "message": f"更新失败: {str(e)}",
                })

            logger.error(f"更新金融数据失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"更新金融数据失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class FinancialDataStatusView(APIView):
    """
    获取金融数据更新状态API视图
    调用方式: GET /api/stocks/update/financial_data/status
    功能: 获取金融数据更新的状态信息
    """

    def get(self, request):
        try:
            # 返回真实的全局状态（与写入点共用同一把锁）
            with financial_status_lock:
                data = {
                    "running": financial_update_status["running"],
                    "paused": financial_update_status["paused"],
                    "total_count": financial_update_status["total_count"],
                    "updated_count": financial_update_status["updated_count"],
                    "status": financial_update_status["status"],
                    "last_update_time": financial_update_status["last_update_time"],
                    "current_code": financial_update_status["current_code"],
                    "message": financial_update_status.get("message", ""),
                }
            return Response({"success": True, "data": data})

        except Exception as e:
            logger.error(f"获取金融数据更新状态失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"获取金融数据更新状态失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class FinancialDataPauseView(APIView):
    """
    暂停金融数据更新API视图
    调用方式: POST /api/stocks/update/financial_data/pause
    功能: 暂停金融数据更新任务
    """

    def post(self, request):
        try:
            with financial_status_lock:
                financial_update_status["paused"] = True
                financial_update_status["status"] = "paused"
            logger.info("暂停金融数据更新")
            return Response({
                "success": True,
                "message": "金融数据更新已暂停",
                "paused": True
            })
        except Exception as e:
            logger.error(f"暂停金融数据更新失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"暂停金融数据更新失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class FinancialDataResumeView(APIView):
    """
    恢复金融数据更新API视图
    调用方式: POST /api/stocks/update/financial_data/resume
    功能: 恢复金融数据更新任务
    """

    def post(self, request):
        try:
            with financial_status_lock:
                financial_update_status["paused"] = False
                if financial_update_status.get("running"):
                    financial_update_status["status"] = "running"
            logger.info("恢复金融数据更新")
            return Response({
                "success": True,
                "message": "金融数据更新已恢复",
                "paused": False
            })
        except Exception as e:
            logger.error(f"恢复金融数据更新失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"恢复金融数据更新失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
