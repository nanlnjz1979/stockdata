"""金融（财务）数据更新接口（抓取 -> CSV -> 可选自动装载）。

路由：``/api/stocks/update/financial_data/{start,status,pause,resume}``。
支持 incremental（跳过已下载）/refresh（全量重下）两种模式。
"""

from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status
import logging
import traceback
from datetime import datetime
import os
from django.conf import settings
from global_config.data_fetch import AkshareFetcher

logger = logging.getLogger(__name__)

# 进程内共享的更新进度；多线程并发读写，未加锁
financial_update_status = {
    "running": False,
    "paused": False,
    "total_count": 0,
    "updated_count": 0,
    "status": "idle",
    "last_update_time": datetime.now().isoformat(),
    "current_code": "-"
}


class FinancialDataUpdateView(APIView):
    """
    金融数据更新API视图
    调用方式: POST /api/stocks/update/financial_data/start
    请求体（可选）: {"mode": "incremental" | "refresh"}
      - incremental（默认）：只下载本地还没有的股票，用于断点续传
      - refresh：重新下载全部股票，用于财务数据定期刷新
    功能: 更新股票的金融数据到CSV文件
    """

    def post(self, request):
        global financial_update_status
        try:
            # 记录开始时间
            start_time = datetime.now()
            logger.info(f"开始更新金融数据，开始时间: {start_time}")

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

            from global_config.stock_info import StockInfo
            import concurrent.futures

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
                    "message": "所有股票的金融数据已下载完成，无需增量更新；如需强制刷新请使用 mode=refresh",
                    "mode": mode,
                    "total_stocks": 0,
                    "successful_stocks": 0,
                    "total_records": 0,
                    "time_cost": 0
                })
            
            # 更新全局状态
            financial_update_status = {
                "running": True,
                "paused": False,
                "total_count": len(stock_codes),
                "updated_count": 0,
                "status": "running",
                "last_update_time": start_time.isoformat(),
                "current_code": "-"
            }
            
            def process_stock(code):
                """
                处理单个股票的金融数据
                返回处理结果：(成功标志, 记录数, 错误信息)
                """
                try:
                    # 检查是否暂停，如果暂停则等待恢复
                    import time
                    while financial_update_status.get("paused") and financial_update_status.get("running"):
                        time.sleep(0.5)
                    
                    # 更新当前处理的股票代码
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
                        financial_update_status["updated_count"] += 1
                        return (True, len(df), None)
                    # 即使没有获取到数据，也更新已处理股票数量
                    financial_update_status["updated_count"] += 1
                    return (False, 0, "没有获取到有效数据")
                except Exception as e:
                    error_msg = f"处理股票{code}的金融数据失败: {str(e)}"
                    logger.error(error_msg)
                    traceback.print_exc()
                    # 即使处理失败，也更新已处理股票数量
                    financial_update_status["updated_count"] += 1
                    return (False, 0, error_msg)
            
            # 使用线程池并行处理股票
            thread_count = min(5, len(stock_codes))  # 限制线程数量，避免API限制
            logger.info(f"使用{thread_count}个线程并行处理{len(stock_codes)}只股票")
            
            # 统计结果
            successful_stocks = 0
            total_processed_records = 0
            errors = []
            # 创建线程池并处理股票
            with concurrent.futures.ThreadPoolExecutor(max_workers=thread_count) as executor:
                # 提交所有任务，中间间隔1秒钟
                future_to_code = {}
                for code in stock_codes:
                    future = executor.submit(process_stock, code)
                    future_to_code[future] = code
                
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
                        # 每个线程处理完一个股票后休息1秒，避免对API的过度请求
                    
            
            # 计算耗时
            end_time = datetime.now()
            time_cost = (end_time - start_time).total_seconds()
            
            # 更新全局状态为已完成
            financial_update_status = {
                "running": False,
                "paused": False,
                "total_count": len(stock_codes),
                "updated_count": len(stock_codes),
                "status": "completed",
                "last_update_time": end_time.isoformat(),
                "current_code": "-"
            }
            
            logger.info(f"金融数据更新完成，共处理{len(stock_codes)}只股票，成功{successful_stocks}只，保存{total_processed_records}条记录，耗时{time_cost:.2f}秒")
            
            # 构建响应
            response_data = {
                "success": True,
                "message": f"金融数据更新完成，共处理{len(stock_codes)}只股票，成功{successful_stocks}只，保存{total_processed_records}条记录",
                "total_stocks": len(stock_codes),
                "successful_stocks": successful_stocks,
                "total_records": total_processed_records,
                "time_cost": time_cost
            }

            if errors:
                response_data["errors"] = errors

            # 抓取只写 CSV，装载后才进 ClickHouse。
            if auto_load and successful_stocks > 0:
                from views.restore_backup import trigger_load_after_download
                trigger_load_after_download(
                    response_data, 'data/financial_data', 'data/financial_data', 'stock_fin'
                )

            return Response(response_data)
            
        except Exception as e:
            # 更新全局状态为失败
            financial_update_status = {
                "running": False,
                "paused": False,
                "total_count": 0,
                "updated_count": 0,
                "status": "failed",
                "last_update_time": datetime.now().isoformat(),
                "current_code": "-"
            }
            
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
            # 返回真实的全局状态
            return Response({
                "success": True,
                "data": {
                    "running": financial_update_status["running"],
                    "paused": financial_update_status["paused"],
                    "total_count": financial_update_status["total_count"],
                    "updated_count": financial_update_status["updated_count"],
                    "status": financial_update_status["status"],
                    "last_update_time": financial_update_status["last_update_time"],
                    "current_code": financial_update_status["current_code"]
                }
            })
            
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
            # 这里模拟暂停逻辑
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
            # 这里模拟恢复逻辑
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
