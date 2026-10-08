"""复权因子更新接口（抓取 -> CSV -> 可选自动装载）。

路由：``/api/stocks/update/adjust_factor/{start,status,pause,resume}``。
抓取仅落 CSV；装载后才会进 ClickHouse（默认自动装载）。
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

# 进程内共享的更新进度；读写需持有 adjust_factor_status_lock
adjust_factor_update_status = {
    "running": False,
    "paused": False,
    "total_count": 0,
    "updated_count": 0,
    "status": "idle",
    "last_update_time": datetime.now().isoformat(),
    "current_code": "-"
}
# 保护 adjust_factor_update_status 的跨线程读写
adjust_factor_status_lock = threading.Lock()

class AdjustFactorUpdateView(APIView):
    """
    复权因子更新API视图
    调用方式: POST /api/stocks/update/adjust_factor/start
    功能: 抓取复权因子并写入 backend/data/adjust_factors/{code}.csv

    注意：本接口只负责下载到暂存 CSV，不会写入 ClickHouse。复权因子过期会让
    所有前复权/后复权回测价格失真，因此抓取完成后会自动装载进 ClickHouse。

    请求体（可选）: {"auto_load": true | false}
      - true（默认）：抓取完成后自动启动装载链路
      - false：只下载到 CSV，不装载；可稍后调用
        POST /api/restore/run_pipeline/ 手工装载
    """
    
    def post(self, request):
        global adjust_factor_update_status
        try:
            # 记录开始时间
            start_time = datetime.now()
            logger.info(f"开始更新复权因子数据，开始时间: {start_time}")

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

            # dry_run：只预览将处理的股票数量，不实际下载
            if dry_run:
                return Response({
                    "success": True,
                    "dry_run": True,
                    "generated": len(stock_codes),
                    "total_stocks": len(stock_codes),
                    "message": f"将重下 {len(stock_codes)} 只股票的复权因子",
                })

            with adjust_factor_status_lock:
                adjust_factor_update_status = {
                    "running": True,
                    "paused": False,
                    "total_count": len(stock_codes),
                    "updated_count": 0,
                    "status": "running",
                    "last_update_time": start_time.isoformat(),
                    "current_code": "-"
                }
            
            # 创建保存复权因子数据的目录
            adjust_factor_dir = os.path.join(settings.BASE_DIR, 'data', 'adjust_factors')
            os.makedirs(adjust_factor_dir, exist_ok=True)
            
            status_lock = threading.Lock()

            def process_stock(code):
                """
                处理单个股票的复权因子数据
                返回处理结果：(成功标志, 记录数, 错误信息)
                """
                try:
                    # 检查是否暂停，如果暂停则等待恢复
                    import time
                    while adjust_factor_update_status.get("paused") and adjust_factor_update_status.get("running"):
                        time.sleep(0.5)
                    
                    with status_lock:
                        adjust_factor_update_status["current_code"] = code
                    logger.info(f"线程开始处理股票{code}的复权因子数据")
                    
                    # 每个线程创建自己的AkshareFetcher实例
                    fetcher = AkshareFetcher()
                    
                    # 获取前复权因子数据
                    qfq_df = fetcher.fetch_stock_adjust_factor(code, adjust="qfq-factor")
                    
                    # 获取后复权因子数据
                    hfq_df = fetcher.fetch_stock_adjust_factor(code, adjust="hfq-factor")
                    
                    if not qfq_df.empty and not hfq_df.empty:
                        # 确保列名正确并保留所需列
                        # 处理前复权因子数据
                        if '日期' in qfq_df.columns:
                            qfq_df = qfq_df[['日期', '复权因子']].rename(columns={'日期': 'date', '复权因子': 'qfq_factor'})
                        
                        # 处理后复权因子数据
                        if '日期' in hfq_df.columns:
                            hfq_df = hfq_df[['日期', '复权因子']].rename(columns={'日期': 'date', '复权因子': 'hfq_factor'})
                        
                        # 合并前复权和后复权数据
                        merged_df = qfq_df.merge(hfq_df, on='date', how='inner')
                        
                        if not merged_df.empty:
                            # 添加股票代码列
                            merged_df['code'] = code
                            
                            # 重命名列以匹配数据库表结构
                            merged_df = merged_df.rename(columns={
                                'hfq_factor': 'hfq',
                                'qfq_factor': 'qfq'
                            })
                            
                            # 调整列顺序：code, date, hfq, qfq
                            merged_df = merged_df[['code', 'date', 'hfq', 'qfq']]
                            
                            # 保存到CSV文件
                            csv_file_path = os.path.join(adjust_factor_dir, f"{code}.csv")
                            merged_df.to_csv(csv_file_path, index=False, encoding='utf-8')
                            
                            logger.info(f"线程成功保存股票{code}的复权因子数据到文件: {csv_file_path}，共{len(merged_df)}条记录")
                            with status_lock:
                                adjust_factor_update_status["updated_count"] += 1
                            return (True, len(merged_df), None)
                    with status_lock:
                        adjust_factor_update_status["updated_count"] += 1
                    return (False, 0, "没有获取到有效数据")
                except Exception as e:
                    error_msg = f"处理股票{code}的复权因子数据失败: {str(e)}"
                    logger.error(error_msg)
                    traceback.print_exc()
                    with status_lock:
                        adjust_factor_update_status["updated_count"] += 1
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
                # 提交所有任务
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
            with adjust_factor_status_lock:
                adjust_factor_update_status = {
                    "running": False,
                    "paused": False,
                    "total_count": len(stock_codes),
                    "updated_count": len(stock_codes),
                    "status": "completed",
                    "last_update_time": end_time.isoformat(),
                    "current_code": "-"
                }
            
            logger.info(f"复权因子数据更新完成，共处理{len(stock_codes)}只股票，成功{successful_stocks}只，保存{total_processed_records}条记录，耗时{time_cost:.2f}秒")
            
            # 构建响应
            response_data = {
                "success": True,
                "message": f"复权因子数据更新完成，共处理{len(stock_codes)}只股票，成功{successful_stocks}只，保存{total_processed_records}条记录",
                "total_stocks": len(stock_codes),
                "successful_stocks": successful_stocks,
                "total_records": total_processed_records,
                "time_cost": time_cost
            }

            if errors:
                response_data["errors"] = errors

            # 抓取只写 CSV，必须装载后才会进 ClickHouse；复权因子过期会让
            # 复权价格失真，所以默认自动接上装载链路。
            if auto_load and successful_stocks > 0:
                from views.restore_backup import trigger_load_after_download
                trigger_load_after_download(
                    response_data, 'data/adjust_factors', 'data/adjust_factors', 'fq_factor'
                )

            return Response(response_data)
            
        except Exception as e:
            with adjust_factor_status_lock:
                adjust_factor_update_status = {
                    "running": False,
                    "paused": False,
                    "total_count": 0,
                    "updated_count": 0,
                    "status": "failed",
                    "last_update_time": datetime.now().isoformat(),
                    "current_code": "-"
                }
            logger.error(f"更新复权因子数据失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"更新复权因子数据失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class AdjustFactorPauseView(APIView):
    """
    暂停复权因子更新API视图
    调用方式: POST /api/stocks/update/adjust_factor/pause
    功能: 暂停复权因子更新任务
    """

    def post(self, request):
        try:
            with adjust_factor_status_lock:
                adjust_factor_update_status["paused"] = True
                adjust_factor_update_status["status"] = "paused"
            logger.info("暂停复权因子更新")
            return Response({
                "success": True,
                "message": "复权因子更新已暂停",
                "paused": True
            })
        except Exception as e:
            logger.error(f"暂停复权因子更新失败: {str(e)}")
            return Response({
                "success": False,
                "message": f"暂停复权因子更新失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class AdjustFactorResumeView(APIView):
    """
    恢复复权因子更新API视图
    调用方式: POST /api/stocks/update/adjust_factor/resume
    功能: 恢复复权因子更新任务
    """

    def post(self, request):
        try:
            with adjust_factor_status_lock:
                adjust_factor_update_status["paused"] = False
                if adjust_factor_update_status.get("running"):
                    adjust_factor_update_status["status"] = "running"
            logger.info("恢复复权因子更新")
            return Response({
                "success": True,
                "message": "复权因子更新已恢复",
                "paused": False
            })
        except Exception as e:
            logger.error(f"恢复复权因子更新失败: {str(e)}")
            return Response({
                "success": False,
                "message": f"恢复复权因子更新失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class AdjustFactorStatusView(APIView):
    """
    获取复权因子更新状态API视图
    调用方式: GET /api/stocks/update/adjust_factor/status
    功能: 获取复权因子更新的状态信息
    """
    
    def get(self, request):
        try:
            return Response({
                "success": True,
                "data": {
                    "running": adjust_factor_update_status["running"],
                    "paused": adjust_factor_update_status["paused"],
                    "total_count": adjust_factor_update_status["total_count"],
                    "updated_count": adjust_factor_update_status["updated_count"],
                    "status": adjust_factor_update_status["status"],
                    "last_update_time": adjust_factor_update_status["last_update_time"],
                    "current_code": adjust_factor_update_status["current_code"]
                }
            })
            
        except Exception as e:
            logger.error(f"获取复权因子更新状态失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"获取复权因子更新状态失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
