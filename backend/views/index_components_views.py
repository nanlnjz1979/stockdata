"""指数成份更新接口（akshare 抓取 -> CSV/快照 -> 可选自动装载）。

路由：``/api/stocks/update/index_components/{start,status,pause,resume,all}``。
mode=snapshot 时只抓因子研究支持的指数并追加成分快照，不写 CSV、不自动装载。

``start`` 只做参数校验与占用检查，随即起一个后台线程执行抓取并立即返回；
真正的抓取进度写入模块级 ``index_components_update_status``，由 ``status`` 读取。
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
from global_config.data_fetch import AkshareFetcher, DataFetchError

logger = logging.getLogger(__name__)

# 进程内共享的更新进度；读写需持有 index_components_status_lock
index_components_update_status = {
    "running": False,
    "paused": False,
    "total_count": 0,
    "updated_count": 0,
    "status": "idle",
    "last_update_time": datetime.now().isoformat(),
    "current_index": "-",
    "message": "",
}
# 保护 index_components_update_status 与后台线程句柄的跨线程读写
index_components_status_lock = threading.Lock()
# 当前正在跑的后台抓取线程（用于「已有更新在进行中」判断）
index_components_thread = None


def _run_index_components_update(indices_to_update, mode, snapshot_only, auto_load, start_time):
    """后台线程主体：并行抓取指数成份，落 CSV 并写成分快照。

    进度写入 index_components_update_status；异常不抛出，结束时复位状态。
    暂停通过状态字典的 paused 标志生效（process_index 内自旋等待）。
    """
    import concurrent.futures

    # 创建保存指数成份数据的目录
    index_components_dir = os.path.join(settings.BASE_DIR, 'data', 'index_components')
    os.makedirs(index_components_dir, exist_ok=True)

    # 统计结果和线程锁
    successful_indices = 0
    errors = []
    lock = threading.Lock()

    # 定义处理单个指数的函数
    def process_index(index_info):
        nonlocal successful_indices
        index_code = index_info["code"]
        index_name = index_info["name"]

        try:
            # 检查是否暂停，如果暂停则等待恢复
            import time
            while True:
                with index_components_status_lock:
                    should_wait = (
                        index_components_update_status.get("paused")
                        and index_components_update_status.get("running")
                    )
                if not should_wait:
                    break
                time.sleep(0.5)

            # 增量模式跳过已存在的 CSV（断点续传）；refresh 模式重新抓取。
            csv_file_path = os.path.join(index_components_dir, f"{index_code}.csv")
            if mode == 'incremental' and os.path.exists(csv_file_path):
                logger.info(f"指数{index_code}({index_name})的成份股数据已存在，跳过处理")
                with lock:
                    index_components_update_status["updated_count"] += 1
                    successful_indices += 1
                return True

            logger.info(f"开始处理指数{index_code}({index_name})的成份股数据")

            # 更新当前处理的指数代码（非线程安全，但不影响功能）
            with index_components_status_lock:
                index_components_update_status["current_index"] = index_code

            # 创建本地fetcher实例，避免线程间共享
            local_fetcher = AkshareFetcher()
            # 调用fetch_index_stock_cons方法获取并处理指数成份股数据
            index_stocks = local_fetcher.fetch_index_stock_cons(symbol=index_code)

            if index_stocks:
                from db.db_pool import get_conn, put_conn
                from stocks.index_constituent_snapshots import (
                    SUPPORTED_INDEX_CODES,
                    build_snapshot_rows,
                    insert_snapshot,
                )
                # 保存处理后的数据到文件，文件名就是指数代码
                import pandas as pd
                df = pd.DataFrame(index_stocks)
                # 添加指数代码和名称列
                df['index_code'] = index_code
                df['index_name'] = index_name
                csv_file_path = os.path.join(index_components_dir, f"{index_code}.csv")
                if not snapshot_only:
                    df.to_csv(csv_file_path, index=False, encoding='utf-8')
                # 旧指数清单里含非 A 股指数；只有 6 位数字的大陆指数快照才进入
                # 因子研究股票池。
                if index_code in SUPPORTED_INDEX_CODES:
                    snapshot_rows = build_snapshot_rows(
                        index_code, index_name, index_stocks,
                        snapshot_date=start_time.date(), captured_at=start_time,
                    )
                    snapshot_conn = get_conn()
                    try:
                        insert_snapshot(snapshot_conn, snapshot_rows)
                    finally:
                        put_conn(snapshot_conn)
                logger.info(
                    "成功处理指数%s(%s)成份股，共%d条记录，snapshot_only=%s",
                    index_code, index_name, len(df), snapshot_only,
                )
                with lock:
                    successful_indices += 1
            else:
                logger.warning(f"未获取到指数{index_code}的有效成份股数据")

            with lock:
                index_components_update_status["updated_count"] += 1
            return True
        except Exception as e:
            error_msg = f"处理指数{index_code}的成份股数据失败: {str(e)}"
            logger.error(error_msg)
            traceback.print_exc()
            with lock:
                errors.append(error_msg)
                index_components_update_status["updated_count"] += 1
            return False

    try:
        # 使用ThreadPoolExecutor进行多线程处理，默认5个线程
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            # 提交所有任务
            futures = [executor.submit(process_index, index_info) for index_info in indices_to_update]
            # 等待所有任务完成
            concurrent.futures.wait(futures)

        # 计算耗时
        end_time = datetime.now()
        time_cost = (end_time - start_time).total_seconds()
        message = (
            f"更新完成：处理{len(indices_to_update)}个指数，"
            f"成功{successful_indices}个，耗时{time_cost:.2f}秒"
        )

        with index_components_status_lock:
            index_components_update_status.update({
                "running": False,
                "paused": False,
                "total_count": len(indices_to_update),
                "updated_count": len(indices_to_update),
                "status": "completed",
                "last_update_time": end_time.isoformat(),
                "current_index": "-",
                "message": message,
            })

        logger.info(f"指数成份更新完成，共处理{len(indices_to_update)}个指数，成功{successful_indices}个，耗时{time_cost:.2f}秒")

        # 抓取只写 CSV，装载后才进 ClickHouse。
        if auto_load and successful_indices > 0:
            from views.restore_backup import trigger_load_after_download
            response_data = {
                "total_indices": len(indices_to_update),
                "successful_indices": successful_indices,
            }
            trigger_load_after_download(
                response_data, 'data/index_components', 'data/index_components', 'stock_index'
            )
            if response_data.get('load_message'):
                with index_components_status_lock:
                    index_components_update_status["message"] = (
                        message + "；" + response_data['load_message']
                    )
    except Exception as e:
        with index_components_status_lock:
            index_components_update_status.update({
                "running": False,
                "paused": False,
                "status": "failed",
                "last_update_time": datetime.now().isoformat(),
                "current_index": "-",
                "message": f"更新失败: {str(e)}",
            })
        logger.error(f"更新指数成份失败: {str(e)}")
        logger.error(traceback.format_exc())


class IndexComponentsUpdateView(APIView):
    """
    指数成份更新API视图
    调用方式: POST /api/stocks/update/index_components/start
    请求体（可选）: {"mode": "incremental" | "refresh" | "snapshot"}
      - incremental（默认）：跳过本地已有 CSV 的指数，用于断点续传
      - refresh：重新抓取全部指数成份，用于指数定期调样后的刷新
      - snapshot：只抓因子研究支持的指数，并只追加成分快照
    功能: 更新指数的成份股数据

    抓取在后台线程执行，本接口校验参数后立即返回；进度查 /status。
    """

    def post(self, request):
        global index_components_thread
        try:
            # 指数成份会随定期调样变化，若永远「文件已存在就跳过」，
            # 首次抓取后再不更新，成分股会长期停留在旧快照。
            mode = str((request.data or {}).get('mode') or 'incremental').strip().lower()
            if mode not in ('incremental', 'refresh', 'snapshot'):
                mode = 'incremental'
            logger.info(f"指数成份更新模式: {mode}")
            snapshot_only = mode == 'snapshot'

            # 默认抓取完自动装载；传 auto_load=false 可只下载不装载。
            auto_load = not snapshot_only and str((request.data or {}).get('auto_load', 'true')).strip().lower() \
                not in ('false', '0', 'no')

            # 已在运行则直接返回，不重复起线程
            with index_components_status_lock:
                if index_components_update_status.get("running"):
                    return Response({
                        "success": True,
                        "started": False,
                        "already_running": True,
                        "message": "已有更新在进行中",
                    })

            # 获取所有指数列表
            fetcher = AkshareFetcher()
            all_indices = fetcher.get_all_indices()
            if not all_indices:
                raise DataFetchError("无法获取指数列表，请检查 AkShare 数据源或网络连接")

            # 使用所有指数，保留代码和名称信息
            indices_to_update = all_indices
            if snapshot_only:
                from stocks.index_constituent_snapshots import select_snapshot_indices
                indices_to_update = select_snapshot_indices(all_indices)

            start_time = datetime.now()

            # 校验与起线程之间再查一次 running，避免并发双击起两个线程
            with index_components_status_lock:
                if index_components_update_status.get("running"):
                    return Response({
                        "success": True,
                        "started": False,
                        "already_running": True,
                        "message": "已有更新在进行中",
                    })
                index_components_update_status.update({
                    "running": True,
                    "paused": False,
                    "total_count": len(indices_to_update),
                    "updated_count": 0,
                    "status": "running",
                    "last_update_time": start_time.isoformat(),
                    "current_index": "-",
                    "message": "已启动",
                })

            index_components_thread = threading.Thread(
                target=_run_index_components_update,
                args=(indices_to_update, mode, snapshot_only, auto_load, start_time),
                name="index-components-update",
                daemon=True,
            )
            index_components_thread.start()

            return Response({
                "success": True,
                "started": True,
                "message": "已启动",
                "mode": mode,
                "total_indices": len(indices_to_update),
            })

        except Exception as e:
            # 更新全局状态为失败
            with index_components_status_lock:
                index_components_update_status.update({
                    "running": False,
                    "paused": False,
                    "total_count": 0,
                    "updated_count": 0,
                    "status": "failed",
                    "last_update_time": datetime.now().isoformat(),
                    "current_index": "-",
                    "message": f"更新失败: {str(e)}",
                })

            logger.error(f"更新指数成份失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"更新指数成份失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class IndexComponentsStatusView(APIView):
    """
    获取指数成份更新状态API视图
    调用方式: GET /api/stocks/update/index_components/status
    功能: 获取指数成份更新的状态信息
    """

    def get(self, request):
        try:
            # 返回真实的全局状态（与写入点共用同一把锁）
            with index_components_status_lock:
                data = {
                    "running": index_components_update_status["running"],
                    "paused": index_components_update_status["paused"],
                    "total_count": index_components_update_status["total_count"],
                    "updated_count": index_components_update_status["updated_count"],
                    "status": index_components_update_status["status"],
                    "last_update_time": index_components_update_status["last_update_time"],
                    "current_index": index_components_update_status["current_index"],
                    "message": index_components_update_status.get("message", ""),
                }
            return Response({"success": True, "data": data})

        except Exception as e:
            logger.error(f"获取指数成份更新状态失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"获取指数成份更新状态失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class IndexComponentsPauseView(APIView):
    """
    暂停指数成份更新API视图
    调用方式: POST /api/stocks/update/index_components/pause
    功能: 暂停指数成份更新任务
    """

    def post(self, request):
        try:
            with index_components_status_lock:
                index_components_update_status["paused"] = True
                index_components_update_status["status"] = "paused"
            logger.info("暂停指数成份更新")
            return Response({
                "success": True,
                "message": "指数成份更新已暂停",
                "paused": True
            })
        except Exception as e:
            logger.error(f"暂停指数成份更新失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"暂停指数成份更新失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class IndexComponentsResumeView(APIView):
    """
    恢复指数成份更新API视图
    调用方式: POST /api/stocks/update/index_components/resume
    功能: 恢复指数成份更新任务
    """

    def post(self, request):
        try:
            with index_components_status_lock:
                index_components_update_status["paused"] = False
                if index_components_update_status.get("running"):
                    index_components_update_status["status"] = "running"
            logger.info("恢复指数成份更新")
            return Response({
                "success": True,
                "message": "指数成份更新已恢复",
                "paused": False
            })
        except Exception as e:
            logger.error(f"恢复指数成份更新失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"恢复指数成份更新失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class GetAllIndicesView(APIView):
    """
    获取所有指数列表API视图
    调用方式: GET /api/stocks/update/index_components/all
    功能: 获取所有指数的列表
    """

    def get(self, request):
        try:
            logger.info("开始获取所有指数列表")

            # 创建AkshareFetcher实例
            fetcher = AkshareFetcher()

            # 调用get_all_indices方法获取所有指数列表
            indices = fetcher.get_all_indices()

            logger.info(f"成功获取所有指数列表，共{len(indices)}个指数")

            return Response({
                "success": True,
                "message": "获取所有指数列表成功",
                "data": indices
            })
        except Exception as e:
            logger.error(f"获取所有指数列表失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                "success": False,
                "message": f"获取所有指数列表失败: {str(e)}",
                "error": str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
