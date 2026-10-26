"""股票数据更新相关视图（状态、全量/增量任务生成、队列控制、数据状态）。

路由均挂在 ``/api/`` 下，见 stocks/urls.py。全量任务生成在后台线程内只
「生成任务入队」，真正的下载/写库由队列消费者执行。
"""

from rest_framework import status
from rest_framework.views import APIView
from rest_framework.response import Response
from django.utils import timezone
import logging

# StockBasic / StockFinance 的 ViewSet 与 serializer 已移除（2026-10-05）：
# 这两个模型对应 SQLite 表，而真实行情数据在 ClickHouse，表始终为空；
# 全仓无任何调用方（前端与 QWeSDK 均未引用 stocks/basic、stocks/finance）。
# 保留会让人误以为有可用的股票基础数据接口。


# 按时间范围查询历史K线（数据在 ClickHouse）


import threading
import time

logger = logging.getLogger(__name__)

# 导入队列更新相关功能
from stocks.tasks.QueueUpdateTask import get_queue_ctrl, get_queue_performance, reconcile_queue_state, request_queue_stop

# 全量任务生成线程的进程内状态；worker 线程写、视图读，读写需持有 _update_ctrl_lock
_update_ctrl = {
    'thread': None,
    'stop_event': threading.Event(),
    'state': {
        'running': False,
        'paused': False,
        'stopped': False,
        'updated_count': 0,
        'total_codes': 0,
        'current_code': None,
        'started_at': None,
        'ended_at': None,
    }
}
# 保护 _update_ctrl 的跨线程读写。仅在读写状态字典/线程句柄时持锁，
# 网络请求、任务生成与 sleep 等耗时操作一律放在锁外，避免长时间占锁。
_update_ctrl_lock = threading.Lock()

def _start_full_update_thread():
    """启动「生成全量更新任务」后台线程。

    只入队任务、不下载；已有同类任务待处理/处理中时直接返回，避免重复生成。
    """
    with _update_ctrl_lock:
        already_running = bool(_update_ctrl['thread'] and _update_ctrl['state']['running'])
    if already_running:
        return {
            'started': False,
            'already_running': True,
            'message': '全量任务正在生成中，请不要重复点击',
        }

    from stocks.tasks import DownloadDailyTask, QtasksOrm

    try:
        orm = QtasksOrm.get_instance()
        pending_full_count = orm.count_tasks(
            status="待处理",
            task_type=DownloadDailyTask.taskID(),
        )
        processing_full_count = orm.count_tasks(
            status="处理中",
            task_type=DownloadDailyTask.taskID(),
        )
    except Exception as e:
        logger.error("检查已有全量更新任务失败: %s", e)
        pending_full_count = 0
        processing_full_count = 0

    existing_full_count = pending_full_count + processing_full_count
    if existing_full_count > 0:
        logger.info(
            "[全量任务生成] 已有任务待处理或处理中，跳过重复生成 pending=%d processing=%d",
            pending_full_count,
            processing_full_count,
        )
        return {
            'started': False,
            'already_exists': True,
            'message': f'已有 {existing_full_count} 个全量更新任务待处理/处理中，无需重复生成',
            'pending_count': pending_full_count,
            'processing_count': processing_full_count,
            'total_codes': existing_full_count,
        }

    with _update_ctrl_lock:
        _update_ctrl['stop_event'].clear()
        _update_ctrl['state'].update({
            'running': True,
            'paused': False,
            'stopped': False,
            'updated_count': 0,
            'total_codes': 0,
            'current_code': None,
            'started_at': timezone.now(),
            'ended_at': None,
        })
    
    def worker():
        try:
           
            from global_config.stock_info import StockInfo

            basics = StockInfo.get_all_stocks()    #基础股票代码库
            with _update_ctrl_lock:
                _update_ctrl['state']['total_codes'] = len(basics)
            logger.info("[全量任务生成] 开始生成 code_count=%d", len(basics))

            orm = QtasksOrm.get_instance()
            task = DownloadDailyTask(orm)
            for item in basics:     #基础库中的一条记录
                # 检查是否需要停止
                if _update_ctrl['stop_event'].is_set():
                    break

                # 检查是否暂停（只在读取标志时持锁，sleep 放在锁外）
                while True:
                    with _update_ctrl_lock:
                        paused = _update_ctrl['state']['paused']
                    if not paused:
                        break
                    if _update_ctrl['stop_event'].is_set():
                        break
                    time.sleep(0.2)
                if _update_ctrl['stop_event'].is_set():
                    break
                
                code = item.get('code')     #股票代码
                if not code:
                    continue
                
                market = item.get('market') #市场上海，深圳，北京
                listing_date = item.get('listing_date')#上市时间
                if not listing_date:
                    start_date = '19841118'             #如果上市时间没有，则默认是19841118，中国最早股票上市日期
                else:
                    try:
                        if hasattr(listing_date, 'strftime'):
                            start_date = listing_date.strftime("%Y%m%d")
                        else:
                            s = str(listing_date)
                            start_date = s.replace('-', '')
                    except Exception:
                        start_date = '19841118'
                
                # 更新当前处理的股票代码
                with _update_ctrl_lock:
                    _update_ctrl['state']['current_code'] = code

                # 只生成任务，不执行具体下载和更新（在锁外执行）
                task.generate("Download_Full_Daily", f"Download daily data for {code}", {"code": code, "start_date": start_date, "end_date": timezone.now().strftime("%Y%m%d"), "market": market ,"adjust": "all"}, priority=0)

                # 更新状态计数
                with _update_ctrl_lock:
                    _update_ctrl['state']['updated_count'] += 1
                time.sleep(0.01)  # 避免过快生成任务
            with _update_ctrl_lock:
                generated = _update_ctrl['state']['updated_count']
                total = _update_ctrl['state']['total_codes']
            logger.info(
                "[全量任务生成] 完成 generated=%d total=%d stopped=%s",
                generated,
                total,
                _update_ctrl['stop_event'].is_set(),
            )
        except Exception as e:
            logger.exception("[全量任务生成] 失败: %s", e)
        finally:
            with _update_ctrl_lock:
                _update_ctrl['state']['running'] = False
                _update_ctrl['state']['stopped'] = _update_ctrl['stop_event'].is_set()
                _update_ctrl['state']['ended_at'] = timezone.now()
                _update_ctrl['thread'] = None
    t = threading.Thread(target=worker, daemon=True)
    with _update_ctrl_lock:
        _update_ctrl['thread'] = t
    t.start()
    return {
        'started': True,
        'message': '全量更新任务开始生成',
    }

# 队列更新 API：从任务列表取任务执行
# 从QueueUpdateTask导入队列更新视图

class UpdateStatusView(APIView):
    """GET /api/stocks/update/status —— 汇总更新状态。

    返回连接池状态、全量生成线程状态、队列控制器状态与待处理/处理中计数。
    """
    
    def get(self, request):
        
        from db.db_pool import get_conn, put_conn, get_pool_stats
        from global_config.stock_info import StockInfo
        from stocks.tasks import QtasksOrm
        from views.restore_backup import latest_load_job, pending_load_summary

        qdb_ok = False
        qdb_error = None
        stock_basic_count = 0
        conn = None

        try:
            # 使用默认连接池获取连接
            conn = get_conn()
            # ClickHouse客户端直接支持execute方法，不需要cursor
            # 执行简单查询验证连接
            conn.execute("SELECT 1")
            qdb_ok = True
            # 使用StockInfo获取股票数量
            stock_basic_count = StockInfo.get_stock_count()
        except Exception:
            logger.exception("更新状态查询数据库失败")
            qdb_error = "数据库连接失败"
        finally:
            # 确保连接被正确归还
            if conn:
                put_conn(conn)

        # 获取连接池状态
        pool_stats = get_pool_stats()

        # 控制器状态
        with _update_ctrl_lock:
            ctrl = _update_ctrl['state'].copy()

        # 队列控制器状态
        queue_ctrl = get_queue_ctrl()['state'].copy()
        try:
            orm = QtasksOrm.get_instance()
            pending_count = orm.count_tasks(status="待处理")
            processing_count = orm.count_tasks(status="处理中")
        except Exception:
            pending_count = 0
            processing_count = len(queue_ctrl.get('current_codes') or [])

        if reconcile_queue_state(pending_count=pending_count, processing_count=processing_count):
            queue_ctrl = get_queue_ctrl()['state'].copy()
            try:
                pending_count = orm.count_tasks(status="待处理")
                processing_count = orm.count_tasks(status="处理中")
            except Exception:
                pending_count = 0
                processing_count = len(queue_ctrl.get('current_codes') or [])

        updated_count = queue_ctrl.get('updated_count') or 0
        dynamic_total = updated_count + pending_count + processing_count
        queue_ctrl['pending_count'] = pending_count
        queue_ctrl['processing_count'] = processing_count
        queue_ctrl['total_codes'] = max(queue_ctrl.get('total_codes') or 0, dynamic_total)
        queue_ctrl.update(get_queue_performance(
            pending_count=pending_count,
            processing_count=processing_count,
        ))
        if not queue_ctrl.get('running') and queue_ctrl.get('stopped') and pending_count > 0:
            queue_ctrl['message'] = f'队列已停止，剩余 {pending_count} 个待处理，点击启动可继续'
        elif not queue_ctrl.get('running') and pending_count == 0 and (queue_ctrl.get('updated_count') or 0) > 0:
            queue_ctrl['message'] = '队列执行完成'

        return Response({
            'stock_basic_count': stock_basic_count,
            'controller': ctrl,
            'queue_controller': queue_ctrl,
            'load_pipeline': latest_load_job(),
            'load_pending': pending_load_summary(),
            'questdb': {
                'connected': qdb_ok,
                'error': qdb_error,
            },
            'connection_pool': pool_stats
        })

class UpdateFullView(APIView):
    """POST /api/stocks/update/full —— 生成全量日线更新任务。

    请求体可选 ``dry_run=true`` 只预览将入队的股票数量，不启动线程。
    """
    def post(self, request):
        """触发全量更新任务生成：可暂停/继续/停止（暂停/继续/停止见队列接口）。

        传 dry_run=true 时只预览将入队的股票数量，不启动后台线程。
        """
        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")
        if dry_run:
            return Response(self._preview_full())

        result = _start_full_update_thread()
        started = bool(result.get('started')) if isinstance(result, dict) else bool(result)
        with _update_ctrl_lock:
            started_at = _update_ctrl['state']['started_at']
            state_total_codes = _update_ctrl['state']['total_codes']
        return Response({
            'started': started,
            'already_running': bool(result.get('already_running')) if isinstance(result, dict) else False,
            'already_exists': bool(result.get('already_exists')) if isinstance(result, dict) else False,
            'message': result.get('message') if isinstance(result, dict) else '',
            'started_at': started_at,
            'total_codes': result.get('total_codes', state_total_codes) if isinstance(result, dict) else state_total_codes,
            'pending_count': result.get('pending_count') if isinstance(result, dict) else None,
            'processing_count': result.get('processing_count') if isinstance(result, dict) else None,
            'note': '后台执行 akshare 全量更新（日线，可暂停/继续/停止）'
        })

    def _preview_full(self):
        """只统计全量将入队的股票数量，不启动线程。"""
        from stocks.tasks import DownloadDailyTask, QtasksOrm
        try:
            orm = QtasksOrm.get_instance()
            pending = orm.count_tasks(status="待处理", task_type=DownloadDailyTask.taskID())
            processing = orm.count_tasks(status="处理中", task_type=DownloadDailyTask.taskID())
        except Exception as e:
            logger.error("检查已有全量更新任务失败: %s", e)
            pending = processing = 0

        existing = pending + processing
        if existing > 0:
            return {
                'success': True,
                'dry_run': True,
                'started': False,
                'already_exists': True,
                'message': f'已有 {existing} 个全量更新任务待处理/处理中，无需重复生成',
                'pending_count': pending,
                'processing_count': processing,
                'total_codes': existing,
            }

        with _update_ctrl_lock:
            already_running = bool(_update_ctrl['thread'] and _update_ctrl['state']['running'])
        if already_running:
            return {
                'success': True,
                'dry_run': True,
                'started': False,
                'already_running': True,
                'message': '全量任务正在生成中，请不要重复点击',
            }

        try:
            from global_config.stock_info import StockInfo
            total_codes = len(StockInfo.get_all_stocks())
        except Exception as e:
            logger.error("读取股票基础库失败: %s", e)
            total_codes = 0

        return {
            'success': True,
            'dry_run': True,
            'started': False,
            'generated': total_codes,
            'message': f'将为 {total_codes} 只股票生成全量更新任务并入队',
        }


class IncrementalTaskGenerateView(APIView):
    """POST /api/stocks/update/incremental/generate —— 生成股票增量更新任务。

    只入队不下载；``dry_run=true`` 只预览将生成/跳过的数量。
    """
    def post(self, request):
        """生成增量更新任务：只入队，不直接下载。

        传 dry_run=true 时只预览将要生成/跳过的数量，不真正入队。
        """
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import IncrementalUpdateTask, QtasksOrm

        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            before_pending = orm.count_tasks(status="待处理", task_type=IncrementalUpdateTask.taskID())
            before_processing = orm.count_tasks(status="处理中", task_type=IncrementalUpdateTask.taskID())

            conn = get_conn()
            task = IncrementalUpdateTask(orm)
            result = task.generate(
                IncrementalUpdateTask.taskID(),
                "生成股票增量更新任务",
                params={},
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )

            after_pending = orm.count_tasks(status="待处理", task_type=IncrementalUpdateTask.taskID())
            after_processing = orm.count_tasks(status="处理中", task_type=IncrementalUpdateTask.taskID())
            generated = int(result.get("generated", max(0, after_pending - before_pending)) or 0)
            message = f"将生成 {generated} 个增量更新任务" if dry_run else f"已生成 {generated} 个增量更新任务"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "message": message,
                "generated": generated,
                "skipped_no_range": result.get("skipped_no_range", 0),
                "skipped_non_trading": result.get("skipped_non_trading", 0),
                "skipped_duplicate": result.get("skipped_duplicate", 0),
                "total": result.get("total", 0),
                "pending_before": before_pending,
                "pending_after": after_pending,
                "processing_before": before_processing,
                "processing_after": after_processing,
            })
        except Exception as e:
            logger.exception("[增量任务生成] API失败: %s", e)
            return Response({
                "success": False,
                "message": "生成增量更新任务失败",
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class IndexFullGenerateView(APIView):
    """POST /api/stocks/update/index/full —— 生成指数全量日线任务。

    ``dry_run=true`` 只返回将入队的指数数量。
    """
    def post(self, request):
        """生成指数全量任务：只入队，由队列写入 index_daily。

        传 dry_run=true 时只返回将入队的指数数量，不真正入队。
        """
        from stocks.tasks import IndexDownloadTask, QtasksOrm
        from stocks.tasks.index_daily import fetch_index_catalog

        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")

        try:
            orm = QtasksOrm.get_instance()
            pending = orm.count_tasks(status="待处理", task_type=IndexDownloadTask.taskID())
            processing = orm.count_tasks(status="处理中", task_type=IndexDownloadTask.taskID())
            existing = pending + processing
            if existing > 0:
                return Response({
                    "success": True,
                    "dry_run": dry_run,
                    "started": False,
                    "already_exists": True,
                    "message": f"已有 {existing} 个指数全量任务待处理/处理中",
                    "pending_count": pending,
                    "processing_count": processing,
                })
            catalog = fetch_index_catalog()
            if dry_run:
                return Response({
                    "success": True,
                    "dry_run": True,
                    "started": False,
                    "generated": len(catalog),
                    "message": f"将生成 {len(catalog)} 个指数日线下载任务",
                })
            task = IndexDownloadTask(orm)
            for item in catalog:
                task.enqueue(item["code"], item["symbol"], item["name"])
            return Response({
                "success": True,
                "dry_run": False,
                "started": True,
                "generated": len(catalog),
                "message": f"已生成 {len(catalog)} 个指数日线下载任务",
            })
        except Exception as e:
            logger.exception("[指数全量任务生成] API失败: %s", e)
            return Response({
                "success": False,
                "message": "生成指数全量任务失败",
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class IndexIncrementalGenerateView(APIView):
    """POST /api/stocks/update/index/incremental —— 生成指数增量任务。

    只入队，由队列把新日期写入 index_daily；``dry_run=true`` 只预览。
    """
    def post(self, request):
        """生成指数增量任务：只入队，由队列把新日期写入 index_daily。

        传 dry_run=true 时只预览将生成/跳过的数量，不真正入队。
        """
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import IndexUpdateTask, QtasksOrm

        dry_run = str((request.data or {}).get("dry_run", request.GET.get("dry_run", ""))).lower() in ("1", "true", "yes")

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            conn = get_conn()
            task = IndexUpdateTask(orm)
            result = task.generate(
                IndexUpdateTask.taskID(),
                "生成指数增量更新任务",
                params={},
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )
            generated = int(result.get("generated", 0) or 0)
            message = f"将生成 {generated} 个指数增量任务" if dry_run else f"已生成 {generated} 个指数增量任务"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "message": message,
                "generated": generated,
                "skipped_no_range": result.get("skipped_no_range", 0),
                "skipped_non_trading": result.get("skipped_non_trading", 0),
                "skipped_duplicate": result.get("skipped_duplicate", 0),
                "total": result.get("total", 0),
            })
        except Exception as e:
            logger.exception("[指数增量任务生成] API失败: %s", e)
            return Response({
                "success": False,
                "message": "生成指数增量任务失败",
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class QueueUpdatePauseView(APIView):
    """POST /api/stocks/update/queue/pause —— 暂停队列消费。"""
    def post(self, request):
        queue_ctrl = get_queue_ctrl()
        if queue_ctrl['state']['running'] and not queue_ctrl['state']['paused']:
            queue_ctrl['state']['paused'] = True
        return Response({'running': queue_ctrl['state']['running'], 'paused': queue_ctrl['state']['paused']})

class QueueUpdateResumeView(APIView):
    """POST /api/stocks/update/queue/resume —— 恢复队列消费。"""
    def post(self, request):
        queue_ctrl = get_queue_ctrl()
        if queue_ctrl['state']['running'] and queue_ctrl['state']['paused']:
            queue_ctrl['state']['paused'] = False
        return Response({'running': queue_ctrl['state']['running'], 'paused': queue_ctrl['state']['paused']})

class QueueUpdateStopView(APIView):
    """POST /api/stocks/update/queue/stop —— 停止队列并回传待处理/处理中计数。"""
    def post(self, request):
        result = request_queue_stop()
        queue_ctrl = get_queue_ctrl()['state']

        pending_count = 0
        processing_count = 0
        try:
            from stocks.tasks import QtasksOrm
            orm = QtasksOrm.get_instance()
            pending_count = orm.count_tasks(status="待处理")
            processing_count = orm.count_tasks(status="处理中")
        except Exception as e:
            logger.warning("[队列结束] 获取任务计数失败: %s", e)

        return Response({
            **result,
            'running': queue_ctrl['running'],
            'paused': queue_ctrl['paused'],
            'stopping': queue_ctrl.get('stopping', False),
            'pending_count': pending_count,
            'processing_count': processing_count,
        })


# QuotePlaceholderView已移除，实时行情功能已取消

class DataStatusView(APIView):
    """GET /api/stocks/status —— 精简的数据与连接池状态。"""
    def get(self, request):
        from db.db_pool import get_pool_stats
        from global_config.stock_info import StockInfo

        trends = []

        try:
            stock_count = StockInfo.get_stock_count()
        except Exception:
            stock_count = 0

        try:
            pool_stats = get_pool_stats()
        except Exception:
            pool_stats = {}

        return Response({
            'trends': trends,
            'stock_count': stock_count,
            'connection_pool': pool_stats,
        })
