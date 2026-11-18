"""下载任务队列的列表 / 重试 / 删除接口（数据源为 SQLite 任务表）。

路由：``/api/stocks/tasks``、``/api/stocks/tasks/list``、``/api/stocks/tasks/retry``
及 ``/api/stocks/tasks/<task_id>``。删除为不可恢复操作，详见各方法 docstring。
"""

from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status
import logging
import traceback
import json
from stocks.tasks.tasksOrm import QtasksOrm, TASK_STATUSES
logger = logging.getLogger(__name__)


class TaskListView(APIView):
    """
    任务列表与批量操作：
      - GET    /api/stocks/tasks/list   分页列表 + 总览 + 筛选项
      - POST   /api/stocks/tasks/retry  按状态批量重置为「待处理」（重试）
      - DELETE /api/stocks/tasks        删除全部，或按查询参数筛选删除
    """

    def get(self, request):
        try:
            # 获取查询参数
            task_type = request.GET.get('task_type', '').strip()
            status_filter = request.GET.get('status', '').strip()
            param_contains = request.GET.get('param_contains', '').strip()
            # 分页参数非法（非数字/空）时兜底为默认值，避免 int() 抛错被通用 except 吞成 500
            try:
                page = max(1, int(request.GET.get('page', 1)))
            except (TypeError, ValueError):
                page = 1
            try:
                page_size = min(500, max(1, int(request.GET.get('page_size', 50))))
            except (TypeError, ValueError):
                page_size = 50

            # 计算偏移量
            offset = (page - 1) * page_size

            # 实例化QtasksOrm
            orm = QtasksOrm()

            status_arg = status_filter if status_filter else None
            task_type_arg = task_type if task_type else None
            param_arg = param_contains if param_contains else None

            # 数据库侧计数和分页，避免 list_tasks 默认 10000 条上限影响 total 和分页。
            total = orm.count_tasks(
                status=status_arg,
                task_type=task_type_arg,
                param_contains=param_arg,
            )
            total_pages = max(1, (total + page_size - 1) // page_size)
            if page > total_pages:
                page = total_pages
                offset = (page - 1) * page_size

            items = orm.list_tasks(
                status=status_arg,
                task_type=task_type_arg,
                limit=page_size,
                offset=offset,
                param_contains=param_arg,
                sort_order=[('created_at', -1), ('priority', -1)],
            )

            # 转换task_params为JSON对象
            for item in items:
                task_params = item.get('task_params')
                if isinstance(task_params, str) and task_params.strip():
                    try:
                        item['task_params'] = json.loads(task_params)
                    except json.JSONDecodeError:
                        item['task_params'] = task_params
                else:
                    item['task_params'] = task_params if task_params else None

            # 获取可选的任务类型与状态（状态取自后端单一常量，前端不再硬编码）
            types = orm.list_task_types()
            # 获取任务总览（按类型+状态聚合）
            summary = orm.get_summary()

            # 计算分页信息
            has_prev = page > 1
            has_next = page < total_pages

            return Response({
                'success': True,
                'items': items,
                'total': total,
                'page': page,
                'page_size': page_size,
                'total_pages': total_pages,
                'has_prev': has_prev,
                'has_next': has_next,
                'options': {
                    'types': types,
                    'statuses': list(TASK_STATUSES),
                },
                'summary': summary
            })

        except Exception as e:
            logger.error(f"获取任务列表失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                'success': False,
                'error': str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def post(self, request):
        """批量重试：把给定状态的任务批量改回「待处理」。"""
        try:
            orm = QtasksOrm()
            data = getattr(request, 'data', None)

            if isinstance(data, dict):
                status_list = data.get('status', [])
            elif isinstance(data, list):
                # 旧格式：直接传 status 列表
                status_list = data
            else:
                status_param = request.GET.get('status', '')
                if not status_param:
                    return Response({
                        'success': False,
                        'error': '请求体格式错误，需要包含status字段'
                    }, status=status.HTTP_400_BAD_REQUEST)
                status_list = [status_param]

            if not isinstance(status_list, list):
                status_list = [status_list]

            statuses = [str(s).strip() for s in status_list if str(s).strip()]
            count = orm.bulk_reset_to_pending(statuses) if statuses else 0

            return Response({'success': True, 'count': count})

        except Exception as e:
            logger.error(f"任务重试失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                'success': False,
                'error': str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def delete(self, request):
        """
        删除任务：不带筛选参数 → 删除全部；带任一筛选参数 → 只删命中项。
        删除是不可恢复操作，前端据此区分「删除所有任务」与「删除当前筛选结果」。
        """
        try:
            orm = QtasksOrm()
            task_type = (request.query_params.get('task_type') or '').strip()
            status_filter = (request.query_params.get('status') or '').strip()
            param_contains = (request.query_params.get('param_contains') or '').strip()

            if task_type or status_filter or param_contains:
                filter_kwargs = {
                    'task_type': task_type or None,
                    'status': status_filter or None,
                    'param_contains': param_contains or None,
                }
                before_count = orm.count_tasks(**filter_kwargs)
                deleted_count = orm.delete_tasks(**filter_kwargs)
                after_count = orm.count_tasks(**filter_kwargs)
            else:
                before_count = orm.count_tasks()
                deleted_count = orm.delete_all_tasks()
                after_count = orm.count_tasks()

            return Response({
                'success': True,
                'count': deleted_count,
                'deleted_count': deleted_count,
                'before_count': before_count,
                'after_count': after_count
            })

        except Exception as e:
            logger.error(f"删除任务失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({
                'success': False,
                'error': str(e)
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class TaskItemView(APIView):
    """
    单个任务操作：
      - POST   /api/stocks/tasks/<task_id>/retry   把该任务改回「待处理」重试
      - DELETE /api/stocks/tasks/<task_id>          删除该任务
    """

    def _load_or_404(self, orm, task_id):
        """返回 (task, error_response)；任务不存在时 error_response 为 404。"""
        task = orm.get_task(task_id)
        if not task:
            return None, Response(
                {'success': False, 'error': f'任务不存在: {task_id}'},
                status=status.HTTP_404_NOT_FOUND,
            )
        return task, None

    def post(self, request, task_id):
        try:
            orm = QtasksOrm()
            task, err = self._load_or_404(orm, task_id)
            if err:
                return err
            from stocks.tasks.QueueUpdateTask import explainable_no_data
            if explainable_no_data(task):
                return Response({
                    'success': False,
                    'error': '双源均无成份数据，无需重试',
                }, status=status.HTTP_409_CONFLICT)
            orm.update_task_status(task_id, '待处理')
            return Response({'success': True, 'task_id': task_id, 'status': '待处理'})
        except Exception as e:
            logger.error(f"重试任务 {task_id} 失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({'success': False, 'error': str(e)},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def delete(self, request, task_id):
        try:
            orm = QtasksOrm()
            _, err = self._load_or_404(orm, task_id)
            if err:
                return err
            orm.delete_task(task_id)
            return Response({'success': True, 'task_id': task_id})
        except Exception as e:
            logger.error(f"删除任务 {task_id} 失败: {str(e)}")
            logger.error(traceback.format_exc())
            return Response({'success': False, 'error': str(e)},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)
