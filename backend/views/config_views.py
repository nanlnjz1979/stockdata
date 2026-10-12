"""定时任务参数配置接口（读写 MongoDB 的 schedule_configs）。

路由：``GET|PUT /api/configs/schedule``、``POST /api/configs/schedule/apply``。
PUT 为整集合覆盖写（逐项 upsert 成功后再删除多余旧项），不是增量更新；
这种「先写后删」顺序保证中途失败不会清空原有配置。
"""

from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

class ScheduleConfigView(APIView):
    """参数配置：读取与保存 MongoDB 中的 schedule_configs。"""
    def get(self, request):
        try:
            # 导入MongoDB连接函数
            from db import get_mongo_conn, put_mongo_conn
        except Exception as e:
            return Response({'error': f'导入连接模块失败: {str(e)}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        try:
            # 获取MongoDB连接
            conn = get_mongo_conn()
            # 获取数据库和集合
            db = conn['stockdata']
            schedule_configs_col = db['schedule_configs']
            # 从MongoDB读取所有配置
            rows = list(schedule_configs_col.find({}, {'_id': 1, 'name': 1, 'task_desc': 1, 'params': 1, 'schedule_time': 1, 'enabled': 1}))
            # 转换为前端需要的格式
            items = []
            for row in rows:
                item = {
                    'id': row.get('_id'),
                    'name': row.get('name'),
                    'task_desc': row.get('task_desc'),
                    'params': row.get('params'),
                    'schedule_time': row.get('schedule_time'),
                    'enabled': row.get('enabled')
                }
                items.append(item)
            return Response({'items': items})
        except Exception as e:
            return Response({'error': f'查询失败: {str(e)}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if 'conn' in locals():
                try:
                    put_mongo_conn(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

    def put(self, request):
        """覆盖保存所有配置项。支持传入 {items: [...]} 或 {configs: {id: {...}}}。

        采用「先 upsert、后删多余」的安全写：逐项 replace_one(upsert=True) 全部
        成功后再删除不在新集合中的旧项。任何一步失败都不会清空原配置——对比原先
        「先 delete_many({}) 再 insert_many」，那种顺序一旦中途失败会让整表清空
        且不可恢复。
        """
        payload = request.data or {}
        items = payload.get('items')
        configs_dict = payload.get('configs')
        try:
            # 导入MongoDB连接函数
            from db import get_mongo_conn, put_mongo_conn
        except Exception as e:
            return Response({'error': f'导入模块失败: {str(e)}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

        # 统一为列表结构
        if items is None and isinstance(configs_dict, dict):
            items = []
            for _id, cfg in configs_dict.items():
                one = {'id': _id}
                one.update(cfg or {})
                items.append(one)
        if not isinstance(items, list):
            return Response({'error': '请求体需包含 items 列表或 configs 字典'}, status=status.HTTP_400_BAD_REQUEST)

        # 先在内存构造完整文档；无 _id 的条目跳过
        insert_data = []
        kept_ids = []
        for it in items:
            _id = str(it.get('id') or '').strip()
            if not _id:
                continue
            insert_data.append({
                '_id': _id,
                'name': it.get('name') or '',
                'task_desc': it.get('task_desc') or '',
                'params': it.get('params') or '',
                'schedule_time': it.get('schedule_time'),
                'enabled': it.get('enabled'),
            })
            kept_ids.append(_id)

        conn = None
        try:
            # 获取MongoDB连接
            conn = get_mongo_conn()
            # 获取数据库和集合
            db = conn['stockdata']
            schedule_configs_col = db['schedule_configs']

            # 1) 逐项 upsert：即使中途失败，原配置仍完整保留（不丢数据）
            for doc in insert_data:
                schedule_configs_col.replace_one({'_id': doc['_id']}, doc, upsert=True)

            # 2) 全部 upsert 成功后再删除不在新集合中的旧项，保持「覆盖」语义
            schedule_configs_col.delete_many({'_id': {'$nin': kept_ids}})

            # 返回实际写入条数（无 _id 的条目已被跳过，不能用提交条数）
            return Response({'saved': True, 'count': len(insert_data)})
        except Exception as e:
            return Response({'error': f'保存失败: {str(e)}'}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                try:
                    put_mongo_conn(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass


class ScheduleApplyView(APIView):
    """立即生效：触发 build_schedules_from_global_config 更新定时任务配置。"""
    def post(self, request):
        try:
            
            # 动态导入 scheduler 模块
            from stocks.tasks.scheduler import build_schedules_from_global_config
            
            # 执行配置更新
            count = build_schedules_from_global_config()
            
            return Response({
                'success': True,
                'message': '定时任务配置已更新',
                'count': count
            })
        except Exception as e:
            return Response({
                'success': False,
                'error': f'更新配置失败: {str(e)}'
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)