"""定时任务参数配置接口（读写 SQLite 的 scheduled_jobs 表）。

路由：``GET|PUT /api/configs/schedule``。

定义只存在一处：``ScheduledJob`` 表。保存即生效——调度线程每 30 秒查一次表，
不需要再点「立即生效」，也就不存在「页面显示新时间、实际按旧时间跑」的漂移。
PUT 为覆盖语义（逐条 upsert 后再删除不在本次提交里的 CFG_* 行），先写后删保证
中途失败不会清空原有配置。
"""

from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from stocks.schedule_configs import list_configs, save_configs


class ScheduleConfigView(APIView):
    """参数配置：读取与保存配置型计划（CFG_*）。"""

    def get(self, request):
        try:
            return Response({'items': list_configs()})
        except Exception as e:
            return Response({'error': f'查询失败: {str(e)}'},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)

    def put(self, request):
        """覆盖保存所有配置项。支持 {items: [...]} 或 {configs: {id: {...}}}。

        两种格式都认：页面提交的是 items 列表，旧调用方传的是 configs 字典。
        无 id 的条目跳过——id 是配置的主键，缺了无法定位是改哪一条。
        """
        payload = request.data or {}
        items = payload.get('items')
        configs_dict = payload.get('configs')

        if items is None and isinstance(configs_dict, dict):
            items = []
            for config_id, cfg in configs_dict.items():
                one = {'id': config_id}
                one.update(cfg or {})
                items.append(one)
        if not isinstance(items, list):
            return Response({'error': '请求体需包含 items 列表或 configs 字典'},
                            status=status.HTTP_400_BAD_REQUEST)

        try:
            count = save_configs(items)
            return Response({'saved': True, 'count': count})
        except Exception as e:
            return Response({'error': f'保存失败: {str(e)}'},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)
