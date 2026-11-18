"""把旧版「双源无成份但错误文本为空」的失败记录规范化为无数据。

0023 只匹配 ``error_message`` 里同时含两个解析异常标记的历史记录。2026-11-07
19:34~20:28 那批指数成份任务由更早一版代码执行：``run()`` 只打日志、不写
``error_message``（日志里能看到「中证 Excel 格式异常 -> 新浪无成份表 ->
没有获取到有效成份股数据」），于是 427 条确定性的「双源无成份」被记成失败
且错误为空。0023 因此命中 0 行，计划任务页一直把它们显示成「下载失败」，
「失败重试」还会把这 311 个永久无成份指数再跑一遍。

这里按「任务类型 + 失败 + 空错误 + 事故时间窗」精确定位，规范化为
``成功 + load_status='no_data'``，与新版采集代码对 NO_COMPONENTS 的终态一致。
窗口外、以及任何带错误文本的真实故障（新浪 SSL 断连、股票数据源返回空等）
一律不动。窗口上界取 11-08 09:25 —— 新版采集代码落盘时间，之后跑出来的
无数据记录本来就是「成功 + no_data」。
"""

import datetime
import logging

from django.db import migrations

logger = logging.getLogger(__name__)

WINDOW_START = datetime.datetime(2026, 11, 7, 19, 34, 0)
WINDOW_END = datetime.datetime(2026, 11, 8, 9, 25, 0)


def normalize_blank_error_index_no_data(apps, schema_editor):
    Task = apps.get_model('stocks', 'Task')
    candidates = Task.objects.filter(
        task_type='INDEX_COMPONENTS_Update',
        status='失败',
        created_at__gte=WINDOW_START,
        created_at__lt=WINDOW_END,
    )
    # 不用 Q(error_message='')：历史数据里同时存在 NULL、空串和纯空白，
    # 逐条 strip 才不会漏；候选只有几百条，Python 侧过滤代价可忽略。
    ids = [
        row['pk'] for row in candidates.values('pk', 'error_message')
        if not str(row['error_message'] or '').strip()
    ]
    if ids:
        Task.objects.filter(pk__in=ids).update(
            status='成功',
            load_status='no_data',
        )
    logger.info(
        '[迁移 0024] 规范化空错误的双源无成份失败记录 %d 条（窗口 %s ~ %s）',
        len(ids), WINDOW_START, WINDOW_END,
    )


class Migration(migrations.Migration):

    dependencies = [
        ('stocks', '0023_normalize_explainable_index_no_data'),
    ]

    operations = [
        migrations.RunPython(
            normalize_blank_error_index_no_data,
            reverse_code=migrations.RunPython.noop,
        ),
    ]
