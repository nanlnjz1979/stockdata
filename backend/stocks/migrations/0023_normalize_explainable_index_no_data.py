"""把旧版“双源均无指数成份”失败终态规范化为无数据。

旧任务处理器把“两个来源都明确没有成份”记成失败，导致计划任务总览和
“失败重试”把永久不可重试的结果当成真实数据源故障。这里只匹配两个来源
同时出现确定性无数据的错误文本；SSL、连接超时等真实故障保持失败。
"""

from django.db import migrations


NO_DATA_MARKERS = (
    'Excel file format cannot be determined',
    "'NoneType' object has no attribute 'find'",
)


def normalize_explainable_index_no_data(apps, schema_editor):
    Task = apps.get_model('stocks', 'Task')
    queryset = Task.objects.filter(
        task_type='INDEX_COMPONENTS_Update',
        status='失败',
    )
    for marker in NO_DATA_MARKERS:
        queryset = queryset.filter(error_message__contains=marker)
    queryset.update(status='成功', load_status='no_data')


class Migration(migrations.Migration):

    dependencies = [
        ('stocks', '0022_stocksuspension_and_more'),
    ]

    operations = [
        migrations.RunPython(
            normalize_explainable_index_no_data,
            reverse_code=migrations.RunPython.noop,
        ),
    ]
