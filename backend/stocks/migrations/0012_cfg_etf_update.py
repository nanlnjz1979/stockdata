"""ETF 采集从独立调度改成队列任务。

``ETF_DAILY_SYNC`` 是一条内置计划，到点直接跑采集线程；现在 ETF 与指数日线同一套
模式：``CFG_ETF_Update`` 由 ``run_config_job`` 生成逐只任务并入队，由队列消费。
旧行不删的话每天 18:30 还会再跑一次老线程，与新链路重复抓取。

回滚不恢复该行：``ETF_DAILY_SYNC`` 已从 ``BUILTIN_SCHEDULES`` 移除，回滚后也
不会自动重建，需要人工把计划加回去。
"""

from django.db import migrations


def remove_etf_builtin_schedule(apps, schema_editor):
    ScheduledJob = apps.get_model("stocks", "ScheduledJob")
    ScheduledJob.objects.filter(name="ETF_DAILY_SYNC").delete()


class Migration(migrations.Migration):

    dependencies = [
        ("stocks", "0011_drop_django_q_tables"),
    ]

    operations = [
        migrations.RunPython(remove_etf_builtin_schedule, migrations.RunPython.noop),
    ]
