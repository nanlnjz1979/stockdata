"""复权因子 / 财务数据 / 指数成份：从内置计划改成配置型队列任务。

这三条链路原先是「内置计划 → 到点直接跑后台线程」：进度只写进程内的字典，
「计划任务」页看不见，「任务队列更新」页也看不见，跑没跑完只有那张卡片的轮询
知道。现在与指数日线同一套模式：``CFG_<ID>_Update`` 由 ``run_config_job`` 生成
逐只任务入队，由队列消费。

旧行不删的话每天还会再跑一次老线程，与新链路重复抓取同一批数据。

回滚不恢复这三行：它们已从 ``BUILTIN_SCHEDULES`` 移除，回滚后也不会自动重建，
需要人工把计划加回去。
"""

from django.db import migrations

# 已废弃的内置计划名（对应的采集逻辑现在是队列任务）
OBSOLETE_SCHEDULES = (
    "ADJUST_FACTOR_SYNC",
    "FINANCIAL_DATA_SYNC",
    "INDEX_COMPONENTS_SYNC",
)


def remove_obsolete_schedules(apps, schema_editor):
    ScheduledJob = apps.get_model("stocks", "ScheduledJob")
    ScheduledJob.objects.filter(name__in=OBSOLETE_SCHEDULES).delete()


class Migration(migrations.Migration):

    dependencies = [
        ("stocks", "0012_cfg_etf_update"),
    ]

    operations = [
        migrations.RunPython(remove_obsolete_schedules, migrations.RunPython.noop),
    ]
