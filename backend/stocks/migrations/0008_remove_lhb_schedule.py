"""移除龙虎榜（LHB_InstituteTrack）配置型计划。

龙虎榜功能整体下线后，`run_config_job` 的 tasks 表里不再有这个配置 ID，残留的
ScheduledJob 行会在每天 16:30 触发一次、因「未知配置」被记成失败。DEFAULT_CONFIGS
已删除该项，seed_defaults 不会再创建，所以这里直接把旧行删掉。

回滚不恢复该行：配置内容（时间/参数）已无从推断，重新启用时应作为新功能重新加。
"""

from django.db import migrations


def remove_lhb_job(apps, schema_editor):
    ScheduledJob = apps.get_model("stocks", "ScheduledJob")
    ScheduledJob.objects.filter(name="CFG_LHB_InstituteTrack").delete()


class Migration(migrations.Migration):

    dependencies = [
        ("stocks", "0007_scheduledjob_title_desc_params"),
    ]

    operations = [
        migrations.RunPython(remove_lhb_job, migrations.RunPython.noop),
    ]
