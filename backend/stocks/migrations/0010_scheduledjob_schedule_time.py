"""给定时计划加固定时刻 schedule_time。

只靠 next_run 推进会让计划时间漂移：补跑一次后 `_tick` 以「当前时刻 + 1 天」
重算，内置计划就从 03:00/07:00 永久变成补跑时刻。schedule_time 保存计划定义，
next_run 只保存下一次要跑的状态，两者分开。

已有行按当前 next_run 的时分回填，保证升级后第一次触发时间不变；内置计划会在
下次启动时由 register_job 校正回配置里写的时刻。
"""

from django.db import migrations, models


def backfill_schedule_time(apps, schema_editor):
    ScheduledJob = apps.get_model("stocks", "ScheduledJob")
    for job in ScheduledJob.objects.exclude(next_run=None).filter(schedule_type="daily"):
        ScheduledJob.objects.filter(pk=job.pk).update(
            schedule_time=job.next_run.strftime("%H:%M:%S")
        )


class Migration(migrations.Migration):

    dependencies = [
        ("stocks", "0009_task_queue"),
    ]

    operations = [
        migrations.AddField(
            model_name="scheduledjob",
            name="schedule_time",
            field=models.CharField(blank=True, max_length=8),
        ),
        migrations.RunPython(backfill_schedule_time, migrations.RunPython.noop),
    ]
