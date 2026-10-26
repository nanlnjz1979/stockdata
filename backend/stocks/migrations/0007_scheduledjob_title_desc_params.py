"""ScheduledJob 增加配置型计划所需的字段。

原先 CFG_* 的定义存在 MongoDB 的 schedule_configs 集合，启动时复制到本表，
只同步 name/func/args/schedule_time/enabled。params 与 task_desc 仍留在 Mongo，
执行时回查；title 则是「计划任务」页显示的名称。

把定义收敛到本表后，这三列必须一起搬过来，否则 run_config_job 无参数可读。
"""

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('stocks', '0006_integrityrun_errors'),
    ]

    operations = [
        migrations.AddField(
            model_name='scheduledjob',
            name='title',
            field=models.CharField(blank=True, max_length=200),
        ),
        migrations.AddField(
            model_name='scheduledjob',
            name='task_desc',
            field=models.CharField(blank=True, max_length=255),
        ),
        migrations.AddField(
            model_name='scheduledjob',
            name='params',
            field=models.TextField(blank=True),
        ),
    ]
