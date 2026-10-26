"""删除 django-q 的遗留表。

django-q 在任务队列迁到 SQLite 的 ``tasks`` 表后就已下线，但旧库里还留着
``django_q_schedule``（含已删除的龙虎榜计划）、``django_q_task``、
``django_q_ormq`` 三张表。代码不再引用它们，留着只会让人误以为还有一套队列。
"""

from django.db import migrations


class Migration(migrations.Migration):

    dependencies = [
        ("stocks", "0010_scheduledjob_schedule_time"),
    ]

    operations = [
        migrations.RunSQL(
            sql=[
                "DROP TABLE IF EXISTS django_q_ormq;",
                "DROP TABLE IF EXISTS django_q_task;",
                "DROP TABLE IF EXISTS django_q_schedule;",
            ],
            reverse_sql=migrations.RunSQL.noop,
        ),
    ]
