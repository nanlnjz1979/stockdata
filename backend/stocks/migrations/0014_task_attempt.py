from django.db import migrations, models


class Migration(migrations.Migration):
    """任务增加重试计数：失败后重新入队时 +1，用于封顶，避免无限重试。"""

    dependencies = [
        ('stocks', '0013_cfg_queue_tasks'),
    ]

    operations = [
        migrations.AddField(
            model_name='task',
            name='attempt',
            field=models.IntegerField(default=0),
        ),
    ]
