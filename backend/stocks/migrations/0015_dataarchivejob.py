from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ('stocks', '0014_task_attempt'),
    ]

    operations = [
        migrations.CreateModel(
            name='DataArchiveJob',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('job_id', models.CharField(max_length=64, unique=True)),
                ('kind', models.CharField(default='csv_backup_merge_load', max_length=64)),
                ('dataset_ids', models.TextField(default='[]')),
                ('mode', models.CharField(default='merge_load_delta', max_length=32)),
                ('status', models.CharField(default='queued', max_length=32)),
                ('phase', models.CharField(default='queued', max_length=32)),
                ('manifest_path', models.TextField(blank=True)),
                ('total_files', models.IntegerField(default=0)),
                ('completed_files', models.IntegerField(default=0)),
                ('input_rows', models.BigIntegerField(default=0)),
                ('merged_rows', models.BigIntegerField(default=0)),
                ('loaded_rows', models.BigIntegerField(default=0)),
                ('duplicate_rows', models.BigIntegerField(default=0)),
                ('conflict_rows', models.BigIntegerField(default=0)),
                ('error_message', models.TextField(blank=True)),
                ('retry_of', models.CharField(blank=True, max_length=64)),
                ('created_at', models.DateTimeField(auto_now_add=True)),
                ('started_at', models.DateTimeField(blank=True, null=True)),
                ('ended_at', models.DateTimeField(blank=True, null=True)),
            ],
            options={
                'db_table': 'data_archive_jobs',
                'indexes': [
                    models.Index(fields=['-created_at'], name='data_archive_created_idx'),
                    models.Index(fields=['status', '-created_at'], name='data_archive_status_idx'),
                ],
            },
        ),
    ]
