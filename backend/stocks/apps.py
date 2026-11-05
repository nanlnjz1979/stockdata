import logging
import os
import sys

from django.apps import AppConfig
from django.conf import settings
from django.db.backends.signals import connection_created
from django.db.utils import OperationalError

logger = logging.getLogger(__name__)


def _is_autoreload_parent(argv=None, environ=None):
    """当前进程是不是 ``runserver`` 的自动重载「父进程」。

    为什么要单独判断：``python manage.py runserver`` 先在父进程里执行一次
    ``django.setup()``（``ready()`` 也就跑了一遍），随后 ``run_with_reloader``
    另起一个 ``RUN_MAIN=true`` 的子进程真正跑服务。父进程只负责监视文件变化，
    **永远不会重新导入代码**。

    调度线程如果起在父进程里，会同时踩两个坑：

    1. 它先拿到 ``logs/scheduler.lock``，子进程反而只能记「未获取到调度器进程锁」；
    2. 父进程的 SQLite 连接一旦失效（见 2026-10-21 的 ``disk I/O error``：进程里
       残留的 ``-shm`` 映射坏掉后，新建连接也会一直失败），改代码触发的自动重载
       只换子进程，父进程带着坏连接空转，非要重启整个服务才能恢复。

    ``--noreload`` 不会拉起子进程，父进程就是服务本身，必须照常启动调度。
    """
    argv = sys.argv if argv is None else argv
    environ = os.environ if environ is None else environ
    if "runserver" not in argv:
        return False
    if "--noreload" in argv:
        return False
    return environ.get("RUN_MAIN") != "true"


# WSGI 服务器命令名：这些进程直接跑应用，同样承载进程内后台线程。
_WSGI_SERVER_COMMANDS = frozenset({
    'gunicorn', 'uwsgi', 'granian', 'daphne', 'hypercorn',
})


def _is_service_process(argv=None, environ=None):
    """当前进程是否会实际承载 Web 请求和进程内后台线程。

    ``runserver`` 的自动重载父进程只负责监视文件；``manage.py`` 的 shell、migrate、
    test 等命令会完成 ``django.setup()``，但不会执行装载线程。启动恢复若在这些
    入口运行，就会把另一个真实服务进程里仍在执行的任务误判为重启遗留任务。
    """
    argv = sys.argv if argv is None else argv
    environ = os.environ if environ is None else environ
    if "runserver" in argv:
        return not _is_autoreload_parent(argv, environ)
    # WSGI 服务器（gunicorn/uwsgi 等）直接跑应用，不经过 manage.py，但它同样
    # 承载 Web 请求与进程内后台线程，必须算服务进程。
    if any(arg.endswith(".wsgi") or arg.endswith(".wsgi:application") for arg in argv):
        return True
    if any(os.path.basename(arg) in _WSGI_SERVER_COMMANDS for arg in argv):
        return True
    # 其余入口（manage.py 的 shell/migrate/test，或以 ``python -c`` / stdin
    # 方式跑的脚本）都不承载 Web 请求与进程内后台线程，不能在这里回收进程内
    # 任务。
    #
    # 早先只按「argv 里有没有 manage.py」判断，于是 ``python - <<EOF`` 这类
    # stdin 脚本（argv 为 ['-']）会被当成服务进程：它的 AppConfig.ready() 会把
    # 另一个真实服务进程里正在执行的装载 job 标成「服务重启导致装载中断」
    # （2026-11-03 实测：一个刚启动的 ETF 装载在 7 秒后被另一个脚本进程杀掉）。
    return False


def _configure_sqlite(sender, connection, **kwargs):
    """SQLite 连接建立时打开 WAL。

    任务队列是「最多 10 个 worker 线程 + 调度线程 + Web 请求」同时读写同一张表，默认的
    rollback journal 模式下写会阻塞读、读也会挡住写，很容易撞 "database is
    locked"。WAL 让读写互不阻塞，配合 settings 里的 timeout 才能真正扛住并发。

    journal_mode 是写进数据库文件的持久设置，实际只需生效一次；这里每次连接都设
    一遍，是为了兜住「换库/删库重建」的情况，开销可以忽略。
    """
    if connection.vendor != 'sqlite':
        return
    cursor = connection.cursor()
    cursor.execute('PRAGMA journal_mode=WAL')
    cursor.execute('PRAGMA synchronous=NORMAL')


class StocksConfig(AppConfig):
    """stocks 应用的启动配置。

    在 Django 启动时（ready）做一次性引导：把内置计划与默认配置型计划写进
    ScheduledJob 表，再启动轻量调度线程。可用 settings.DISABLE_SCHEDULER 关闭，
    以便测试或仅跑管理命令时不拉起后台线程。runserver 下只有子进程会启动调度，
    父进程跳过（见 _is_autoreload_parent）。

    任务队列与调度定义都在 SQLite，不再依赖任何外部数据库；MongoDB 已于
    2026-10-20 随任务队列迁移整体下线。
    """

    default_auto_field = 'django.db.models.BigAutoField'
    name = 'stocks'

    _bootstrap_done = False

    def ready(self):
        # SQLite 的 WAL 必须在每个连接上设置，与调度线程是否启动无关，故放在最前。
        # dispatch_uid 防止 autoreload 重复连接同一个接收函数。
        connection_created.connect(_configure_sqlite, dispatch_uid='stocks.sqlite_wal')

        # Django autoreload 会多次调用 ready，用类标志避免重复启动调度线程
        if StocksConfig._bootstrap_done:
            return
        StocksConfig._bootstrap_done = True

        if getattr(settings, 'DISABLE_SCHEDULER', False):
            return

        # runserver 的父进程只负责监视文件，不承担任何业务；调度线程必须留给会被
        # 自动重载替换掉的子进程，否则出问题只能重启整个服务才能恢复。
        if _is_autoreload_parent():
            logger.info("runserver 自动重载父进程，调度线程交由子进程启动")
            return

        # 只有实际服务进程可以回收进程内后台任务。管理命令虽然也会执行
        # AppConfig.ready()，但它们没有装载线程，贸然恢复会把另一个服务进程里
        # 正在运行的任务误标为中断。
        if _is_service_process():
            # 启动期不阻塞服务：任何失败都只记日志，服务照常可用
            try:
                from views.data_archive_api import recover_archive_jobs

                logger.info("归档任务启动恢复: %s", recover_archive_jobs())
            except OperationalError as exc:
                # ``ready()`` also runs before ``migrate`` creates the app tables.
                # Recovery is retried on the first real service process after migration.
                logger.info("归档任务恢复跳过，数据库尚未完成迁移: %s", exc)
            except Exception as exc:
                logger.error("恢复归档任务失败: %s", exc)

            # CSV → ClickHouse 装载同样跑在进程内的 daemon 线程里，重启后库里会留下
            # queued/running 的僵尸行，界面一直显示「排队中」且队列不再推进。
            try:
                from views.restore_backup import recover_load_jobs

                logger.info("装载任务启动恢复: %s", recover_load_jobs())
            except OperationalError as exc:
                logger.info("装载任务恢复跳过，数据库尚未完成迁移: %s", exc)
            except Exception as exc:
                logger.error("恢复装载任务失败: %s", exc)

            # 快照批次：进程在「发布批次」与「提交装载」之间退出时，批次会停在
            # ready/loading。必须排在 recover_load_jobs 之后——那一步已经把僵尸
            # LoadJob 标成 failed，这里才能据此重提。
            try:
                from stocks.tasks.spot_snapshot_update import recover_job

                logger.info("快照批次启动恢复: %s", recover_job())
            except OperationalError as exc:
                logger.info("快照批次恢复跳过，数据库尚未完成迁移: %s", exc)
            except Exception as exc:
                logger.error("恢复快照批次失败: %s", exc)

        try:
            # 先注册计划再启动调度线程，否则首次启动时调度器可能查不到任何计划。
            from stocks.tasks.scheduler import register_schedules

            logger.info("已注册定时任务: %s", register_schedules())
        except Exception as exc:
            logger.error("注册定时计划失败: %s", exc)

        try:
            from stocks.scheduler_light import start_scheduler

            if start_scheduler():
                logger.info("轻量调度器已启动")
        except Exception as exc:
            logger.error("启动调度器失败: %s", exc)
