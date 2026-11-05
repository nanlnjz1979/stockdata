"""调度器启动位置与连接自愈的单元测试。

背景：2026-10-21 线上调度线程从 10-20 21:26 起连续报 ``disk I/O error``，根因是
``runserver`` 的自动重载父进程先执行了 ``ready()``、抢走了 ``logs/scheduler.lock``，
而父进程永不重新加载代码，SQLite 连接坏掉后只能重启整个服务才能恢复。这里锁住两件事：

1. 只有会被自动重载替换掉的子进程（或 --noreload / 生产部署）才启动调度线程；
2. 轮询失败后能把本线程的坏连接丢掉，下一轮重新建立。
"""

from unittest import mock

from django.test import SimpleTestCase, TestCase

from stocks import scheduler_light
from stocks.apps import _is_autoreload_parent, _is_service_process


class AutoreloadParentDetectionTests(SimpleTestCase):
    """``_is_autoreload_parent`` 的判定矩阵。"""

    def test_runserver_parent_is_detected(self):
        # 没有 RUN_MAIN 说明是刚执行完 django.setup()、准备去拉起子进程的父进程
        self.assertTrue(_is_autoreload_parent(["manage.py", "runserver"], {}))

    def test_runserver_child_starts_scheduler(self):
        self.assertFalse(
            _is_autoreload_parent(["manage.py", "runserver"], {"RUN_MAIN": "true"})
        )

    def test_noreload_starts_scheduler(self):
        # --noreload 不拉子进程，当前进程就是服务本身
        self.assertFalse(
            _is_autoreload_parent(["manage.py", "runserver", "--noreload"], {})
        )

    def test_noreload_with_address_starts_scheduler(self):
        self.assertFalse(
            _is_autoreload_parent(
                ["manage.py", "runserver", "0.0.0.0:8000", "--noreload"], {}
            )
        )

    def test_other_entrypoints_start_scheduler(self):
        # 管理命令、gunicorn/uwsgi 都没有 runserver 参数，调度线程照常启动
        for argv in (
            ["manage.py", "shell"],
            ["manage.py", "backfill_etf"],
            ["gunicorn", "stockdata.wsgi:application"],
        ):
            with self.subTest(argv=argv):
                self.assertFalse(_is_autoreload_parent(argv, {}))


class ServiceProcessDetectionTests(SimpleTestCase):
    """装载恢复只能由实际承载后台线程的服务进程执行。"""

    def test_runserver_child_and_noreload_are_service_processes(self):
        self.assertTrue(
            _is_service_process(
                ["manage.py", "runserver", "127.0.0.1:8000", "--noreload"], {}
            )
        )
        self.assertTrue(
            _is_service_process(
                ["manage.py", "runserver", "127.0.0.1:8000"],
                {"RUN_MAIN": "true"},
            )
        )

    def test_autoreload_parent_and_management_commands_are_not_services(self):
        for argv in (
            ["manage.py", "runserver"],
            ["manage.py", "shell"],
            ["manage.py", "migrate"],
            ["manage.py", "test", "stocks.tests"],
        ):
            with self.subTest(argv=argv):
                self.assertFalse(_is_service_process(argv, {}))

    def test_wsgi_server_is_a_service_process(self):
        self.assertTrue(
            _is_service_process(["gunicorn", "stockdata.wsgi:application"], {})
        )

    def test_stdin_script_is_not_a_service_process(self):
        """``python - <<EOF`` 这类脚本不能被当成服务进程。

        它的 argv 是 ['-']，里面没有 manage.py。早先只按「argv 里有没有
        manage.py」判断，会把它当成服务进程；它的 AppConfig.ready() 于是把
        另一个真实服务进程里正在跑的装载 job 标成「服务重启导致装载中断」
        （2026-11-03 实测：刚启动 7 秒的 ETF 装载被另一个脚本进程杀掉）。
        """
        for argv in (["-"], ["-c"], ["script.py"]):
            with self.subTest(argv=argv):
                self.assertFalse(_is_service_process(argv, {}))


class ReadyBootstrapTests(TestCase):
    """``ready()`` 在父进程里不该拉起调度线程。"""

    def _run_ready(self, is_parent):
        from stocks import apps as apps_module

        original = apps_module.StocksConfig._bootstrap_done
        apps_module.StocksConfig._bootstrap_done = False
        self.addCleanup(
            setattr, apps_module.StocksConfig, "_bootstrap_done", original
        )
        # 测试环境默认开着 DISABLE_SCHEDULER，这里显式打开，否则 ready() 会在
        # 判定之前就返回，两个用例都变成假通过。
        with self.settings(DISABLE_SCHEDULER=False), mock.patch.object(
            apps_module, "_is_autoreload_parent", return_value=is_parent
        ), mock.patch(
            "stocks.scheduler_light.start_scheduler"
        ) as start_scheduler, mock.patch(
            "stocks.tasks.scheduler.register_schedules", return_value=0
        ):
            apps_module.StocksConfig("stocks", apps_module).ready()
        return start_scheduler

    def test_parent_process_skips_scheduler(self):
        start_scheduler = self._run_ready(is_parent=True)
        start_scheduler.assert_not_called()

    def test_child_process_starts_scheduler(self):
        start_scheduler = self._run_ready(is_parent=False)
        start_scheduler.assert_called_once()

    def _run_ready_recoveries(self, is_service_process):
        from stocks import apps as apps_module

        original = apps_module.StocksConfig._bootstrap_done
        apps_module.StocksConfig._bootstrap_done = False
        self.addCleanup(
            setattr, apps_module.StocksConfig, "_bootstrap_done", original
        )
        with self.settings(DISABLE_SCHEDULER=False), mock.patch.object(
            apps_module, "_is_autoreload_parent", return_value=False
        ), mock.patch.object(
            apps_module, "_is_service_process", return_value=is_service_process
        ), mock.patch(
            "views.data_archive_api.recover_archive_jobs", return_value={}
        ) as recover_archive, mock.patch(
            "views.restore_backup.recover_load_jobs", return_value={}
        ) as recover_load, mock.patch(
            "stocks.scheduler_light.start_scheduler", return_value=False
        ), mock.patch(
            "stocks.tasks.scheduler.register_schedules", return_value=0
        ):
            apps_module.StocksConfig("stocks", apps_module).ready()
        return recover_archive, recover_load

    def test_management_process_skips_process_local_job_recovery(self):
        recover_archive, recover_load = self._run_ready_recoveries(False)

        recover_archive.assert_not_called()
        recover_load.assert_not_called()

    def test_service_process_recovers_process_local_jobs(self):
        recover_archive, recover_load = self._run_ready_recoveries(True)

        recover_archive.assert_called_once_with()
        recover_load.assert_called_once_with()


class DiscardConnectionsTests(SimpleTestCase):
    """失败后要把本线程的连接真正关掉，否则下一轮还是同一个坏连接。

    这里用 mock 而不是真连库：``TestCase`` 会把用例包在事务里，Django 的
    ``close()`` 在事务中就是空操作，真连库反而断言不出任何东西。
    """

    def test_closes_initialized_connections(self):
        fake = mock.Mock()
        with mock.patch("django.db.connections.all", return_value=[fake]):
            scheduler_light._discard_connections()
        fake.close.assert_called_once_with()

    def test_close_errors_are_swallowed(self):
        fake = mock.Mock()
        fake.close.side_effect = RuntimeError("boom")
        with mock.patch("django.db.connections.all", return_value=[fake]):
            # 关闭失败不该把调度循环一起带崩
            scheduler_light._discard_connections()


class ResumePendingQueueTests(SimpleTestCase):
    """进程重启后要能把没跑完的队列接上。"""

    def _run(self, pending, started=True):
        fake_orm = mock.Mock()
        fake_orm.count_tasks.return_value = pending
        with mock.patch(
            "stocks.tasks.QtasksOrm.get_instance", return_value=fake_orm
        ), mock.patch(
            "stocks.tasks.QueueUpdateTask.reconcile_queue_state", return_value=False
        ), mock.patch(
            "stocks.tasks.QueueUpdateTask._start_queue_update_thread",
            return_value={"started": started, "message": "已在运行"},
        ) as start_queue:
            scheduler_light._resume_pending_queue()
        return start_queue

    def test_no_pending_does_not_start_queue(self):
        start_queue = self._run(0)
        start_queue.assert_not_called()

    def test_pending_starts_queue(self):
        start_queue = self._run(4980)
        start_queue.assert_called_once_with()


class QueueShutdownHookTests(SimpleTestCase):
    """解释器退出时队列工作线程必须收工，否则进程卡在 join 上退不出去。"""

    def setUp(self):
        from stocks.tasks import QueueUpdateTask as queue_module

        self.queue_module = queue_module
        self.ctrl = queue_module.get_queue_ctrl()
        self.ctrl["stop_event"].clear()
        self.addCleanup(self.ctrl["stop_event"].clear)

    def test_hook_sets_stop_event(self):
        self.queue_module._stop_queue_on_shutdown()
        self.assertTrue(self.ctrl["stop_event"].is_set())

    def test_hook_is_registered_with_threading(self):
        import threading

        if not hasattr(threading, "_threading_atexits"):
            self.skipTest("当前 Python 没有 threading._register_atexit")
        # _register_atexit 内部用 functools.partial 包了一层
        registered = [
            getattr(entry, "func", entry) for entry in threading._threading_atexits
        ]
        self.assertIn(self.queue_module._stop_queue_on_shutdown, registered)
