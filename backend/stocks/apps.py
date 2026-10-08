import logging

from django.apps import AppConfig
from django.conf import settings

logger = logging.getLogger(__name__)


class StocksConfig(AppConfig):
    """stocks 应用的启动配置。

    在 Django 启动时（ready）做一次性引导：先把 MongoDB 中的计划配置同步到
    ScheduledJob 表，再启动轻量调度线程。可用 settings.DISABLE_SCHEDULER 关闭，
    以便测试或仅跑管理命令时不拉起后台线程。
    """

    default_auto_field = 'django.db.models.BigAutoField'
    name = 'stocks'

    _bootstrap_done = False

    def ready(self):
        # Django autoreload 会多次调用 ready，用类标志避免重复启动调度线程
        if StocksConfig._bootstrap_done:
            return
        StocksConfig._bootstrap_done = True

        if getattr(settings, 'DISABLE_SCHEDULER', False):
            return

        # 启动期不阻塞服务：任何失败都只记日志，服务照常可用
        try:
            # 先把 MongoDB 中的计划配置同步到 ScheduledJob 表，再启动调度线程，
            # 否则首次启动时调度器可能查不到任何计划。
            try:
                from db import get_mongo_conn, put_mongo_conn
                from global_config import GlobalConfig
                from stocks.tasks.scheduler import build_schedules_from_global_config

                mongo_conn = get_mongo_conn()
                if mongo_conn:
                    try:
                        GlobalConfig(mongo_conn)  # 读取并缓存 schedule_configs
                    finally:
                        try:
                            put_mongo_conn(mongo_conn)
                        except Exception:
                            pass
                    n = build_schedules_from_global_config()
                    logger.info("已注册定时任务: %s", n)
            except Exception as exc:
                logger.error("同步计划配置失败: %s", exc)

            from stocks.scheduler_light import start_scheduler
            if start_scheduler():
                logger.info("轻量调度器已启动")
        except Exception as exc:
            logger.error("启动调度器失败: %s", exc)
