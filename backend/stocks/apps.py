from django.apps import AppConfig
from django.conf import settings


class StocksConfig(AppConfig):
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
            import sys
            from pathlib import Path
            from django.conf import settings as dj_settings
            project_root = Path(dj_settings.BASE_DIR).parent
            if str(project_root) not in sys.path:
                sys.path.append(str(project_root))

            # 先把 MongoDB 中的计划配置同步到 ScheduledJob 表，再启动调度线程，
            # 否则首次启动时调度器可能查不到任何计划。
            try:
                from db import get_mongo_conn, put_mongo_conn
                from backend.global_config import GlobalConfig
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
                    print(f"[StocksConfig.ready] 已注册定时任务: {n}")
            except Exception as exc:
                print(f"[StocksConfig.ready] 同步计划配置失败: {exc}")

            from stocks.scheduler_light import start_scheduler
            if start_scheduler():
                print("[StocksConfig.ready] 轻量调度器已启动")
        except Exception as exc:
            print(f"[StocksConfig.ready] 启动调度器失败: {exc}")
