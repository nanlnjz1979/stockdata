"""WSGI 入口：供 gunicorn/uWSGI 等加载 stockserver 应用。"""
import os
from django.core.wsgi import get_wsgi_application
# 根据当前机器逻辑 CPU 数量自动设置最大线程数，提升并发处理效率
import multiprocessing
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'stockserver.settings')
# setdefault：若外部已设置 WSGI_MAX_THREADS 则沿用外部值，不覆盖
os.environ.setdefault('WSGI_MAX_THREADS', str(multiprocessing.cpu_count() * 2 + 1))

application = get_wsgi_application()