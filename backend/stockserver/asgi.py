"""ASGI 入口：供 ASGI 服务器（uvicorn/daphne 等）加载 stockserver 应用。"""
import os
from django.core.asgi import get_asgi_application

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'stockserver.settings')

application = get_asgi_application()