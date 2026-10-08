"""stockserver 根路由。

挂载健康检查、Django admin 与业务 API（stocks.urls，前缀 /api/）。
"""
from django.contrib import admin
from django.urls import path, include
from django.http import HttpResponse, JsonResponse


def home_view(request):
    """根路径说明页，仅返回提示文本。"""
    return HttpResponse("Stock Data Server is running. Visit /api/ or /healthz")


def healthz(request):
    """轻量健康检查端点：不触达数据库，返回固定 ok，供负载均衡/探针使用。"""
    return JsonResponse({"status": "ok"})

urlpatterns = [
    path('', home_view),
    path('healthz', healthz),
    path('admin/', admin.site.urls),
    path('api/', include('stocks.urls')),
]