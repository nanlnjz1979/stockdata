"""数据库备份接口。

路由：
- ``GET    /api/backup/list``     列出备份（文件名/时间/大小/状态）
- ``POST   /api/backup/run``      立即创建一份备份
- ``GET    /api/backup/download`` 下载备份（``?name=``）
- ``DELETE /api/backup/delete``   删除备份（``?name=``）

备份内容是 SQLite 元数据库 + ClickHouse 表结构，不含行情数据本身，见
``stocks/backup.py`` 的说明。
"""

import logging

from django.http import FileResponse
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from stocks import backup

logger = logging.getLogger(__name__)


class BackupListView(APIView):
    def get(self, request):
        try:
            return Response({'success': True, 'items': backup.list_backups()})
        except Exception as exc:
            logger.exception('读取备份列表失败')
            return Response({'success': False, 'error': str(exc)},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class BackupRunView(APIView):
    def post(self, request):
        try:
            item = backup.create_backup()
            return Response({'success': True, 'item': item})
        except Exception as exc:
            logger.exception('创建备份失败')
            return Response({'success': False, 'error': str(exc)},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class BackupDownloadView(APIView):
    def get(self, request):
        try:
            path = backup.backup_path(request.query_params.get('name', ''))
        except ValueError as exc:
            return Response({'success': False, 'error': str(exc)},
                            status=status.HTTP_400_BAD_REQUEST)
        return FileResponse(open(path, 'rb'), as_attachment=True, filename=path.name)


class BackupDeleteView(APIView):
    def delete(self, request):
        try:
            backup.delete_backup(request.query_params.get('name', ''))
            return Response({'success': True})
        except ValueError as exc:
            return Response({'success': False, 'error': str(exc)},
                            status=status.HTTP_400_BAD_REQUEST)
        except Exception as exc:
            logger.exception('删除备份失败')
            return Response({'success': False, 'error': str(exc)},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)
