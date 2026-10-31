"""数据集 Manifest 接口。

供管理员核对已发布版本与登记所需字段，以及手动触发一次发布。发布逻辑本身在
``stocks/dataset_auto_publish.py``（每日 07:00 由调度器调用）；这里只是把它接到
界面上，版本号/覆盖区间/质量门禁仍由那段代码推导，不接受人工填参。登记由 Helix
管理员在其平台完成。

端点：

- GET  /api/datasets/versions                       列出已发布版本
- GET  /api/datasets/versions/{id}/{version}        查看某版本 Manifest
- GET  /api/datasets/versions/{id}/{version}/registration
                                                    查看 Helix 登记请求体
- GET  /api/datasets/publish                        查询最近一次发布任务
- POST /api/datasets/publish                        触发一次发布
"""

import logging

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from views.manual_job import ManualJobView
from stocks.dataset_publish import (
    PublishError,
    find_published,
    list_published,
    read_published_manifest,
)
from stocks.manifest_hash import ManifestError
from stocks.dataset_registration import (
    RegistrationExportError,
    export_registration_from_published,
)

logger = logging.getLogger(__name__)

# 复权方式取值；Helix 登记记录按复权方式分条，故接口需校验
ADJUSTMENT_MODES = ("none", "qfq", "hfq")


class DatasetVersionListView(APIView):
    """列出已发布的数据集版本，可按 dataset_id 过滤。"""

    def get(self, request):
        dataset_id = (request.query_params.get("dataset_id") or "").strip() or None
        conn = None
        try:
            conn = get_conn()
            records = list_published(conn, dataset_id)
        except Exception:
            logger.exception("读取数据集版本列表失败")
            return Response(
                {"success": False, "message": "读取版本列表失败"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)

        return Response({
            "success": True,
            "count": len(records),
            "versions": [record.as_dict() for record in records],
        })


class DatasetVersionDetailView(APIView):
    """查看某版本的 Manifest 原文。

    返回的是发布时落盘的 JSON 原文，不是重建结果——hash 覆盖 generatedAt，
    重建会得到不同 hash。
    """

    def get(self, request, dataset_id, version):
        conn = None
        try:
            conn = get_conn()
            record = find_published(conn, dataset_id, version)
            if record is None:
                return Response(
                    {"success": False, "message": f"未找到已发布版本: {dataset_id}@{version}"},
                    status=status.HTTP_404_NOT_FOUND,
                )
            manifest = read_published_manifest(record)
        except (PublishError, ManifestError) as exc:
            # 文件缺失、被篡改或与版本表不一致，属状态冲突而非服务端故障
            return Response(
                {"success": False, "message": str(exc)},
                status=status.HTTP_409_CONFLICT,
            )
        except Exception:
            logger.exception("读取数据集 Manifest 失败 dataset=%s version=%s",
                             dataset_id, version)
            return Response(
                {"success": False, "message": "读取 Manifest 失败"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)

        return Response({
            "success": True,
            "version": record.as_dict(),
            "manifest": manifest,
        })


class DatasetRegistrationView(APIView):
    """查看提交给 Helix 登记所需的请求体。

    可用 ``?adjustment_mode=`` 指定复权方式；不传时沿用生成器的默认推导
    （可执行日线优先 hfq，目录型数据集使用 none），因为 Helix 的登记记录按
    复权方式分条。
    """

    def get(self, request, dataset_id, version):
        adjustment_mode = request.query_params.get("adjustment_mode")
        if adjustment_mode is not None:
            adjustment_mode = adjustment_mode.strip()
            if not adjustment_mode:
                adjustment_mode = None
        if adjustment_mode is not None and adjustment_mode not in ADJUSTMENT_MODES:
            return Response(
                {"success": False,
                 "message": f"adjustment_mode 必须是 {ADJUSTMENT_MODES} 之一"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        conn = None
        try:
            conn = get_conn()
            record = find_published(conn, dataset_id, version)
            if record is None:
                return Response(
                    {"success": False, "message": f"未找到已发布版本: {dataset_id}@{version}"},
                    status=status.HTTP_404_NOT_FOUND,
                )
            manifest = read_published_manifest(record)
            payload = export_registration_from_published(
                record, manifest, adjustment_mode=adjustment_mode
            )
        except RegistrationExportError as exc:
            return Response(
                {"success": False, "message": str(exc)},
                status=status.HTTP_409_CONFLICT,
            )
        except (PublishError, ManifestError) as exc:
            return Response(
                {"success": False, "message": str(exc)},
                status=status.HTTP_409_CONFLICT,
            )
        except Exception:
            logger.exception("导出登记请求体失败 dataset=%s version=%s",
                             dataset_id, version)
            return Response(
                {"success": False, "message": "导出登记请求体失败"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)

        return Response({
            "success": True,
            "endpoint": "POST /api/v1/admin/datasets",
            "note": "登记后仍需在 Helix 调用 publish 接口置为 ready 才能用于回测",
            "request": payload,
        })


# 手动发布走的就是每日自动发布那个入口，TaskRun.func 以此筛选历次记录
PUBLISH_FUNCTION = "stocks.dataset_auto_publish:auto_publish_job"
PUBLISH_TASK_NAME = "手动发布数据集"


class DatasetPublishView(ManualJobView):
    """手动触发一次数据集 Manifest 发布。

    POST ``/api/datasets/publish``  触发
    GET  ``/api/datasets/publish``  查询最近一次（或 ?task_id= 指定）执行记录

    与每日 07:00 的 ``DATASET_AUTO_PUBLISH`` 共用 ``auto_publish_job``：版本号取
    最新完整交易日、覆盖区间与质量门禁都由它推导。补完数据想立刻发版时用，不用
    再去命令行拼 ``publish_dataset`` 的参数。
    """

    job_func = PUBLISH_FUNCTION
    job_name = PUBLISH_TASK_NAME
