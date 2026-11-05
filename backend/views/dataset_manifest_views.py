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

import json
import logging

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from views.manual_job import ManualJobView, serialize_run
from stocks.dataset_publish import (
    PublishError,
    find_published,
    list_published,
    read_published_artifact,
    read_published_manifest,
)
from stocks.dataset_auto_publish import (
    AUTO_PUBLISH_DATASETS,
    published_dataset_catalog,
)
from stocks.csv_archive import DATASET_REGISTRY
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
            artifact = read_published_artifact(record)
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

        # 组合包与 Manifest 共用版本表，按产物类型返回对应正文，避免前端
        # 把 bundle 当成 Manifest 解析而丢失成员信息。
        is_bundle = artifact.get("sourceType") == "dataset_bundle"
        return Response({
            "success": True,
            "version": record.as_dict(),
            "artifactType": "dataset_bundle" if is_bundle else "manifest",
            "manifest": None if is_bundle else artifact,
            "bundle": artifact if is_bundle else None,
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
            artifact = read_published_artifact(record)
            payload = export_registration_from_published(
                record, artifact, adjustment_mode=adjustment_mode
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

    def _dataset_ids(self, request):
        data = request.data if hasattr(request, "data") else {}
        if not hasattr(data, "get") or "dataset_ids" not in data:
            return None
        return data.get("dataset_ids")

    def validation_error(self, request):
        dataset_ids = self._dataset_ids(request)
        if dataset_ids is None:
            return None
        if not isinstance(dataset_ids, list):
            return "dataset_ids 必须是数组"
        if not dataset_ids:
            return "dataset_ids 不能为空"
        allowed = {
            spec["dataset_id"] for spec in AUTO_PUBLISH_DATASETS
        }
        invalid = [
            value for value in dataset_ids
            if not isinstance(value, str) or value not in allowed
        ]
        if invalid:
            return f"包含未知数据集: {invalid}"
        return None

    def job_arguments(self, request):
        dataset_ids = self._dataset_ids(request)
        if dataset_ids is None:
            return [], {}
        return [], {"dataset_ids": dataset_ids}


def _safe_result_summary(result):
    if not result:
        return None
    text = str(result)
    first_line = text.splitlines()[0]
    return first_line[:1000]


def _public_run(run, *, trigger=None):
    payload = serialize_run(run)
    if payload is None:
        return None
    payload["result"] = _safe_result_summary(payload.get("result"))
    if trigger:
        payload["trigger"] = trigger
    if run.started and run.stopped:
        payload["durationMs"] = max(
            0, int((run.stopped - run.started).total_seconds() * 1000),
        )
    else:
        payload["durationMs"] = None
    payload["summary"] = (
        (payload.get("progress") or {}).get("summary") or {}
    )
    return payload


class DatasetOverviewView(APIView):
    """Read-only overview of publish datasets, source datasets and versions."""

    def get(self, request):
        from stocks.models import TaskRun

        catalog = published_dataset_catalog()
        warnings = []
        records = []
        conn = None
        try:
            conn = get_conn()
            records = list_published(conn)
        except Exception as exc:
            logger.warning("读取数据集版本总览失败: %s", exc)
            warnings.append("版本记录暂时无法读取")
        finally:
            if conn is not None:
                put_conn(conn)

        versions_by_dataset = {}
        for record in records:
            versions_by_dataset.setdefault(record.dataset_id, []).append(record)

        active_versions = {}
        latest_success = TaskRun.objects.filter(
            func=PUBLISH_FUNCTION, success=True,
        ).order_by("-id").first()
        if latest_success and latest_success.progress:
            try:
                progress = json.loads(latest_success.progress)
            except (TypeError, ValueError):
                progress = {}
            for dataset in progress.get("datasets", []):
                version = dataset.get("version")
                if version:
                    active_versions[dataset.get("datasetId")] = version

        for item in catalog:
            dataset_records = versions_by_dataset.get(item["dataset_id"], [])
            latest = dataset_records[0] if dataset_records else None
            item.update({
                "versionCount": len(dataset_records),
                "latestVersion": latest.version if latest else None,
                "latestPublishedAt": (
                    latest.published_at.isoformat() if latest else None
                ),
                "activeVersion": active_versions.get(item["dataset_id"]),
            })
            # 组合数据集要展示被冻结的成员版本，成员只来自已落盘的 bundle 原文
            if item.get("kind") == "composite" and latest is not None:
                try:
                    bundle = read_published_artifact(latest)
                except (PublishError, ManifestError):
                    bundle = None
                if isinstance(bundle, dict):
                    item["members"] = bundle.get("members") or []
                    item["bundleHash"] = bundle.get("bundleHash")
                    item["coverageStart"] = (
                        (bundle.get("coverage") or {}).get("start")
                    )
                    item["coverageEnd"] = (
                        (bundle.get("coverage") or {}).get("end")
                    )

        latest_run = TaskRun.objects.filter(
            func=PUBLISH_FUNCTION,
        ).order_by("-id").first()
        return Response({
            "success": True,
            "summary": {
                "publishDatasetCount": len(catalog),
                "sourceDatasetCount": len(DATASET_REGISTRY),
                "versionCount": len(records),
            },
            "datasets": catalog,
            "sources": [
                {
                    "dataset_id": spec.dataset_id,
                    "label": spec.label,
                    "table": spec.table_name,
                }
                for spec in DATASET_REGISTRY.values()
            ],
            "latestRun": _public_run(
                latest_run,
                trigger=(
                    "manual"
                    if latest_run and latest_run.name == PUBLISH_TASK_NAME
                    else "scheduled"
                ),
            ),
            "warnings": warnings,
        })


class DatasetPublishHistoryView(APIView):
    """Return recent publication runs without exposing server tracebacks."""

    STATUS_FILTERS = {
        "queued": {"started__isnull": True, "stopped__isnull": True},
        "running": {"started__isnull": False, "stopped__isnull": True},
        "success": {
            "started__isnull": False, "stopped__isnull": False,
            "success": True,
        },
        "failed": {
            "started__isnull": False, "stopped__isnull": False,
            "success": False,
        },
    }

    def get(self, request):
        from stocks.models import TaskRun

        try:
            limit = int(request.query_params.get("limit", 30))
        except (TypeError, ValueError):
            limit = 30
        limit = min(100, max(1, limit))

        status_filter = (request.query_params.get("status") or "").strip()
        trigger_filter = (request.query_params.get("trigger") or "").strip()
        if status_filter and status_filter not in self.STATUS_FILTERS:
            return Response(
                {"success": False, "message": "未知任务状态筛选"},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if trigger_filter and trigger_filter not in {"manual", "scheduled"}:
            return Response(
                {"success": False, "message": "未知触发方式筛选"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        runs = TaskRun.objects.filter(func=PUBLISH_FUNCTION)
        if status_filter:
            runs = runs.filter(**self.STATUS_FILTERS[status_filter])
        if trigger_filter == "manual":
            runs = runs.filter(name=PUBLISH_TASK_NAME)
        elif trigger_filter == "scheduled":
            runs = runs.exclude(name=PUBLISH_TASK_NAME)
        runs = runs.order_by("-id")[:limit]

        items = []
        for run in runs:
            trigger = (
                "manual" if run.name == PUBLISH_TASK_NAME else "scheduled"
            )
            items.append(_public_run(run, trigger=trigger))
        return Response({
            "success": True,
            "count": len(items),
            "items": items,
        })
