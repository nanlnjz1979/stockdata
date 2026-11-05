"""全市场日终快照的查询与手工触发接口。

路由：
- ``GET  /api/stocks/spot-snapshot/batches``      批次列表（默认最近 20 个）
- ``GET  /api/stocks/spot-snapshot/batches/<id>`` 单个批次详情
- ``POST /api/stocks/spot-snapshot/generate``     生成一条快照任务（必须给 target_date）

## 为什么不复用「今日增量闭环」

那张卡片按「任务行 × 单股代码」统计：一条任务对应一只股票，`generated` 数就是
股票数。快照是「一条任务覆盖全市场」，硬塞进去会变成 `generated=1`、`code=-`、
5000 只却无法按代码展开。所以快照单独一套口径，按**批次**展示。

## 为什么不复用 LOAD_TASK_TYPES

``LOAD_TASK_TYPES['stock_daily']`` 指向 `STOCK_Update`，装载器靠它按代码回填
逐股任务的装载状态。改成快照任务会让 `STOCK_Update` 的历史回填失效，因此保持
不动，快照批次通过 manifest 里的 ``load_job_id`` 自己记录关联。
"""

import json
import logging
from datetime import date, datetime

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from stocks import spot_snapshot as snapshot

logger = logging.getLogger(__name__)

DEFAULT_LIMIT = 20
MAX_LIMIT = 200


def _parse_date(value):
    text = str(value or "").strip()
    if not text:
        return None
    for pattern in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, pattern).date()
        except ValueError:
            continue
    return None


def _serialize(manifest, load_jobs):
    """把 manifest 整理成前端要的字段。

    manifest 里存的是排查用的全量信息（含 file_count、page_sizes 等），前端卡片
    只需要摘要；详情接口才返回完整 manifest。
    """
    job_id = str(manifest.get("load_job_id") or "")
    job = load_jobs.get(job_id)
    classification = manifest.get("missing_classification") or {}
    return {
        "batch_id": manifest.get("batch_id"),
        "target_date": manifest.get("target_date"),
        "state": manifest.get("state"),
        "pool_codes": int(manifest.get("pool_codes") or 0),
        "written_codes": int(manifest.get("written_codes") or 0),
        "returned_pool_codes": int(manifest.get("returned_pool_codes") or 0),
        "missing": {
            "no_trade": int(classification.get("no_trade") or 0),
            "not_listed": int(classification.get("not_listed") or 0),
            "delisted": int(classification.get("delisted") or 0),
            "bj_unverifiable": int(classification.get("bj_unverifiable") or 0),
            "unexplained": int(classification.get("unexplained") or 0),
        },
        "price_scale_rejected": len(manifest.get("price_scale_rejected") or []),
        "raw_rows": int(manifest.get("raw_rows") or 0),
        "total_reported": int(manifest.get("total_reported") or 0),
        "quote_date": manifest.get("quote_date") or "",
        "quote_time": manifest.get("quote_time") or "",
        "load_job_id": job_id,
        "load_status": (job.status if job else manifest.get("state") or ""),
        "load_attempts": int(manifest.get("load_attempts") or 0),
        "error_message": manifest.get("error_message") or "",
        "created_at": manifest.get("created_at") or "",
        "updated_at": manifest.get("updated_at") or "",
    }


def _load_jobs(job_ids):
    if not job_ids:
        return {}
    from stocks.models import LoadJob

    return {
        job.job_id: job
        for job in LoadJob.objects.filter(job_id__in=list(job_ids))
    }


class SpotSnapshotBatchListView(APIView):
    """GET：最近若干批次；附带一个汇总，供卡片顶部展示。"""

    def get(self, request):
        try:
            limit = int(request.GET.get("limit") or DEFAULT_LIMIT)
        except (TypeError, ValueError):
            limit = DEFAULT_LIMIT
        limit = max(1, min(limit, MAX_LIMIT))

        target = _parse_date(request.GET.get("target_date"))
        try:
            manifests = snapshot.iter_batches()
        except Exception as exc:  # noqa: BLE001
            logger.exception("[快照] 读取批次失败")
            return Response(
                {"success": False, "error": f"读取批次失败: {exc}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        if target is not None:
            manifests = [
                item for item in manifests
                if item.get("target_date") == target.isoformat()
            ]
        manifests = manifests[:limit]
        jobs = _load_jobs([item.get("load_job_id") for item in manifests if item.get("load_job_id")])
        items = [_serialize(item, jobs) for item in manifests]

        latest = items[0] if items else None
        return Response({
            "success": True,
            "items": items,
            "summary": {
                "batch_count": len(items),
                "latest_target_date": latest["target_date"] if latest else "",
                "latest_state": latest["state"] if latest else "",
                "latest_written": latest["written_codes"] if latest else 0,
                "latest_pool": latest["pool_codes"] if latest else 0,
            },
        })


class SpotSnapshotBatchDetailView(APIView):
    """GET：单个批次的完整 manifest，含缺失明细与价格尺度拒绝清单。"""

    def get(self, request, batch_id: str):
        for manifest in snapshot.iter_batches():
            if manifest.get("batch_id") != batch_id:
                continue
            jobs = _load_jobs([manifest.get("load_job_id")])
            payload = dict(manifest)
            payload.pop("directory", None)
            return Response({
                "success": True,
                "batch": payload,
                "load_job": (
                    {
                        "job_id": jobs[manifest["load_job_id"]].job_id,
                        "status": jobs[manifest["load_job_id"]].status,
                        "stage": jobs[manifest["load_job_id"]].stage,
                        "loaded_rows": jobs[manifest["load_job_id"]].loaded_rows,
                        "error_message": jobs[manifest["load_job_id"]].error_message,
                    }
                    if manifest.get("load_job_id") in jobs else None
                ),
            })
        return Response(
            {"success": False, "error": f"批次不存在: {batch_id}"},
            status=status.HTTP_404_NOT_FOUND,
        )


class SpotSnapshotBatchResetView(APIView):
    """POST：把卡住的批次退回可提交状态，允许重新装载。

    `needs_attention` 是自动重试的终点：恢复器不再扫它，也没有别的入口能把它
    退回可提交状态，于是那一天的快照会永久卡死，只能手工改目录里的
    manifest.json。这里提供显式的复位入口。
    """

    def post(self, request, batch_id: str):
        for manifest in snapshot.iter_batches():
            if manifest.get("batch_id") != batch_id:
                continue
            directory = manifest["directory"]
            try:
                updated = snapshot.reset_batch(directory)
            except snapshot.SpotSnapshotError as exc:
                return Response(
                    {"success": False, "error": str(exc)},
                    status=status.HTTP_400_BAD_REQUEST,
                )
            return Response({
                "success": True,
                "batch_id": batch_id,
                "state": updated.get("state"),
                "message": "批次已复位为待装载，等待恢复器或下一次调度重新提交",
            })
        return Response(
            {"success": False, "error": f"批次不存在: {batch_id}"},
            status=status.HTTP_404_NOT_FOUND,
        )


class SpotSnapshotGenerateView(APIView):
    """POST：生成一条快照任务入队。

    必须显式给 ``target_date``：手工补历史日期时猜错会写脏数据，所以这里不接受
    「默认今天」。调度触发走的是 ``run_config_job``，那条路径由 generate() 自己
    按当天填日期。
    """

    def post(self, request):
        try:
            body = json.loads(request.body or "{}")
        except (TypeError, ValueError):
            return Response(
                {"success": False, "error": "请求体不是合法 JSON"},
                status=status.HTTP_400_BAD_REQUEST,
            )
        target = _parse_date(body.get("target_date"))
        if target is None:
            return Response(
                {"success": False, "error": "必须提供 target_date（YYYY-MM-DD）"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        from stocks.tasks import QtasksOrm
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        orm = QtasksOrm.get_instance()
        task = SpotSnapshotTask(orm)
        try:
            result = task.generate(
                task_type=SpotSnapshotTask.taskID(),
                task_desc=f"全市场日终快照 {target.isoformat()}（手工）",
                params={"target_date": target.isoformat(), "mode": "manual"},
                priority=5,
            )
        except Exception as exc:  # noqa: BLE001
            logger.exception("[快照] 手工生成失败")
            return Response(
                {"success": False, "error": str(exc)},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        if not result.get("generated"):
            return Response({
                "success": True,
                "generated": 0,
                "reason": result.get("reason") or "skipped",
                "message": "未生成任务（非交易日或队列里已有同一天的快照任务）",
            })

        try:
            from stocks.tasks.QueueUpdateTask import _start_queue_update_thread

            _start_queue_update_thread()
        except Exception:  # noqa: BLE001
            logger.exception("[快照] 启动队列失败，任务已入队")

        return Response({
            "success": True,
            "generated": 1,
            "task_id": task.task_id,
            "target_date": target.isoformat(),
            "message": "已生成快照任务并入队",
        })
