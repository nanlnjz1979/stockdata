"""数据巡检接口（批量巡检的启动/进度/历史/趋势/导出）。

把原先前端逐股轮询的检查搬到服务端：一次运行落库 `IntegrityRun` +
`IntegrityFinding`，前端只读结果。视图只做参数解析与序列化，检查逻辑在
`stocks/tasks/IntegrityScanTask.py`。

路由：
- POST /api/stocks/integrity/scan/start
- GET  /api/stocks/integrity/scan/status
- GET  /api/stocks/integrity/scan/current
- POST /api/stocks/integrity/scan/stop
- GET  /api/stocks/integrity/runs
- GET  /api/stocks/integrity/runs/<run_id>
- GET  /api/stocks/integrity/runs/<run_id>/export
- POST /api/stocks/integrity/runs/<run_id>/repair   （为问题股票生成补数任务，支持 dry_run）
- GET  /api/stocks/integrity/trend
"""

import csv
import json
import logging

from django.http import HttpResponse
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from stocks.models import IntegrityFinding, IntegrityRun
from stocks.tasks import IntegrityScanTask
from stocks.integrity_scan_progress import snapshot_from_run
from stocks import integrity_repair

logger = logging.getLogger(__name__)


def _run_summary(run: IntegrityRun) -> dict:
    snapshot = snapshot_from_run(run)
    return {
        **snapshot,
        'trigger': run.trigger,
        'finished_at': snapshot['ended_at'],
        'created_at': run.created_at.isoformat() if run.created_at else None,
    }


def _finding_dict(finding: IntegrityFinding) -> dict:
    try:
        issues = json.loads(finding.issues) if finding.issues else []
    except json.JSONDecodeError:
        issues = []
    return {
        'code': finding.code,
        'name': finding.name,
        'status': finding.status,
        'severity': finding.severity,
        'total_records': finding.total_records,
        'last_date': finding.last_date,
        'issues': issues,
    }


class IntegrityScanStartView(APIView):
    """启动一次批量巡检。"""

    def post(self, request):
        trigger = (request.data or {}).get('trigger') or IntegrityRun.TRIGGER_MANUAL
        if trigger not in (IntegrityRun.TRIGGER_MANUAL, IntegrityRun.TRIGGER_SCHEDULE):
            trigger = IntegrityRun.TRIGGER_MANUAL
        try:
            result = IntegrityScanTask.start_scan(trigger=trigger)
        except Exception as exc:
            logger.exception("启动巡检失败")
            return Response({'success': False, 'message': f'启动巡检失败: {exc}'},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        code = status.HTTP_200_OK if result.get('started') else status.HTTP_409_CONFLICT
        return Response({'success': result.get('started', False), **result}, status=code)


class IntegrityScanStatusView(APIView):
    """查询某次巡检进度；不带 run_id 时取当前运行。"""

    def get(self, request):
        run_id = request.GET.get('run_id')
        try:
            run_id = int(run_id) if run_id else None
        except (TypeError, ValueError):
            return Response({'success': False, 'message': 'run_id 非法'},
                            status=status.HTTP_400_BAD_REQUEST)
        return Response(IntegrityScanTask.get_scan_status(run_id))


class IntegrityScanCurrentView(APIView):
    """当前运行（页面刷新后恢复进度条）。"""

    def get(self, request):
        return Response(IntegrityScanTask.get_scan_status(None))


class IntegrityScanStopView(APIView):
    """请求停止当前巡检。"""

    def post(self, request):
        return Response({'success': True, **IntegrityScanTask.stop_scan()})


class IntegrityRunsView(APIView):
    """历史运行列表。"""

    def get(self, request):
        try:
            limit = min(200, max(1, int(request.GET.get('limit', 30))))
        except (TypeError, ValueError):
            limit = 30
        runs = IntegrityRun.objects.filter(
            kind=IntegrityRun.KIND_MARKET
        ).order_by('-id')[:limit]
        return Response({'success': True, 'items': [_run_summary(r) for r in runs]})


class IntegrityRunDetailView(APIView):
    """单次运行汇总 + 分页问题明细。"""

    def get(self, request, run_id):
        run = IntegrityRun.objects.filter(
            pk=run_id, kind=IntegrityRun.KIND_MARKET
        ).first()
        if not run:
            return Response({'success': False, 'message': '未找到该次巡检'},
                            status=status.HTTP_404_NOT_FOUND)

        try:
            page = max(1, int(request.GET.get('page', 1)))
            page_size = min(500, max(1, int(request.GET.get('page_size', 50))))
        except (TypeError, ValueError):
            page, page_size = 1, 50

        severity = (request.GET.get('severity') or '').strip()
        findings = run.findings.all().order_by('code')
        if severity in (
            IntegrityFinding.SEVERITY_WARNING,
            IntegrityFinding.SEVERITY_FAILED,
            IntegrityFinding.SEVERITY_INFO,
        ):
            findings = findings.filter(severity=severity)

        total = findings.count()
        offset = (page - 1) * page_size
        items = [_finding_dict(f) for f in findings[offset:offset + page_size]]

        return Response({
            'success': True,
            'run': _run_summary(run),
            'total': total,
            'page': page,
            'page_size': page_size,
            'items': items,
        })


class IntegrityRunExportView(APIView):
    """导出某次运行的问题明细为 CSV。"""

    def get(self, request, run_id):
        run = IntegrityRun.objects.filter(
            pk=run_id, kind=IntegrityRun.KIND_MARKET
        ).first()
        if not run:
            return Response({'success': False, 'message': '未找到该次巡检'},
                            status=status.HTTP_404_NOT_FOUND)

        response = HttpResponse(content_type='text/csv; charset=utf-8')
        response['Content-Disposition'] = f'attachment; filename="integrity_run_{run_id}.csv"'
        # 前置 BOM，Excel 打开中文不乱码
        response.write('﻿')
        writer = csv.writer(response)
        writer.writerow(['股票代码', '股票名称', '状态', '严重度', '记录数', '最新日期', '问题'])
        for finding in run.findings.all().order_by('code'):
            issues = _finding_dict(finding)['issues']
            issue_text = '; '.join(i.get('message', '') for i in issues if isinstance(i, dict))
            writer.writerow([
                finding.code, finding.name, finding.status, finding.severity,
                finding.total_records, finding.last_date, issue_text,
            ])
        return response


class IntegrityRunRepairView(APIView):
    """为某次运行的问题股票生成补数任务（走既有下载链路，不直改库）。

    请求体可选：`{"dry_run": true, "codes": ["600000", ...]}`。
    默认 dry_run=true（只预览），需显式传 false 才真正入队。
    """

    def post(self, request, run_id):
        run = IntegrityRun.objects.filter(
            pk=run_id, kind=IntegrityRun.KIND_MARKET
        ).first()
        if not run:
            return Response({'success': False, 'message': '未找到该次巡检'},
                            status=status.HTTP_404_NOT_FOUND)

        payload = request.data or {}
        raw_dry = payload.get('dry_run', request.GET.get('dry_run', 'true'))
        dry_run = str(raw_dry).lower() not in ('0', 'false', 'no', '')
        codes = payload.get('codes')
        if codes is not None and not isinstance(codes, list):
            return Response({'success': False, 'message': 'codes 必须是数组'},
                            status=status.HTTP_400_BAD_REQUEST)

        try:
            result = integrity_repair.build_repair_tasks(run, dry_run=dry_run, codes=codes)
            sw_index_repair = {
                'started': False,
                'dates': result.get('sw_index_missing_dates') or [],
                'message': '预览：确认后才会启动申万缺口修复',
            }
            if not dry_run and result.get('sw_index_repair_required'):
                from stocks.tasks import sw_akshare_update

                sw_index_repair = sw_akshare_update.start_gap_repair(
                    result.get('sw_index_missing_dates') or []
                )
        except Exception as exc:
            logger.exception("[修复] 生成补数任务失败")
            return Response({'success': False, 'message': f'生成补数任务失败: {exc}'},
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)

        verb = '将生成' if result['dry_run'] else '已生成'
        suspended = result.get('skipped_suspended') or 0
        suffix = f"，跳过停牌 {suspended} 只" if suspended else ''
        sw_suffix = ''
        if result.get('sw_index_repair_required'):
            sw_suffix = f"；申万缺口：{sw_index_repair.get('message', '待处理')}"
        return Response({
            'success': True,
            'message': f"{verb} {result['generated']} 个补数任务{suffix}{sw_suffix}",
            'sw_index_repair': sw_index_repair,
            **result,
        })


class IntegrityTrendView(APIView):
    """近 N 次运行的通过率趋势。"""

    def get(self, request):
        try:
            days = min(365, max(1, int(request.GET.get('days', 30))))
        except (TypeError, ValueError):
            days = 30

        runs = IntegrityRun.objects.filter(
            kind=IntegrityRun.KIND_MARKET
        ).order_by('-id')[:days]
        items = []
        for run in reversed(list(runs)):  # 时间正序，便于画图
            checked = run.checked or 0
            items.append({
                'run_id': run.id,
                'created_at': run.created_at.isoformat() if run.created_at else None,
                'total': run.total,
                'checked': checked,
                'passed': run.passed,
                'warning': run.warning,
                'failed': run.failed,
                'pass_rate': round((run.passed / checked * 100), 2) if checked else 0,
            })
        return Response({'success': True, 'items': items})
