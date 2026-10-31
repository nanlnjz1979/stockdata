"""CSV 数据体检接口：启动、进度、历史、可定位明细和导出。"""

from __future__ import annotations

import csv
import json
import logging
from typing import Iterable, List, Tuple

from django.http import HttpResponse
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from stocks.models import IntegrityFinding, IntegrityRun
from stocks.tasks import CsvInspectionTask

logger = logging.getLogger(__name__)


def _run_summary(run: IntegrityRun) -> dict:
    result = CsvInspectionTask.get_inspection_status(run.id)
    snapshot = result.get('data') or {}
    return {
        **snapshot,
        'run_id': run.id,
        'kind': run.kind,
        'trigger': run.trigger,
        'created_at': run.created_at.isoformat() if run.created_at else None,
        'finished_at': snapshot.get('ended_at'),
    }


def _parse_issues(finding: IntegrityFinding) -> List[dict]:
    try:
        value = json.loads(finding.issues or '[]')
    except (TypeError, ValueError):
        return []
    return value if isinstance(value, list) else []


def _filtered_findings(run: IntegrityRun, severity: str = '', rule: str = '',
                       query: str = '') -> List[Tuple[IntegrityFinding, List[dict]]]:
    findings = run.findings.all().order_by('code', 'id')
    query = (query or '').strip().lower()
    if query:
        findings = findings.filter(code__icontains=query) | findings.filter(name__icontains=query)

    filtered = []
    for finding in findings.distinct():
        issues = _parse_issues(finding)
        if severity:
            issues = [item for item in issues if item.get('severity') == severity]
        if rule:
            issues = [item for item in issues if item.get('code') == rule]
        if (severity or rule) and not issues:
            continue
        filtered.append((finding, issues))
    return filtered


def _finding_dict(finding: IntegrityFinding, issues: List[dict]) -> dict:
    return {
        'code': finding.code,
        'name': finding.name,
        'status': finding.status,
        'severity': finding.severity,
        'total_records': finding.total_records,
        'last_date': finding.last_date,
        'issues': issues,
    }


class CsvInspectionStartView(APIView):
    def post(self, request):
        try:
            result = CsvInspectionTask.start_inspection()
        except Exception as exc:
            logger.exception('启动 CSV 体检失败')
            return Response(
                {'success': False, 'message': f'启动 CSV 体检失败: {exc}'},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        code = status.HTTP_200_OK if result.get('started') else status.HTTP_409_CONFLICT
        return Response({'success': bool(result.get('started')), **result}, status=code)


class CsvInspectionCurrentView(APIView):
    def get(self, request):
        return Response(CsvInspectionTask.get_inspection_status(None))


class CsvInspectionStopView(APIView):
    def post(self, request):
        return Response({'success': True, **CsvInspectionTask.stop_inspection()})


class CsvInspectionRunsView(APIView):
    def get(self, request):
        try:
            limit = min(200, max(1, int(request.GET.get('limit', 30))))
        except (TypeError, ValueError):
            limit = 30
        runs = IntegrityRun.objects.filter(
            kind=IntegrityRun.KIND_CSV
        ).order_by('-id')[:limit]
        return Response({'success': True, 'items': [_run_summary(run) for run in runs]})


class CsvInspectionRunDetailView(APIView):
    def get(self, request, run_id):
        run = IntegrityRun.objects.filter(
            pk=run_id, kind=IntegrityRun.KIND_CSV
        ).first()
        if not run:
            return Response(
                {'success': False, 'message': '未找到该次 CSV 体检'},
                status=status.HTTP_404_NOT_FOUND,
            )

        try:
            page = max(1, int(request.GET.get('page', 1)))
            page_size = min(500, max(1, int(request.GET.get('page_size', 50))))
        except (TypeError, ValueError):
            page, page_size = 1, 50

        severity = (request.GET.get('severity') or '').strip()
        if severity not in ('warning', 'failed', 'error', 'skipped'):
            severity = ''
        rule = (request.GET.get('rule') or '').strip()
        query = (request.GET.get('q') or '').strip()

        filtered = _filtered_findings(run, severity=severity, rule=rule, query=query)
        total = len(filtered)
        offset = (page - 1) * page_size
        page_items = filtered[offset:offset + page_size]

        rule_counts = {}
        for finding in run.findings.all().only('issues'):
            for issue in _parse_issues(finding):
                code = issue.get('code')
                if code:
                    rule_counts[code] = rule_counts.get(code, 0) + int(issue.get('count') or 1)

        return Response({
            'success': True,
            'run': _run_summary(run),
            'total': total,
            'page': page,
            'page_size': page_size,
            'items': [_finding_dict(finding, issues) for finding, issues in page_items],
            'rule_counts': rule_counts,
        })


def _export_rows(items: Iterable[Tuple[IntegrityFinding, List[dict]]]):
    for finding, issues in items:
        for issue in issues:
            samples = issue.get('samples') or [{}]
            for sample in samples:
                yield [
                    finding.code,
                    finding.name,
                    finding.status,
                    issue.get('severity') or finding.severity,
                    finding.total_records,
                    finding.last_date,
                    issue.get('code') or '',
                    sample.get('row') if sample.get('row') is not None else '',
                    sample.get('field') or '',
                    sample.get('value') or '',
                    sample.get('expected') or '',
                    issue.get('count') or 1,
                    issue.get('message') or '',
                ]


class CsvInspectionRunExportView(APIView):
    def get(self, request, run_id):
        run = IntegrityRun.objects.filter(
            pk=run_id, kind=IntegrityRun.KIND_CSV
        ).first()
        if not run:
            return Response(
                {'success': False, 'message': '未找到该次 CSV 体检'},
                status=status.HTTP_404_NOT_FOUND,
            )

        severity = (request.GET.get('severity') or '').strip()
        rule = (request.GET.get('rule') or '').strip()
        query = (request.GET.get('q') or '').strip()
        filtered = _filtered_findings(run, severity=severity, rule=rule, query=query)

        response = HttpResponse(content_type='text/csv; charset=utf-8')
        response['Content-Disposition'] = f'attachment; filename="csv_inspection_{run_id}.csv"'
        response.write('\ufeff')
        writer = csv.writer(response)
        writer.writerow([
            '股票代码', '股票名称', '文件状态', '严重度', '记录数', '最新日期',
            '规则', '样例行', '字段', '原值', '期望', '命中数', '说明',
        ])
        writer.writerows(_export_rows(filtered))
        return response
