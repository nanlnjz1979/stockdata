"""服务端 CSV 数据体检任务。

一次读取同时完成格式标准化和异常规则检查，避免前端逐文件请求和重复扫盘。
worker 只做文件计算，SQLite 写入由主线程批量完成，进度快照供前端恢复展示。
"""

from __future__ import annotations

import json
import logging
import math
import threading
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

from django.utils import timezone

from stocks.csv_inspection import clear_adjust_factor_cache, inspect_csv_file

logger = logging.getLogger(__name__)

DEFAULT_CSV_WORKERS = 4
FINDING_FLUSH_BATCH = 200
ERROR_FAIL_RATIO = 0.1

STAGE_PREPARING = 'preparing'
STAGE_SCANNING = 'scanning'
STAGE_SUMMARIZING = 'summarizing'
STAGE_DONE = 'done'

STAGE_LABELS = {
    STAGE_PREPARING: '准备文件',
    STAGE_SCANNING: '读取、标准化与异常检查',
    STAGE_SUMMARIZING: '汇总结果',
    STAGE_DONE: '已完成',
}

_ctrl = {
    'thread': None,
    'stop_event': threading.Event(),
    'lock': threading.Lock(),
    'state': {
        'run_id': None,
        'running': False,
        'stopping': False,
        'status': 'queued',
        'stage': STAGE_PREPARING,
        'stage_started_at': None,
        'stage_timings': {},
        'started_at': None,
        'ended_at': None,
        'total': 0,
        'checked': 0,
        'passed': 0,
        'warning': 0,
        'failed': 0,
        'errors': 0,
        'skipped': 0,
        'format_ok': 0,
        'total_records': 0,
        'standardized_records': 0,
        'normalized_fields': {'header': 0, 'code': 0, 'date': 0, 'numeric': 0},
        'current_file': '',
        'message': '空闲',
    },
}


def _default_data_dir() -> Path:
    """优先使用配置目录，未配置时回退到 backend/data/daily。"""
    backend_root = Path(__file__).resolve().parents[2]
    fallback = backend_root / 'data' / 'daily'
    try:
        from global_config.file_config import FileConfig

        configured = FileConfig.get('csv_data_dir')
    except Exception as exc:
        logger.warning('[CSV体检] 读取 csv_data_dir 配置失败: %s', exc)
        return fallback
    if not configured:
        return fallback
    root = Path(str(configured)).expanduser()
    if not root.is_absolute():
        root = backend_root / root
    return root


def _as_datetime(value) -> Optional[datetime]:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except (TypeError, ValueError):
        return None


def _elapsed_seconds(started_at, ended_at=None) -> Optional[int]:
    started = _as_datetime(started_at)
    if not started:
        return None
    ended = _as_datetime(ended_at) or timezone.now()
    if started.tzinfo is None and ended.tzinfo is not None:
        started = timezone.make_aware(started)
    elif started.tzinfo is not None and ended.tzinfo is None:
        ended = timezone.make_aware(ended)
    return max(0, int((ended - started).total_seconds()))


def _overall_progress(stage: str, checked: int, total: int) -> float:
    if stage == STAGE_PREPARING:
        return 0.0
    if stage == STAGE_SCANNING:
        if total <= 0:
            return 8.0
        return round(8.0 + min(87.0, checked / total * 87.0), 1)
    if stage == STAGE_SUMMARIZING:
        return 98.0
    if stage == STAGE_DONE:
        return 100.0
    return 0.0


def _eta_seconds(stage: str, checked: int, total: int, stage_started_at) -> Optional[int]:
    if stage != STAGE_SCANNING or checked < 10 or total <= checked:
        return None
    started = _as_datetime(stage_started_at)
    if not started:
        return None
    elapsed = _elapsed_seconds(started, timezone.now())
    if elapsed is None or elapsed < 3:
        return None
    rate = checked / elapsed
    if rate <= 0:
        return None
    return int(math.ceil((total - checked) / rate))


def _snapshot_from_state(state: dict) -> dict:
    stage = state.get('stage') or STAGE_PREPARING
    status = state.get('status') or 'queued'
    running = bool(state.get('running'))
    total = int(state.get('total') or 0)
    checked = int(state.get('checked') or 0)
    started_at = state.get('started_at')
    ended_at = state.get('ended_at')
    return {
        'run_id': state.get('run_id'),
        'kind': 'csv',
        'running': running,
        'stopping': bool(state.get('stopping')),
        'status': status,
        'display_status': status if running or status in ('success', 'stopped', 'failed') else 'interrupted',
        'stage': stage,
        'stage_label': STAGE_LABELS.get(stage, stage),
        'stage_progress': (
            round(min(100.0, checked / total * 100), 1)
            if stage == STAGE_SCANNING and total else
            (100.0 if stage == STAGE_DONE else 0.0)
        ),
        'overall_progress': _overall_progress(stage, checked, total),
        'total': total,
        'checked': checked,
        'passed': int(state.get('passed') or 0),
        'warning': int(state.get('warning') or 0),
        'failed': int(state.get('failed') or 0),
        'errors': int(state.get('errors') or 0),
        'skipped': int(state.get('skipped') or 0),
        'format_ok': int(state.get('format_ok') or 0),
        'total_records': int(state.get('total_records') or 0),
        'standardized_records': int(state.get('standardized_records') or 0),
        'normalized_fields': state.get('normalized_fields') or {},
        'current_file': state.get('current_file') or '',
        'workers': int(state.get('workers') or 0),
        'data_dir': state.get('data_dir') or '',
        'rules_version': int(state.get('rules_version') or 1),
        'started_at': _as_datetime(started_at).isoformat() if _as_datetime(started_at) else None,
        'ended_at': _as_datetime(ended_at).isoformat() if _as_datetime(ended_at) else None,
        'stage_started_at': (
            _as_datetime(state.get('stage_started_at')).isoformat()
            if _as_datetime(state.get('stage_started_at')) else None
        ),
        'elapsed_seconds': _elapsed_seconds(started_at, ended_at),
        'eta_seconds': _eta_seconds(stage, checked, total, state.get('stage_started_at')) if running else None,
        'message': state.get('message') or STAGE_LABELS.get(stage, ''),
        'stage_timings': state.get('stage_timings') or {},
    }


def _transition_stage(stage: str, status: Optional[str] = None, message: Optional[str] = None,
                      **updates) -> None:
    now = timezone.now()
    with _ctrl['lock']:
        state = _ctrl['state']
        previous = state.get('stage')
        timings = dict(state.get('stage_timings') or {})
        if previous and previous in timings and not timings[previous].get('ended_at'):
            timings[previous] = {**timings[previous], 'ended_at': now.isoformat()}
        timings.setdefault(stage, {'started_at': now.isoformat(), 'ended_at': None})
        state.update(updates)
        state.update({
            'stage': stage,
            'stage_started_at': now,
            'stage_timings': timings,
            'message': message or STAGE_LABELS.get(stage, stage),
        })
        if status:
            state['status'] = status


def _finish_state(status: str, message: str) -> dict:
    now = timezone.now()
    with _ctrl['lock']:
        state = _ctrl['state']
        previous = state.get('stage')
        timings = dict(state.get('stage_timings') or {})
        if previous and previous in timings and not timings[previous].get('ended_at'):
            timings[previous] = {**timings[previous], 'ended_at': now.isoformat()}
        state.update({
            'running': False,
            'stopping': False,
            'status': status,
            'ended_at': now,
            'message': message,
            'stage_timings': timings,
        })
        return {
            'stage': state.get('stage') or STAGE_SCANNING,
            'stage_timings': timings,
            'ended_at': now,
            'started_at': state.get('started_at'),
        }


def _load_name_map() -> Dict[str, str]:
    try:
        from global_config.stock_info import StockInfo

        stocks = StockInfo.get_all_stocks() or []
        return {
            str(stock.get('code')): stock.get('company_name') or ''
            for stock in stocks if stock.get('code')
        }
    except Exception as exc:
        logger.warning('[CSV体检] 股票名称映射不可用: %s', exc)
        return {}


def _load_suspension_dates(codes: set) -> Dict[str, set]:
    """预加载 2020 年后确认停牌的 ``{code: {YYYY-MM-DD}}``，供零成交量核验。

    在主线程一次查完再分发给 worker：worker 线程不需要各自开数据库连接。
    读取失败只降级为空映射（零成交量照常报），不能让体检中断。
    """
    try:
        from stocks.models import StockSuspension

        rows = (
            StockSuspension.objects
            .filter(
                source__in=StockSuspension.CONFIRMED_SOURCES,
                trade_date__gte='2020-01-01',
            )
            .values_list('code', 'trade_date')
        )
        result: Dict[str, set] = {}
        for code, day in rows:
            code = str(code)
            if code in codes:
                result.setdefault(code, set()).add(day.isoformat())
        return result
    except Exception as exc:  # noqa: BLE001
        logger.warning('[CSV体检] 读取确认停牌事实失败，零成交量核验未生效: %s', exc)
        return {}


def _finding_from_result(code: str, name: str, result: dict) -> dict:
    status = result.get('status') or 'check_error'
    if status == 'failed':
        severity = 'failed'
    elif status == 'warning':
        severity = 'warning'
    elif status == 'check_error':
        severity = 'error'
    else:
        severity = 'skipped'
    return {
        'code': code,
        'name': name,
        'status': status,
        'severity': severity,
        'total_records': int(result.get('total_records') or 0),
        'last_date': result.get('last_date') or '',
        'issues': result.get('issues') or [],
    }


def _persist_findings(run_id: int, findings: List[dict]) -> None:
    if not findings:
        return
    from stocks.models import IntegrityFinding

    IntegrityFinding.objects.bulk_create([
        IntegrityFinding(
            run_id=run_id,
            code=item['code'],
            name=item.get('name') or '',
            status=item['status'],
            severity=item['severity'],
            total_records=item.get('total_records') or 0,
            last_date=item.get('last_date') or '',
            issues=json.dumps(item.get('issues') or [], ensure_ascii=False),
        )
        for item in findings
    ])


def run_csv_inspection(data_dir=None, workers: int = DEFAULT_CSV_WORKERS,
                       stop_event: Optional[threading.Event] = None,
                       run=None):
    """同步执行一次 CSV 体检，返回已落库的 ``IntegrityRun``。"""
    from stocks.models import IntegrityRun

    root = Path(data_dir) if data_dir else _default_data_dir()
    # 每轮重置复权因子缓存：因子文件按日更新，长驻进程不能沿用上一轮的旧值。
    clear_adjust_factor_cache()
    run = run or IntegrityRun.objects.create(
        kind=IntegrityRun.KIND_CSV,
        trigger=IntegrityRun.TRIGGER_MANUAL,
        status=IntegrityRun.STATUS_QUEUED,
    )
    run.kind = IntegrityRun.KIND_CSV
    run.status = IntegrityRun.STATUS_RUNNING
    run.started = timezone.now()
    run.save(update_fields=['kind', 'status', 'started'])

    stop_event = stop_event or threading.Event()
    started_at = run.started
    counters = {
        'checked': 0,
        'passed': 0,
        'warning': 0,
        'failed': 0,
        'errors': 0,
        'skipped': 0,
    }
    format_ok = 0
    total_records = 0
    standardized_records = 0
    normalized_fields = {'header': 0, 'code': 0, 'date': 0, 'numeric': 0}
    pending_findings: List[dict] = []
    completed = False
    failure_message = None

    with _ctrl['lock']:
        _ctrl['state'].update({
            'run_id': run.id,
            'running': True,
            'stopping': False,
            'status': IntegrityRun.STATUS_RUNNING,
            'stage': STAGE_PREPARING,
            'stage_started_at': started_at,
            'stage_timings': {
                STAGE_PREPARING: {
                    'started_at': started_at.isoformat(),
                    'ended_at': None,
                }
            },
            'started_at': started_at,
            'ended_at': None,
            'total': 0,
            'message': '正在准备 CSV 文件列表',
            'format_ok': 0,
            'total_records': 0,
            'standardized_records': 0,
            'normalized_fields': {'header': 0, 'code': 0, 'date': 0, 'numeric': 0},
            'current_file': '',
            'workers': max(1, int(workers or DEFAULT_CSV_WORKERS)),
            'data_dir': str(root),
            'rules_version': 1,
            **counters,
        })

    try:
        files = sorted(root.glob('*.csv')) if root.is_dir() else []
        run.total = len(files)
        run.save(update_fields=['total'])
        with _ctrl['lock']:
            _ctrl['state']['total'] = len(files)

        if stop_event.is_set():
            completed = False
        elif not files:
            failure_message = f'目录中没有可检查的 CSV 文件: {root}'
            completed = True
        else:
            _transition_stage(
                STAGE_SCANNING,
                status=IntegrityRun.STATUS_RUNNING,
                message=f'正在读取并检查 CSV（0/{len(files)}）',
            )
            name_map = _load_name_map() if data_dir is None else {}
            suspension_dates = _load_suspension_dates({path.stem for path in files})
            max_workers = max(1, min(int(workers or DEFAULT_CSV_WORKERS), len(files)))

            def inspect_one(path: Path):
                code = path.stem
                try:
                    return code, inspect_csv_file(
                        path, expected_code=code,
                        suspension_dates=suspension_dates.get(code),
                    )
                except Exception as exc:
                    logger.exception('[CSV体检] 文件检查异常 %s', path)
                    return code, {
                        'status': 'check_error',
                        'format_ok': False,
                        'total_records': 0,
                        'last_date': '',
                        'issues': [{
                            'code': 'check_error',
                            'severity': 'error',
                            'category': 'system',
                            'message': f'无法读取: {exc}',
                            'count': 1,
                            'samples': [],
                        }],
                        'normalized_fields': {},
                        'standardized_records': 0,
                    }

            executor = ThreadPoolExecutor(max_workers=max_workers)
            path_iter = iter(files)
            pending = {}
            window_size = max_workers * 2

            def submit_more():
                while not stop_event.is_set() and len(pending) < window_size:
                    try:
                        path = next(path_iter)
                    except StopIteration:
                        return
                    pending[executor.submit(inspect_one, path)] = path

            try:
                submit_more()
                while pending and not stop_event.is_set():
                    done, _ = wait(
                        tuple(pending),
                        timeout=0.5,
                        return_when=FIRST_COMPLETED,
                    )
                    if stop_event.is_set():
                        break
                    for future in done:
                        path = pending.pop(future, None)
                        if path is None:
                            continue
                        try:
                            code, result = future.result()
                        except Exception as exc:
                            code = path.stem
                            logger.exception('[CSV体检] worker 结果异常 %s', path)
                            result = {
                                'status': 'check_error',
                                'format_ok': False,
                                'total_records': 0,
                                'last_date': '',
                                'issues': [{
                                    'code': 'check_error', 'severity': 'error',
                                    'category': 'system', 'message': f'检查异常: {exc}',
                                    'count': 1, 'samples': [],
                                }],
                                'normalized_fields': {},
                                'standardized_records': 0,
                            }

                        counters['checked'] += 1
                        status = result.get('status')
                        if status == 'passed':
                            counters['passed'] += 1
                        elif status == 'warning':
                            counters['warning'] += 1
                        elif status == 'failed':
                            counters['failed'] += 1
                        elif status == 'skipped':
                            counters['skipped'] += 1
                        else:
                            counters['errors'] += 1
                        format_ok += int(bool(result.get('format_ok')))
                        total_records += int(result.get('total_records') or 0)
                        standardized_records += int(result.get('standardized_records') or 0)
                        for key, value in (result.get('normalized_fields') or {}).items():
                            normalized_fields[key] = normalized_fields.get(key, 0) + int(value or 0)

                        if status != 'passed':
                            pending_findings.append(
                                _finding_from_result(code, name_map.get(code, ''), result)
                            )
                        if len(pending_findings) >= FINDING_FLUSH_BATCH:
                            _persist_findings(run.id, pending_findings)
                            pending_findings.clear()

                        with _ctrl['lock']:
                            _ctrl['state'].update(counters)
                            _ctrl['state'].update({
                                'format_ok': format_ok,
                                'total_records': total_records,
                                'standardized_records': standardized_records,
                                'normalized_fields': dict(normalized_fields),
                                'current_file': path.name,
                                'message': (
                                    f'正在读取并检查 CSV（{counters["checked"]}/{len(files)}）'
                                ),
                            })
                        submit_more()
            finally:
                # 有界提交窗口最多留下 workers*2 个任务；停止时取消尚未开始的，
                # 只等待当前正在读取的文件，避免整批排队任务拖慢停止响应。
                for future in pending:
                    future.cancel()
                executor.shutdown(wait=True)

            _persist_findings(run.id, pending_findings)
            pending_findings.clear()
            completed = not stop_event.is_set() and counters['checked'] == len(files)
            if completed:
                _transition_stage(
                    STAGE_SUMMARIZING,
                    status=IntegrityRun.STATUS_RUNNING,
                    message='正在汇总 CSV 体检结果',
                )
    except Exception as exc:
        failure_message = f'CSV 体检执行异常: {exc}'
        logger.exception('[CSV体检] 执行异常: %s', exc)
    finally:
        stopped = stop_event.is_set()
        if stopped:
            final_status = IntegrityRun.STATUS_STOPPED
            finish_message = 'CSV 体检已停止'
        elif failure_message or not completed:
            final_status = IntegrityRun.STATUS_FAILED
            finish_message = failure_message or 'CSV 体检未完成'
        elif counters['errors'] and counters['errors'] > counters['checked'] * ERROR_FAIL_RATIO:
            final_status = IntegrityRun.STATUS_FAILED
            finish_message = 'CSV 体检失败：检查异常比例过高'
        else:
            final_status = IntegrityRun.STATUS_SUCCESS
            finish_message = 'CSV 体检完成'

        if final_status == IntegrityRun.STATUS_SUCCESS:
            _transition_stage(
                STAGE_DONE,
                status=IntegrityRun.STATUS_SUCCESS,
                message=finish_message,
            )
        finished = _finish_state(final_status, finish_message)
        elapsed = _elapsed_seconds(finished['started_at'], finished['ended_at'])
        run.refresh_from_db()
        run.status = final_status
        run.finished = finished['ended_at']
        run.total = len(files) if 'files' in locals() else 0
        run.checked = counters['checked']
        run.passed = counters['passed']
        run.warning = counters['warning']
        run.failed = counters['failed']
        run.errors = counters['errors']
        run.summary = json.dumps({
            'kind': 'csv',
            'final_stage': finished['stage'] if final_status == IntegrityRun.STATUS_SUCCESS else (
                _ctrl['state'].get('stage') or STAGE_SCANNING
            ),
            'stage_timings': finished['stage_timings'],
            'elapsed_seconds': elapsed,
            'failure_message': failure_message,
            'format_ok': format_ok,
            'total_records': total_records,
            'standardized_records': standardized_records,
            'normalized_fields': normalized_fields,
            'current_file': _ctrl['state'].get('current_file') or '',
            'skipped': counters['skipped'],
            'workers': max(1, int(workers or DEFAULT_CSV_WORKERS)),
            'data_dir': str(root),
            'rules_version': 1,
        }, ensure_ascii=False)
        run.save(update_fields=[
            'status', 'finished', 'total', 'checked', 'passed', 'warning',
            'failed', 'errors', 'summary',
        ])
        with _ctrl['lock']:
            _ctrl['thread'] = None
            _ctrl['state'].update(counters)
            _ctrl['state']['status'] = final_status
        logger.info(
            '[CSV体检结束] run=%s status=%s checked=%d passed=%d warning=%d failed=%d errors=%d',
            run.id, final_status, counters['checked'], counters['passed'],
            counters['warning'], counters['failed'], counters['errors'],
        )
    return run


def _snapshot_from_run(run) -> dict:
    try:
        summary = json.loads(run.summary or '{}')
    except (TypeError, ValueError):
        summary = {}
    stage = summary.get('final_stage') or (STAGE_DONE if run.status == 'success' else STAGE_PREPARING)
    state = {
        'run_id': run.id,
        'running': False,
        'stopping': False,
        'status': run.status,
        'stage': stage,
        'stage_started_at': (summary.get('stage_timings') or {}).get(stage, {}).get('started_at'),
        'stage_timings': summary.get('stage_timings') or {},
        'started_at': run.started,
        'ended_at': run.finished,
        'total': run.total,
        'checked': run.checked,
        'passed': run.passed,
        'warning': run.warning,
        'failed': run.failed,
        'errors': run.errors,
        'skipped': summary.get('skipped') or 0,
        'format_ok': summary.get('format_ok') or 0,
        'total_records': summary.get('total_records') or 0,
        'standardized_records': summary.get('standardized_records') or 0,
        'normalized_fields': summary.get('normalized_fields') or {},
        'current_file': summary.get('current_file') or '',
        'workers': summary.get('workers') or 0,
        'data_dir': summary.get('data_dir') or '',
        'rules_version': summary.get('rules_version') or 1,
        'message': summary.get('failure_message') or (
            'CSV 体检完成' if run.status == 'success' else run.status
        ),
    }
    snapshot = _snapshot_from_state(state)
    if run.status == 'success':
        snapshot['display_status'] = 'success'
        snapshot['overall_progress'] = 100.0
    elif run.status in ('queued', 'running'):
        snapshot['display_status'] = 'interrupted'
        snapshot['eta_seconds'] = None
        snapshot['message'] = '运行中断：服务重启或后台任务已结束'
    return snapshot


class CsvInspectionTask:
    """CSV 体检任务入口，供视图和测试调用。"""

    @staticmethod
    def start_inspection() -> dict:
        from stocks.models import IntegrityRun

        with _ctrl['lock']:
            if _ctrl['state'].get('running'):
                return {
                    'started': False,
                    'already_running': True,
                    'run_id': _ctrl['state'].get('run_id'),
                    'message': '已有 CSV 体检在进行中',
                }
            now = timezone.now()
            _ctrl['state'].update({
                'running': True,
                'stopping': False,
                'status': IntegrityRun.STATUS_QUEUED,
                'stage': STAGE_PREPARING,
                'stage_started_at': now,
                'stage_timings': {},
                'started_at': now,
                'ended_at': None,
                'message': 'CSV 体检启动中',
                'total': 0,
                'checked': 0,
                'passed': 0,
                'warning': 0,
                'failed': 0,
                'errors': 0,
                'skipped': 0,
                'format_ok': 0,
                'total_records': 0,
                'standardized_records': 0,
                'normalized_fields': {'header': 0, 'code': 0, 'date': 0, 'numeric': 0},
                'current_file': '',
                'workers': DEFAULT_CSV_WORKERS,
                'data_dir': '',
                'rules_version': 1,
            })

        try:
            run = IntegrityRun.objects.create(
                kind=IntegrityRun.KIND_CSV,
                trigger=IntegrityRun.TRIGGER_MANUAL,
                status=IntegrityRun.STATUS_QUEUED,
            )
            _ctrl['stop_event'].clear()
            with _ctrl['lock']:
                _ctrl['state']['run_id'] = run.id
            thread = threading.Thread(
                target=run_csv_inspection,
                kwargs={'run': run, 'stop_event': _ctrl['stop_event']},
                name=f'csv-inspection-{run.id}',
                daemon=True,
            )
            with _ctrl['lock']:
                _ctrl['thread'] = thread
            thread.start()
        except Exception:
            with _ctrl['lock']:
                _ctrl['state']['running'] = False
                _ctrl['state']['message'] = '空闲'
            raise
        return {'started': True, 'run_id': run.id, 'message': 'CSV 体检已启动'}

    @staticmethod
    def stop_inspection() -> dict:
        with _ctrl['lock']:
            if not _ctrl['state'].get('running'):
                return {'stopped': False, 'message': '当前没有 CSV 体检在进行'}
            _ctrl['state']['stopping'] = True
        _ctrl['stop_event'].set()
        return {'stopped': True, 'message': '已请求停止 CSV 体检'}

    @staticmethod
    def get_inspection_status(run_id: Optional[int] = None) -> dict:
        from stocks.models import IntegrityRun

        with _ctrl['lock']:
            running = bool(_ctrl['state'].get('running'))
            current_run_id = _ctrl['state'].get('run_id')
            state = dict(_ctrl['state'])
        if running and (run_id is None or run_id == current_run_id):
            return {'success': True, 'data': _snapshot_from_state(state)}

        target = None
        if run_id:
            target = IntegrityRun.objects.filter(
                pk=run_id, kind=IntegrityRun.KIND_CSV
            ).first()
        if target is None:
            target = IntegrityRun.objects.filter(
                kind=IntegrityRun.KIND_CSV
            ).order_by('-id').first()
        if target is None:
            return {'success': True, 'data': None}
        return {'success': True, 'data': _snapshot_from_run(target)}
