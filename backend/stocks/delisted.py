"""退市登记的服务层：校验、事务、乐观锁与审计事件。

HTTP 视图和管理命令都通过这里写入，避免两套状态机与审计语义漂移。
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime
from urllib.parse import urlsplit

from django.db import IntegrityError, transaction

from stocks.models import DelistedStock, DelistedStockEvent

VALID_MARKETS = {'sh', 'sz', 'bj'}
VALID_REASONS = {'par_value', 'merger', 'voluntary', 'other'}
CODE_RE = re.compile(r'^\d{6}$')


class DelistedRecord(dict):
    """可 JSON 序列化且兼容属性访问的服务层返回对象。"""

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError as exc:
            raise AttributeError(name) from exc


class DelistedConflict(Exception):
    """可映射为稳定 API 错误码的业务冲突。"""

    def __init__(self, code: str, message: str, details=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}


def _text(payload, key, *, required=False):
    value = payload.get(key)
    if value is None:
        value = ''
    value = str(value).strip()
    if required and not value:
        raise DelistedConflict('invalid_payload', f'{key} 不能为空', {'field': key})
    return value


def _operator(payload):
    return _text(payload, 'operator', required=True)


def _parse_date(value, field, *, required=False):
    if value in (None, ''):
        if required:
            raise DelistedConflict('invalid_payload', f'{field} 不能为空', {'field': field})
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.strptime(str(value).strip()[:10], '%Y-%m-%d').date()
    except (TypeError, ValueError):
        raise DelistedConflict(
            'invalid_payload', f'{field} 必须是 YYYY-MM-DD', {'field': field}
        )


def _parse_expected(value):
    if value in (None, ''):
        raise DelistedConflict(
            'invalid_payload', 'expected_updated_at 不能为空',
            {'field': 'expected_updated_at'},
        )
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return parsed.replace(tzinfo=None)
    except (TypeError, ValueError):
        raise DelistedConflict(
            'invalid_payload', 'expected_updated_at 格式无效',
            {'field': 'expected_updated_at'},
        )


def _validate_code(value):
    code = str(value or '').strip()
    if not CODE_RE.fullmatch(code):
        raise DelistedConflict('invalid_payload', '证券代码必须是 6 位数字', {'field': 'code'})
    return code


def _validate_market(value):
    market = str(value or '').strip().lower()
    if market not in VALID_MARKETS:
        raise DelistedConflict('invalid_payload', '市场必须是 sh/sz/bj', {'field': 'market'})
    return market


def _validate_reason(value, *, required=True):
    reason = str(value or '').strip()
    if reason not in VALID_REASONS:
        if required or reason:
            raise DelistedConflict('invalid_payload', '退市原因无效', {'field': 'reason'})
        return ''
    return reason


def _validate_evidence(value, *, required=False):
    evidence_url = str(value or '').strip()
    if not evidence_url:
        if required:
            raise DelistedConflict(
                'invalid_payload', '公告依据不能为空', {'field': 'evidence_url'}
            )
        return ''
    parsed = urlsplit(evidence_url)
    if parsed.scheme not in {'http', 'https'} or not parsed.netloc:
        raise DelistedConflict(
            'invalid_payload', '公告依据必须是 http/https 链接',
            {'field': 'evidence_url'},
        )
    return evidence_url


def _validate_note(value, *, required=True):
    note = str(value or '').strip()
    if required and not note:
        raise DelistedConflict('invalid_payload', '核验说明不能为空', {'field': 'note'})
    return note


def _serialize(item: DelistedStock):
    return DelistedRecord({
        'code': item.code,
        'name': item.name,
        'market': item.market,
        'status': item.status,
        'status_label': item.get_status_display(),
        'last_trade_date': item.last_trade_date.isoformat() if item.last_trade_date else None,
        'delist_date': item.delist_date.isoformat() if item.delist_date else None,
        'reason': item.reason,
        'reason_label': item.get_reason_display() if item.reason else '',
        'note': item.note,
        'source': item.source,
        'evidence_url': item.evidence_url,
        'created_by': item.created_by,
        'updated_by': item.updated_by,
        'created_at': item.created_at.isoformat() if item.created_at else None,
        'updated_at': item.updated_at.isoformat() if item.updated_at else None,
    })


def _event(
    *, code, action, from_status, to_status, operator, note='', evidence_url='',
    changed_fields=None,
):
    DelistedStockEvent.objects.create(
        code=code,
        action=action,
        from_status=from_status or '',
        to_status=to_status or '',
        operator=operator,
        note=note or '',
        evidence_url=evidence_url or '',
        changed_fields=json.dumps(changed_fields or {}, ensure_ascii=False, default=str),
    )


def _changed_fields(before: dict, after: dict):
    ignored = {'updated_at', 'created_at'}
    return {
        key: {'from': before.get(key), 'to': after.get(key)}
        for key in sorted(set(before) | set(after))
        if key not in ignored and before.get(key) != after.get(key)
    }


def create_pending(payload):
    """新建待核验记录；代码重复时返回稳定冲突。"""
    code = _validate_code(payload.get('code'))
    operator = _operator(payload)
    values = {
        'name': _text(payload, 'name', required=True),
        'market': _validate_market(payload.get('market')),
        'status': DelistedStock.STATUS_PENDING,
        'last_trade_date': _parse_date(
            payload.get('last_trade_date'), 'last_trade_date', required=True
        ),
        'delist_date': _parse_date(payload.get('delist_date'), 'delist_date'),
        'reason': _validate_reason(payload.get('reason'), required=True),
        'note': _validate_note(payload.get('note'), required=True),
        'source': payload.get('source') or DelistedStock.SOURCE_MANUAL,
        'evidence_url': _validate_evidence(payload.get('evidence_url'), required=True),
        'created_by': operator,
        'updated_by': operator,
    }
    if values['source'] not in {DelistedStock.SOURCE_MANUAL, DelistedStock.SOURCE_CANDIDATE}:
        raise DelistedConflict(
            'invalid_payload', '登记来源无效', {'field': 'source'}
        )

    try:
        with transaction.atomic():
            item = DelistedStock.objects.create(code=code, **values)
            snapshot = _serialize(item)
            _event(
                code=code,
                action=DelistedStockEvent.ACTION_CREATED,
                from_status='',
                to_status=item.status,
                operator=operator,
                note=item.note,
                evidence_url=item.evidence_url,
                changed_fields={'created': {'from': None, 'to': snapshot}},
            )
    except IntegrityError as exc:
        if DelistedStock.objects.filter(code=code).exists():
            raise DelistedConflict(
                'duplicate_code', '该证券已有登记记录', {'code': code}
            ) from exc
        raise
    return _serialize(item)


def update_pending(code, payload):
    """修改 pending，或把 revoked 重新登记为 pending。"""
    code = _validate_code(code)
    operator = _operator(payload)
    expected = _parse_expected(payload.get('expected_updated_at'))

    with transaction.atomic():
        try:
            item = DelistedStock.objects.select_for_update().get(code=code)
        except DelistedStock.DoesNotExist as exc:
            raise DelistedConflict('not_found', '登记记录不存在', {'code': code}) from exc

        if item.updated_at != expected:
            raise DelistedConflict(
                'stale_record', '该记录已被其他操作更新，请重新载入后重试',
                {'expected_updated_at': item.updated_at.isoformat()},
            )
        if item.status not in {DelistedStock.STATUS_PENDING, DelistedStock.STATUS_REVOKED}:
            raise DelistedConflict(
                'stale_record', '已确认记录不能原地编辑，请先撤销',
                {'status': item.status},
            )

        before = _serialize(item)
        merged = {
            'name': payload.get('name', item.name),
            'market': payload.get('market', item.market),
            'last_trade_date': payload.get('last_trade_date', item.last_trade_date),
            'delist_date': payload.get('delist_date', item.delist_date),
            'reason': payload.get('reason', item.reason),
            'note': payload.get('note', item.note),
            'evidence_url': payload.get('evidence_url', item.evidence_url),
        }
        item.name = _text(merged, 'name', required=True)
        item.market = _validate_market(merged['market'])
        item.last_trade_date = _parse_date(
            merged['last_trade_date'], 'last_trade_date', required=True
        )
        item.delist_date = _parse_date(merged['delist_date'], 'delist_date')
        item.reason = _validate_reason(merged['reason'], required=True)
        item.note = _validate_note(merged['note'], required=True)
        item.evidence_url = _validate_evidence(merged['evidence_url'], required=True)
        item.status = DelistedStock.STATUS_PENDING
        item.updated_by = operator
        item.save()

        after = _serialize(item)
        _event(
            code=code,
            action=DelistedStockEvent.ACTION_UPDATED,
            from_status=before['status'],
            to_status=after['status'],
            operator=operator,
            note=item.note,
            evidence_url=item.evidence_url,
            changed_fields=_changed_fields(before, after),
        )
    return _serialize(item)


def confirm_delisted(code, payload):
    """确认已有 pending 记录，要求显式核验与乐观锁。"""
    code = _validate_code(code)
    operator = _operator(payload)
    if payload.get('acknowledged') is not True:
        raise DelistedConflict(
            'invalid_payload', '必须勾选已核对公告', {'field': 'acknowledged'}
        )
    expected = _parse_expected(payload.get('expected_updated_at'))

    with transaction.atomic():
        try:
            item = DelistedStock.objects.select_for_update().get(code=code)
        except DelistedStock.DoesNotExist as exc:
            raise DelistedConflict('not_found', '登记记录不存在', {'code': code}) from exc

        if item.updated_at != expected:
            raise DelistedConflict(
                'stale_record', '该记录已被其他操作更新，请重新载入后重试',
                {'expected_updated_at': item.updated_at.isoformat()},
            )
        if item.status != DelistedStock.STATUS_PENDING:
            raise DelistedConflict(
                'stale_record', '只有待核验记录可以确认',
                {'status': item.status},
            )

        before = _serialize(item)
        last_trade_value = payload.get('last_trade_date')
        if last_trade_value in (None, ''):
            last_trade_value = item.last_trade_date
        item.last_trade_date = _parse_date(
            last_trade_value, 'last_trade_date', required=True
        )
        delist_value = payload.get('delist_date')
        if delist_value in (None, ''):
            delist_value = item.delist_date
        item.delist_date = _parse_date(delist_value, 'delist_date')
        reason_value = payload['reason'] if 'reason' in payload else item.reason
        item.reason = _validate_reason(reason_value, required=True)
        item.evidence_url = _validate_evidence(
            payload.get('evidence_url', item.evidence_url), required=True
        )
        item.note = _validate_note(payload.get('note', item.note), required=True)
        item.status = DelistedStock.STATUS_CONFIRMED
        item.updated_by = operator
        item.save()

        after = _serialize(item)
        _event(
            code=code,
            action=DelistedStockEvent.ACTION_CONFIRMED,
            from_status=before['status'],
            to_status=after['status'],
            operator=operator,
            note=item.note,
            evidence_url=item.evidence_url,
            changed_fields=_changed_fields(before, after),
        )
    return _serialize(item)


def revoke_delisted(code, payload):
    """撤销 pending/confirmed 记录；说明必须能解释背景。"""
    code = _validate_code(code)
    operator = _operator(payload)
    note = _validate_note(payload.get('note'), required=True)
    if note.replace(' ', '').replace('\t', '') in {'误操作'}:
        raise DelistedConflict(
            'invalid_payload', '撤销原因不能只写“误操作”', {'field': 'note'}
        )
    expected = _parse_expected(payload.get('expected_updated_at'))

    with transaction.atomic():
        try:
            item = DelistedStock.objects.select_for_update().get(code=code)
        except DelistedStock.DoesNotExist as exc:
            raise DelistedConflict('not_found', '登记记录不存在', {'code': code}) from exc

        if item.updated_at != expected:
            raise DelistedConflict(
                'stale_record', '该记录已被其他操作更新，请重新载入后重试',
                {'expected_updated_at': item.updated_at.isoformat()},
            )
        if item.status not in {DelistedStock.STATUS_PENDING, DelistedStock.STATUS_CONFIRMED}:
            raise DelistedConflict(
                'stale_record', '该记录当前不能撤销', {'status': item.status}
            )

        before = _serialize(item)
        item.status = DelistedStock.STATUS_REVOKED
        item.note = note
        item.updated_by = operator
        item.save()

        after = _serialize(item)
        _event(
            code=code,
            action=DelistedStockEvent.ACTION_REVOKED,
            from_status=before['status'],
            to_status=after['status'],
            operator=operator,
            note=note,
            evidence_url=item.evidence_url,
            changed_fields=_changed_fields(before, after),
        )
    return _serialize(item)


def delete_delisted(code, operator, confirm_code=None, dry_run=False):
    """受控硬删除；dry-run 或 confirm_code 精确匹配才允许。"""
    code = _validate_code(code)
    operator = str(operator or '').strip()
    if not operator:
        raise DelistedConflict(
            'invalid_payload', 'operator 不能为空', {'field': 'operator'}
        )

    try:
        item = DelistedStock.objects.get(code=code)
    except DelistedStock.DoesNotExist as exc:
        raise DelistedConflict('not_found', '登记记录不存在', {'code': code}) from exc

    snapshot = _serialize(item)
    if dry_run:
        return {
            'dry_run': True,
            'deleted': False,
            'item': snapshot,
            'confirm_code': code,
        }
    if str(confirm_code or '').strip() != code:
        raise DelistedConflict(
            'confirmation_mismatch', 'confirm_code 必须与证券代码一致',
            {'field': 'confirm_code'},
        )

    with transaction.atomic():
        try:
            locked = DelistedStock.objects.select_for_update().get(code=code)
        except DelistedStock.DoesNotExist as exc:
            raise DelistedConflict('not_found', '登记记录不存在', {'code': code}) from exc
        snapshot = _serialize(locked)
        _event(
            code=code,
            action=DelistedStockEvent.ACTION_DELETED,
            from_status=locked.status,
            to_status='',
            operator=operator,
            note=locked.note,
            evidence_url=locked.evidence_url,
            changed_fields={'deleted': {'from': snapshot, 'to': None}},
        )
        locked.delete()
    return {'dry_run': False, 'deleted': True, 'item': snapshot, 'confirm_code': code}


def _event_serialize(event):
    try:
        changed_fields = json.loads(event.changed_fields or '{}')
    except (TypeError, ValueError):
        changed_fields = {'raw': event.changed_fields}
    return {
        'id': event.pk,
        'code': event.code,
        'action': event.action,
        'from_status': event.from_status,
        'to_status': event.to_status,
        'operator': event.operator,
        'note': event.note,
        'evidence_url': event.evidence_url,
        'changed_fields': changed_fields,
        'created_at': event.created_at.isoformat() if event.created_at else None,
    }


def list_events(code):
    code = _validate_code(code)
    return [
        _event_serialize(event)
        for event in DelistedStockEvent.objects.filter(code=code).order_by('-created_at', '-id')
    ]
