"""退市登记管理 API。

候选清单是纯查询：只使用最新尝试为 ``success`` 且代码集合完整的无成交采集日。
候选确认使用签名快照，并在事务内重新计算，防止页面停留期间候选已经变化。
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta

from django.contrib.auth import get_user
from django.core import signing
from django.db import transaction
from django.db.models import Count
from django.utils import timezone as django_timezone
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from global_config.stock_info import StockInfo
from stocks.delisted import (
    DelistedConflict,
    _serialize,
    confirm_delisted,
    create_pending,
    delete_delisted,
    list_events,
    revoke_delisted,
    update_pending,
)
from stocks.models import (
    DelistedStock,
    DelistedStockEvent,
    StockNoTradeDaily,
    StockNoTradeSyncRun,
    StockReviewDismissal,
)
from views.heatmap import _load_json_codes, _run_is_complete, infer_market, load_open_days

logger = logging.getLogger(__name__)

CANDIDATE_SALT = "delisted-candidate-v1"
CANDIDATE_DAYS = 5
CANDIDATE_TOKEN_MAX_AGE = timedelta(hours=24)
ALLOWED_PAGE_SIZES = {20, 50, 100}
ALLOWED_SORTS = {"updated_at", "-updated_at"}
ALLOWED_STATUSES = {"pending", "confirmed", "revoked"}
ALLOWED_MARKETS = {"sh", "sz", "bj"}
ALLOWED_REASONS = {"par_value", "merger", "voluntary", "other"}
ALLOWED_DISMISSAL_DAYS = {7, 30, 90}
CODE_RE = re.compile(r"^\d{6}$")
HISTORY_WINDOW_DAYS = 365 * 3


def _today():
    """返回上海时区的当天日期。

    项目设置 ``USE_TZ = False``，此时 ``django.utils.timezone.localdate()`` 会对
    naive datetime 调用 ``localtime()`` 并抛 ``ValueError``，所以这里不能用它。
    ``django_timezone.now()`` 在 ``USE_TZ=False`` 下返回本地时间，直接取日期即可。
    """
    return django_timezone.now().date()


def _parse_date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value in (None, ""):
        return None
    try:
        return datetime.strptime(str(value).strip()[:10], "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return None


def _is_truthy(value):
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _request_payload(request):
    data = getattr(request, "data", None) or {}
    if hasattr(data, "dict"):
        data = data.dict()
    return dict(data)


def _operator(request, payload):
    """优先使用认证身份，只有匿名请求才接受表单 operator。

    DRF 当前只配置 JWT 认证，因此 Django session 登录用户在 ``request.user``
    仍是 AnonymousUser；管理页面同源访问时还要检查底层 HttpRequest.user。
    """
    candidates = [getattr(request, "user", None)]
    underlying = getattr(request, "_request", None)
    if underlying is not None:
        candidates.append(getattr(underlying, "user", None))
        try:
            candidates.append(get_user(underlying))
        except Exception:
            logger.debug("读取 session 用户失败", exc_info=True)
    for user in candidates:
        if user is None or not getattr(user, "is_authenticated", False):
            continue
        username = getattr(user, "get_username", lambda: "")()
        return str(username or getattr(user, "username", "") or "").strip()
    return str(payload.get("operator") or "").strip()


def _with_operator(request, payload):
    payload = dict(payload)
    operator = _operator(request, payload)
    if operator:
        payload["operator"] = operator
    return payload


def _error_response(exc):
    if exc.code == "not_found":
        http_status = status.HTTP_404_NOT_FOUND
    elif exc.code in {"duplicate_code", "stale_record", "candidate_stale"}:
        http_status = status.HTTP_409_CONFLICT
    else:
        http_status = status.HTTP_400_BAD_REQUEST
    return Response(
        {"code": exc.code, "message": exc.message, "details": exc.details},
        status=http_status,
    )


def _validate_code(code):
    value = str(code or "").strip()
    if not CODE_RE.fullmatch(value):
        raise DelistedConflict(
            "invalid_payload", "证券代码必须是 6 位数字", {"field": "code"}
        )
    return value


def _complete_runs_by_market(today):
    """返回每个市场最新尝试为完整 success 的交易日与代码集合。"""
    open_days, calendar_available = load_open_days()
    if not calendar_available or not open_days:
        return {}, {}, {}

    open_by_market = {
        market: sorted(day for day in open_days if day <= today)
        for market in ALLOWED_MARKETS
    }
    all_open = sorted(
        {day for days in open_by_market.values() for day in days}
    )
    if not all_open:
        return open_by_market, {}, {}

    since = today - timedelta(days=HISTORY_WINDOW_DAYS)
    rows = (
        StockNoTradeSyncRun.objects.filter(trade_date__gt=since, trade_date__lte=today)
        .order_by("trade_date", "market", "-attempt_no")
    )
    latest = {}
    for run in rows:
        latest.setdefault((run.trade_date, run.market), run)

    complete = defaultdict(dict)
    for (trade_date, market), run in latest.items():
        if trade_date not in open_by_market.get(market, []):
            continue
        if run.status != StockNoTradeSyncRun.STATUS_SUCCESS or not _run_is_complete(run):
            continue
        complete[market][trade_date] = _load_json_codes(run.expected_codes)
    return open_by_market, complete, dict(latest)


def _latest_coverage_by_market(today):
    _, complete, _ = _complete_runs_by_market(today)
    return {
        market: max(days).isoformat() if days else None
        for market, days in complete.items()
    }


def _candidate_version(code, dates):
    raw = json.dumps(
        {"code": code, "dates": [day.isoformat() for day in sorted(dates)]},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def candidate_token(code, observed_through, version):
    """生成不可猜测的候选快照；服务端确认时会重新计算并精确比对。"""
    observed = _parse_date(observed_through)
    if observed is None:
        raise DelistedConflict("invalid_payload", "observed_through 无效")
    return signing.dumps(
        {
            "code": str(code),
            "observed_through": observed.isoformat(),
            "version": str(version),
        },
        salt=CANDIDATE_SALT,
        compress=True,
    )


def candidate_token_matches(token, candidate):
    """校验候选快照签名及其内容，而不是比较两次签名的随机时间戳。

    ``signing.dumps`` 默认带签名时间；服务端每次重新生成 token 时时间戳可能
    不同，因此不能直接把新 token 与客户端 token 做字符串相等比较。这里先
    验证签名和有效期，再逐项比对代码、观察截止日与候选版本。
    """
    if not token or not candidate:
        return False
    try:
        payload = signing.loads(
            str(token),
            salt=CANDIDATE_SALT,
            max_age=CANDIDATE_TOKEN_MAX_AGE,
        )
    except (signing.BadSignature, TypeError, ValueError):
        return False
    if not isinstance(payload, dict):
        return False
    return (
        str(payload.get("code") or "") == str(candidate.get("code") or "")
        and str(payload.get("observed_through") or "")
        == str(candidate.get("observed_through") or "")
        and str(payload.get("version") or "")
        == str(candidate.get("candidate_version") or "")
    )


def _stock_metadata():
    try:
        stocks = StockInfo.get_all_stocks()
    except Exception:
        logger.exception("读取股票基础信息失败，候选名称回退为代码")
        stocks = []
    metadata = {}
    for stock in stocks or []:
        code = str(stock.get("code") or "").strip()
        if not code:
            continue
        metadata[code] = {
            "name": stock.get("name") or stock.get("company_name") or code,
            "market": infer_market(code),
        }
    return metadata


def _candidate_dates(open_days, complete_days, today):
    """最新开市日起向前取连续完整覆盖；任何缺日都会中止。"""
    usable_open = sorted(day for day in open_days if day <= today)
    if not usable_open or usable_open[-1] not in complete_days:
        return []
    dates = []
    for day in reversed(usable_open):
        if day not in complete_days:
            break
        dates.append(day)
        if len(dates) == CANDIDATE_DAYS:
            break
    return sorted(dates) if len(dates) == CANDIDATE_DAYS else []


def _snapshot_candidates(today=None):
    today = _parse_date(today) or _today()
    open_by_market, complete, latest_runs = _complete_runs_by_market(today)
    metadata = _stock_metadata()

    candidate_sets = {}
    candidate_dates_by_market = {}
    for market, open_days in open_by_market.items():
        dates = _candidate_dates(open_days, complete.get(market, {}), today)
        if not dates:
            continue
        rows = StockNoTradeDaily.objects.filter(
            market=market, trade_date__in=dates
        ).order_by("code", "trade_date")
        counts = Counter()
        latest_row = {}
        for row in rows:
            code = str(row.code or "").strip()
            counts[code] += 1
            latest_row[code] = row
        codes = {code for code, count in counts.items() if count == len(dates)}
        if codes:
            candidate_sets[market] = codes
            candidate_dates_by_market[market] = dates

    all_codes = set().union(*candidate_sets.values()) if candidate_sets else set()
    records = {
        item.code: item
        for item in DelistedStock.objects.filter(code__in=all_codes)
    }
    dismissals = {
        item.code: item
        for item in StockReviewDismissal.objects.filter(
            code__in=all_codes, dismissed_until__gte=today
        )
    }

    items = []
    for market, codes in candidate_sets.items():
        dates = candidate_dates_by_market[market]
        observed_through = dates[-1]
        open_days = [day for day in open_by_market.get(market, []) if day <= observed_through]
        previous_open = open_days[-CANDIDATE_DAYS - 1] if len(open_days) > CANDIDATE_DAYS else None
        for code in sorted(codes):
            record = records.get(code)
            if record is not None and record.status == DelistedStock.STATUS_CONFIRMED:
                continue
            if code in dismissals:
                continue
            version = _candidate_version(code, dates)
            item = {
                "code": code,
                "name": metadata.get(code, {}).get("name") or code,
                "market": market,
                "consecutive_days": len(dates),
                "no_trade_since": dates[0].isoformat(),
                "last_trade_date": previous_open.isoformat() if previous_open else None,
                "observed_through": observed_through.isoformat(),
                "quote_date": observed_through.isoformat(),
                "quote_time": latest_row.get(code).quote_time if latest_row.get(code) else "",
                "coverage_status": "complete",
                "registry_status": record.status if record else "unregistered",
                "record_updated_at": record.updated_at.isoformat() if record else None,
                "candidate_version": version,
                "candidate_token": candidate_token(code, observed_through, version),
            }
            items.append(item)
    items.sort(key=lambda item: (item["observed_through"], item["code"]), reverse=True)
    return items


def list_candidates(today=None):
    """候选纯查询接口，供 API、测试和确认事务共用。"""
    return _snapshot_candidates(today=today)


def _registry_counts(today=None):
    values = dict(
        DelistedStock.objects.values("status")
        .annotate(count=Count("id"))
        .values_list("status", "count")
    )
    return {
        "pending": values.get(DelistedStock.STATUS_PENDING, 0),
        "confirmed": values.get(DelistedStock.STATUS_CONFIRMED, 0),
        "revoked": values.get(DelistedStock.STATUS_REVOKED, 0),
        "candidates": len(list_candidates(today=today)),
    }


def _parse_positive_int(raw, field, default, allowed=None):
    if raw in (None, ""):
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise DelistedConflict(
            "invalid_payload", f"{field} 必须是整数", {"field": field}
        )
    if value < 1 or (allowed is not None and value not in allowed):
        raise DelistedConflict(
            "invalid_payload", f"{field} 取值无效", {"field": field}
        )
    return value


class DelistedListView(APIView):
    def get(self, request):
        try:
            params = request.query_params
            status_value = str(params.get("status") or "").strip()
            market = str(params.get("market") or "").strip().lower()
            reason = str(params.get("reason") or "").strip()
            if status_value and status_value not in ALLOWED_STATUSES:
                raise DelistedConflict("invalid_payload", "status 取值无效")
            if market and market not in ALLOWED_MARKETS:
                raise DelistedConflict("invalid_payload", "market 取值无效")
            if reason and reason not in ALLOWED_REASONS:
                raise DelistedConflict("invalid_payload", "reason 取值无效")

            sort = str(params.get("sort") or "-updated_at")
            if sort not in ALLOWED_SORTS:
                raise DelistedConflict("invalid_payload", "sort 取值无效")
            page_number = _parse_positive_int(params.get("page"), "page", 1)
            page_size = _parse_positive_int(
                params.get("page_size"), "page_size", 50, ALLOWED_PAGE_SIZES
            )

            queryset = DelistedStock.objects.all()
            if status_value:
                queryset = queryset.filter(status=status_value)
            if market:
                queryset = queryset.filter(market=market)
            if reason:
                queryset = queryset.filter(reason=reason)
            q = str(params.get("q") or "").strip()
            if q:
                from django.db.models import Q

                queryset = queryset.filter(Q(code__icontains=q) | Q(name__icontains=q))
            updated_since_raw = str(params.get("updated_since") or "").strip()
            if updated_since_raw:
                updated_since = _parse_date(updated_since_raw)
                if updated_since is None:
                    raise DelistedConflict("invalid_payload", "updated_since 格式无效")
                queryset = queryset.filter(updated_at__date__gte=updated_since)

            total = queryset.count()
            start = (page_number - 1) * page_size
            items = [_serialize(item) for item in queryset.order_by(sort)[start:start + page_size]]
            return Response({
                "items": items,
                "counts": _registry_counts(),
                "page": {"number": page_number, "size": page_size, "total": total},
            })
        except DelistedConflict as exc:
            return _error_response(exc)

    def post(self, request):
        try:
            payload = _with_operator(request, _request_payload(request))
            item = create_pending(payload)
            return Response({"item": item}, status=status.HTTP_201_CREATED)
        except DelistedConflict as exc:
            return _error_response(exc)


class DelistedSummaryView(APIView):
    def get(self, request):
        counts = _registry_counts()
        latest_event = (
            DelistedStockEvent.objects.filter(action=DelistedStockEvent.ACTION_CONFIRMED)
            .order_by("-created_at", "-id")
            .first()
        )
        return Response({
            "counts": counts,
            "last_verified_at": latest_event.created_at.isoformat() if latest_event else None,
            "latest_coverage": _latest_coverage_by_market(_today()),
        })


class DelistedCandidatesView(APIView):
    def get(self, request):
        items = list_candidates()
        latest = [item["observed_through"] for item in items]
        latest_by_market = _latest_coverage_by_market(_today())
        return Response({
            "items": items,
            "count": len(items),
            "latest_complete_date": max(latest) if latest else max(
                (value for value in latest_by_market.values() if value), default=None
            ),
            "latest_coverage": latest_by_market,
        })


class DelistedConfirmView(APIView):
    def post(self, request, code):
        try:
            code = _validate_code(code)
            payload = _with_operator(request, _request_payload(request))
            record = DelistedStock.objects.filter(code=code).first()

            if record is not None:
                if record.status != DelistedStock.STATUS_PENDING:
                    if payload.get("candidate_token"):
                        raise DelistedConflict(
                            "candidate_stale", "候选状态已变化，请刷新候选后重新核验",
                            {"code": code},
                        )
                    raise DelistedConflict(
                        "stale_record", "只有待核验记录可以确认", {"status": record.status}
                    )
                return Response({"item": confirm_delisted(code, payload)})

            if not payload.get("candidate_token"):
                raise DelistedConflict(
                    "invalid_payload", "候选直接确认必须提交 candidate_token",
                    {"field": "candidate_token"},
                )

            with transaction.atomic():
                candidates = list_candidates(today=_today())
                candidate = next((item for item in candidates if item["code"] == code), None)
                if (
                    candidate is None
                    or not candidate_token_matches(
                        payload.get("candidate_token"), candidate
                    )
                    or DelistedStock.objects.filter(code=code).exists()
                ):
                    raise DelistedConflict(
                        "candidate_stale", "候选状态已变化，请刷新候选后重新核验",
                        {"code": code},
                    )

                create_payload = {
                    **payload,
                    "code": code,
                    "name": payload.get("name") or candidate["name"],
                    "market": candidate["market"],
                    "last_trade_date": payload.get("last_trade_date") or candidate["last_trade_date"],
                    "source": DelistedStock.SOURCE_CANDIDATE,
                }
                try:
                    pending = create_pending(create_payload)
                    item = confirm_delisted(
                        code,
                        {**payload, "expected_updated_at": pending["updated_at"]},
                    )
                except DelistedConflict as exc:
                    if exc.code in {"duplicate_code", "stale_record", "not_found"}:
                        raise DelistedConflict(
                            "candidate_stale", "候选状态已变化，请刷新候选后重新核验",
                            {"code": code},
                        ) from exc
                    raise
            return Response({"item": item}, status=status.HTTP_201_CREATED)
        except DelistedConflict as exc:
            return _error_response(exc)


class DelistedRevokeView(APIView):
    def post(self, request, code):
        try:
            payload = _with_operator(request, _request_payload(request))
            return Response({"item": revoke_delisted(code, payload)})
        except DelistedConflict as exc:
            return _error_response(exc)


class DelistedIgnoreView(APIView):
    def post(self, request, code):
        try:
            code = _validate_code(code)
            payload = _with_operator(request, _request_payload(request))
            try:
                days = int(payload.get("days", 30))
            except (TypeError, ValueError):
                raise DelistedConflict("invalid_payload", "days 必须是整数", {"field": "days"})
            if days not in ALLOWED_DISMISSAL_DAYS:
                raise DelistedConflict(
                    "invalid_payload", "忽略天数只支持 7 / 30 / 90",
                    {"field": "days"},
                )
            note = str(payload.get("note") or "").strip()
            operator = str(payload.get("operator") or "").strip()
            if not note:
                raise DelistedConflict("invalid_payload", "忽略原因不能为空", {"field": "note"})
            if not operator:
                raise DelistedConflict("invalid_payload", "operator 不能为空", {"field": "operator"})
            candidates = list_candidates(today=_today())
            if not any(item["code"] == code for item in candidates):
                raise DelistedConflict("not_found", "候选不存在或已失效", {"code": code})
            dismissed_until = _today() + timedelta(days=days)
            with transaction.atomic():
                dismissal = (
                    StockReviewDismissal.objects.select_for_update()
                    .filter(code=code)
                    .first()
                )
                if dismissal is None:
                    dismissal = StockReviewDismissal.objects.create(
                        code=code,
                        dismissed_until=dismissed_until,
                        note=note,
                        created_by=operator,
                        updated_by=operator,
                    )
                else:
                    dismissal.dismissed_until = dismissed_until
                    dismissal.note = note
                    dismissal.updated_by = operator
                    dismissal.save(
                        update_fields=[
                            "dismissed_until",
                            "note",
                            "updated_by",
                            "updated_at",
                        ]
                    )
            return Response({
                "code": code,
                "dismissed_until": dismissal.dismissed_until.isoformat(),
                "note": dismissal.note,
            })
        except DelistedConflict as exc:
            return _error_response(exc)


class DelistedEventsView(APIView):
    def get(self, request, code):
        try:
            code = _validate_code(code)
            items = list_events(code)
            if not items and not DelistedStock.objects.filter(code=code).exists():
                raise DelistedConflict("not_found", "登记记录不存在", {"code": code})
            return Response({"items": items})
        except DelistedConflict as exc:
            return _error_response(exc)


class DelistedDeleteView(APIView):
    def patch(self, request, code):
        try:
            payload = _with_operator(request, _request_payload(request))
            return Response({"item": update_pending(code, payload)})
        except DelistedConflict as exc:
            return _error_response(exc)

    def delete(self, request, code):
        try:
            params = request.query_params
            payload = _request_payload(request)
            operator = _operator(request, {**payload, **params})
            dry_run = _is_truthy(params.get("dry_run") or payload.get("dry_run"))
            confirm_code = params.get("confirm_code") or payload.get("confirm_code")
            return Response(
                delete_delisted(
                    code,
                    operator=operator,
                    confirm_code=confirm_code,
                    dry_run=dry_run,
                )
            )
        except DelistedConflict as exc:
            return _error_response(exc)
