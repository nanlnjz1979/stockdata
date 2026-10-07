"""数据检查的共享规则（阈值 / 消息 / 状态判定）。

背景：`views/integrity_standardize.py`（查 ClickHouse）与
`views/integrity_csv_check.py`（读 CSV）各自实现了一套「准确性 / 逻辑性 / 格式 /
停牌」四项检查。两套的**阈值与措辞曾经不一致**（例如准确性一边查价格 `<=0`、
另一边查 `<0` 且多一条 `>10000` 上界），容易出现「同一只股票，两个页签结论打架」。

本模块把「规则」抽出来集中定义，两个视图只负责**各自的数据提取**（SQL 或 pandas），
再把算好的计数交给这里的 builder，从而保证阈值、消息、状态判定只有一份。

builder 的入参一律是**已算好的计数/列表**，不关心数据源。
"""

import logging
from datetime import date, timedelta
from typing import Dict, Iterable, List, Optional

logger = logging.getLogger(__name__)

# ---- 阈值（唯一定义处，两个数据源共用）----
PRICE_MIN = 0.0            # 价格必须严格大于 0（非正即异常）
PRICE_MAX = 10000.0        # 超过视为异常高价
PCT_CHANGE_MAX = 0.2       # 单日涨跌幅绝对值超过 20% 视为异常
TURNOVER_MIN = 0.0         # 换手率合理下界
TURNOVER_MAX = 1.0         # 换手率合理上界（100%）
VOLUME_MIN = 0             # 成交量不得为负

STATUS_PASS = 'pass'
STATUS_FAIL = 'fail'
STATUS_WARN = 'warn'


def _result(issues, details, fail_status=STATUS_FAIL):
    """统一的 {status, issues, details} 结构。"""
    return {
        'status': STATUS_PASS if not issues else fail_status,
        'issues': issues,
        'details': details,
    }


def accuracy_result(*, bad_price_count=0, out_of_range_count=0, negative_volume_count=0):
    """准确性：价格非正 / 越界、成交量为负。"""
    issues = []
    details = {}
    if bad_price_count:
        issues.append(f'存在{bad_price_count}条价格异常记录（价格须大于0）')
        details['invalid_price_count'] = bad_price_count
    if out_of_range_count:
        issues.append(f'存在{out_of_range_count}条价格超出合理范围记录（>{PRICE_MAX}）')
        details['out_of_range_price_count'] = out_of_range_count
    if negative_volume_count:
        issues.append(f'存在{negative_volume_count}条成交量为负的记录')
        details['negative_volume_count'] = negative_volume_count
    return _result(issues, details)


def logical_result(*, price_range_count=0, pct_change_count=0):
    """逻辑性：开/收盘价不在 [low, high] 内、涨跌幅超阈值。"""
    issues = []
    details = {}
    if price_range_count:
        issues.append(f'存在{price_range_count}条价格范围异常记录')
        details['price_range_count'] = price_range_count
    if pct_change_count:
        issues.append(f'存在{pct_change_count}条涨跌幅异常记录（超过±{int(PCT_CHANGE_MAX * 100)}%）')
        details['huge_fluctuation_count'] = pct_change_count
    return _result(issues, details)


def format_result(*, missing_count=0, non_numeric_count=0, invalid_date_count=0):
    """格式：必填字段缺失、非数字、无效日期。"""
    issues = []
    details = {}
    if missing_count:
        issues.append(f'存在{missing_count}条必填字段缺失记录')
        details['missing_required_count'] = missing_count
    if non_numeric_count:
        issues.append(f'存在{non_numeric_count}条非数字格式记录')
        details['non_numeric_count'] = non_numeric_count
    if invalid_date_count:
        issues.append(f'date列存在{invalid_date_count}条无效日期记录')
        details['invalid_date_count'] = invalid_date_count
    return _result(issues, details)


def suspension_result(*, suspension_days=None, suspicious_days=None):
    """停牌：疑似停牌日 + 可疑记录（成交量为0但有价格）。状态为 warn。"""
    suspension_days = suspension_days or []
    suspicious_days = suspicious_days or []
    issues = []
    if suspension_days:
        issues.append(f'检测到{len(suspension_days)}个可能的停牌日')
    if suspicious_days:
        issues.append(f'检测到{len(suspicious_days)}个可疑的交易数据记录')
    details = {
        'suspension_days': suspension_days,
        'suspicious_days': suspicious_days,
    }
    return _result(issues, details, fail_status=STATUS_WARN)


def find_suspension_days(trading_days: Iterable[date],
                         calendar: Optional[Dict[date, bool]] = None,
                         ) -> List[str]:
    """在 [min, max] 区间里，找出「应为交易日、但数据里缺失、且前后都有数据」的日期。

    判定交易日以权威日历为准：`calendar` 为 {date: is_open}。日历不可用（None）时
    降级为「周一~周五」的工作日近似——这只在拿不到日历（如纯 CSV 场景）时发生，
    且会在返回值上无法区分，调用方应自行知晓降级的局限。

    Args:
        trading_days: 数据中实际存在的交易日期集合
        calendar: 权威交易日历 {date: is_open}，None 表示不可用（降级为工作日）

    Returns:
        list[str]: 'YYYY-MM-DD' 列表，升序
    """
    days = sorted(set(trading_days))
    if len(days) < 2:
        return []
    start_date, end_date = days[0], days[-1]
    present = set(days)

    def is_open(day: date) -> bool:
        if calendar is not None:
            return bool(calendar.get(day))
        return day.weekday() < 5   # 降级：工作日近似

    suspension: List[str] = []
    cursor = start_date
    while cursor <= end_date:
        if is_open(cursor) and cursor not in present:
            has_prev = any(d < cursor for d in present)
            has_next = any(d > cursor for d in present)
            if has_prev and has_next:
                suspension.append(cursor.strftime('%Y-%m-%d'))
        cursor += timedelta(days=1)
    return suspension


def normalize_days(rows) -> List[date]:
    """把查询返回的日期列（每行取第 0 列）归一成升序去重的 date 列表。

    兼容 datetime、date 与 'YYYY-MM-DD[ HH:MM:SS]' 字符串；无法解析的跳过。
    """
    from datetime import datetime as _dt

    days = []
    for row in rows or []:
        value = row[0]
        if isinstance(value, str):
            try:
                value = _dt.strptime(value.split()[0], '%Y-%m-%d').date()
            except ValueError:
                continue
        elif hasattr(value, 'date'):
            value = value.date()
        if value is not None:
            days.append(value)
    return sorted(set(days))
