"""单文件 CSV 数据体检规则。

这里只做读取、标准化与规则判定，不改写源文件。每个问题都保留样例行号、字段、
原值和期望约束，前端与导出可以据此直接定位并修复数据。
"""

from __future__ import annotations

import logging
import math
from pathlib import Path
from typing import Dict, Iterable, List, Optional

import pandas as pd

logger = logging.getLogger(__name__)

CANONICAL_COLUMNS = (
    'code',
    'date',
    'open',
    'close',
    'high',
    'low',
    'volume',
    'amount',
    'turnover',
)
NUMERIC_COLUMNS = (
    'open',
    'close',
    'high',
    'low',
    'volume',
    'amount',
    'turnover',
)
PRICE_COLUMNS = ('open', 'close', 'high', 'low')
PRICE_MAX = 10000.0
MAX_SAMPLES_PER_ISSUE = 20
PRICE_JUMP_WARNING_RATIO = 0.5

COLUMN_ALIASES = {
    '股票代码': 'code',
    '证券代码': 'code',
    '交易日期': 'date',
    '日期': 'date',
    '开盘': 'open',
    '开盘价': 'open',
    '收盘': 'close',
    '收盘价': 'close',
    '最高': 'high',
    '最高价': 'high',
    '最低': 'low',
    '最低价': 'low',
    '成交量': 'volume',
    '成交额': 'amount',
    '成交金额': 'amount',
    '换手率': 'turnover',
}


def _issue(code: str, severity: str, category: str, message: str,
           count: int = 1, samples: Optional[List[dict]] = None) -> dict:
    return {
        'code': code,
        'severity': severity,
        'category': category,
        'message': message,
        'count': int(count),
        'samples': samples or [],
    }


def _display_value(value) -> str:
    text = '' if value is None else str(value).strip()
    while len(text) >= 2 and text[0] == text[-1] and text[0] in ('"', "'"):
        text = text[1:-1].strip()
    return text


def _normalize_header(value) -> str:
    text = _display_value(value).lstrip('\ufeff').strip().lower()
    text = text.replace(' ', '').replace('\t', '')
    return COLUMN_ALIASES.get(text, text)


def _normalize_code(value) -> str:
    text = _display_value(value).replace(' ', '')
    if text.endswith('.0'):
        text = text[:-2]
    if text.isdigit() and len(text) < 6:
        text = text.zfill(6)
    return text


def _normalize_date_text(value) -> str:
    text = _display_value(value)
    return text[:10].replace('/', '-')


def _clean_numeric_text(value) -> str:
    text = _display_value(value)
    text = (text.replace('，', ',').replace(',', '')
                .replace('−', '-').replace(' ', ''))
    return text


def _numeric_series(raw: pd.Series) -> pd.Series:
    cleaned = raw.map(_clean_numeric_text)
    percent_mask = cleaned.str.endswith('%', na=False)
    values = pd.to_numeric(cleaned.str.rstrip('%'), errors='coerce').astype(float)
    if percent_mask.any():
        values.loc[percent_mask] = values.loc[percent_mask] / 100.0
    return values


def _mask_rows(mask: pd.Series) -> List[int]:
    return [int(index) for index in mask.fillna(False).to_numpy().nonzero()[0]]


def _sample_rows(df: pd.DataFrame, indices: Iterable[int], field: str,
                 expected: str, dates: Optional[pd.Series] = None) -> List[dict]:
    samples = []
    for index in list(indices)[:MAX_SAMPLES_PER_ISSUE]:
        sample = {
            'row': int(index) + 2,
            'field': field,
            'value': _display_value(df.at[index, field]),
            'expected': expected,
        }
        if dates is not None:
            date_value = dates.at[index]
            sample['date'] = '' if pd.isna(date_value) else str(date_value)
        samples.append(sample)
    return samples


def _check_error(path: Path, exc: Exception) -> dict:
    return {
        'status': 'check_error',
        'format_ok': False,
        'total_records': 0,
        'last_date': '',
        'issues': [_issue(
            'check_error', 'error', 'system',
            f'无法读取 CSV: {exc}', 1,
            [{'row': None, 'field': '', 'value': str(path), 'expected': '可读取的 UTF-8 CSV'}],
        )],
        'normalized_fields': {},
        'standardized_records': 0,
    }


def inspect_csv_file(path: Path, expected_code: Optional[str] = None) -> dict:
    """检查一个日线 CSV，返回可直接落库的结构化结果。

    文件读取或程序异常统一返回 ``check_error``，不会混进数据失败计数。文件不存在
    返回 ``skipped``。规则不修改源文件，标准化只用于本次检查。
    """
    path = Path(path)
    if not path.exists():
        return {
            'status': 'skipped',
            'format_ok': False,
            'total_records': 0,
            'last_date': '',
            'issues': [_issue(
                'file_missing', 'warning', 'availability', 'CSV 文件不存在', 1,
                [{'row': None, 'field': '', 'value': str(path), 'expected': '文件存在'}],
            )],
            'normalized_fields': {},
            'standardized_records': 0,
        }

    try:
        df = pd.read_csv(
            path,
            dtype=str,
            keep_default_na=False,
            encoding='utf-8-sig',
            low_memory=False,
        )
    except Exception as exc:
        logger.warning('[CSV体检] 读取失败 %s: %s', path, exc)
        return _check_error(path, exc)

    issues: List[dict] = []
    original_columns = [_display_value(column).lstrip('\ufeff') for column in df.columns]
    normalized_columns = [_normalize_header(column) for column in original_columns]
    df.columns = normalized_columns

    missing_columns = [name for name in CANONICAL_COLUMNS if name not in df.columns]
    extra_columns = [name for name in df.columns if name not in CANONICAL_COLUMNS]
    duplicate_columns = sorted({
        name for name in normalized_columns if normalized_columns.count(name) > 1
    })
    format_ok = True
    normalized_fields = {
        'header': sum(
            original != normalized
            for original, normalized in zip(original_columns, normalized_columns)
        ),
        'code': 0,
        'date': 0,
        'numeric': 0,
    }

    if missing_columns:
        format_ok = False
        issues.append(_issue(
            'missing_columns', 'failed', 'format',
            f"缺少必需列: {', '.join(missing_columns)}",
            len(missing_columns),
            [{'row': 1, 'field': name, 'value': '', 'expected': '必需列存在'}
             for name in missing_columns],
        ))
    if extra_columns:
        format_ok = False
        issues.append(_issue(
            'extra_columns', 'warning', 'format',
            f"存在额外列: {', '.join(extra_columns)}",
            len(extra_columns),
            [{'row': 1, 'field': name, 'value': name, 'expected': '仅标准列'}
             for name in extra_columns],
        ))
    if duplicate_columns:
        format_ok = False
        issues.append(_issue(
            'duplicate_columns', 'failed', 'format',
            f"标准化后存在重复列: {', '.join(duplicate_columns)}",
            len(duplicate_columns),
        ))

    total_records = int(len(df))
    if total_records == 0:
        issues.append(_issue('no_records', 'warning', 'completeness', 'CSV 没有数据行'))
        return {
            'status': 'warning',
            'format_ok': format_ok,
            'total_records': 0,
            'last_date': '',
            'issues': issues,
            'normalized_fields': normalized_fields,
            'standardized_records': 0,
        }

    # 代码标准化
    normalized_code: Optional[pd.Series] = None
    if 'code' in df.columns:
        raw_code = df['code'].astype(str)
        normalized_code = raw_code.map(_normalize_code)
        invalid_code_mask = normalized_code.eq('') | ~normalized_code.str.fullmatch(r'\d{6}', na=False)
        normalized_fields['code'] = int((raw_code != normalized_code).sum())
        if invalid_code_mask.any():
            format_ok = False
            bad_indices = _mask_rows(invalid_code_mask)
            issues.append(_issue(
                'invalid_code', 'failed', 'format',
                f'股票代码无法标准化 {len(bad_indices)} 条', len(bad_indices),
                _sample_rows(df, bad_indices, 'code', '6 位数字代码'),
            ))
        if expected_code:
            expected = _normalize_code(expected_code)
            mismatch_mask = ~invalid_code_mask & normalized_code.ne(expected)
            if mismatch_mask.any():
                bad_indices = _mask_rows(mismatch_mask)
                issues.append(_issue(
                    'code_mismatch', 'failed', 'accuracy',
                    f'文件名代码 {expected} 与内容代码不一致 {len(bad_indices)} 条',
                    len(bad_indices),
                    _sample_rows(df, bad_indices, 'code', f'code = {expected}'),
                ))

    # 日期标准化与连续性基础检查
    normalized_date: Optional[pd.Series] = None
    parsed_date: Optional[pd.Series] = None
    if 'date' in df.columns:
        raw_date = df['date'].astype(str)
        extracted = raw_date.str.strip().str.extract(
            r'^(?P<year>\d{4})[-/]?(?P<month>\d{2})[-/]?(?P<day>\d{2})',
            expand=True,
        )
        normalized_date = (
            extracted['year'] + '-' + extracted['month'] + '-' + extracted['day']
        )
        parsed_date = pd.to_datetime(normalized_date, format='%Y-%m-%d', errors='coerce')
        invalid_date_mask = parsed_date.isna()
        normalized_fields['date'] = int((raw_date.map(_normalize_date_text) != normalized_date).sum())
        if invalid_date_mask.any():
            format_ok = False
            bad_indices = _mask_rows(invalid_date_mask)
            issues.append(_issue(
                'invalid_date', 'failed', 'format',
                f'交易日期无法标准化 {len(bad_indices)} 条', len(bad_indices),
                _sample_rows(df, bad_indices, 'date', 'YYYY-MM-DD'),
            ))

        valid_date_mask = ~invalid_date_mask
        duplicate_mask = valid_date_mask & normalized_date.duplicated(keep=False)
        if duplicate_mask.any():
            duplicate_count = int(duplicate_mask.sum())
            issues.append(_issue(
                'duplicate_date', 'failed', 'accuracy',
                f'存在 {duplicate_count} 条重复交易日记录', duplicate_count,
                _sample_rows(df, _mask_rows(duplicate_mask), 'date', '每个日期仅一条'),
            ))

        chronological = pd.DataFrame({
            'index': df.index,
            'date': parsed_date,
        }).dropna().sort_values('date')
        if len(chronological) > 1:
            order_diff = chronological['date'].diff()
            out_of_order_count = int((order_diff < pd.Timedelta(0)).sum())
            if out_of_order_count:
                bad_indices = chronological.loc[order_diff < pd.Timedelta(0), 'index'].tolist()
                issues.append(_issue(
                    'out_of_order', 'warning', 'consistency',
                    f'交易日期未按升序排列 {out_of_order_count} 处', out_of_order_count,
                    _sample_rows(df, bad_indices, 'date', '按日期升序排列'),
                ))

    # 数值标准化
    numeric_values: Dict[str, pd.Series] = {}
    numeric_invalid_masks: Dict[str, pd.Series] = {}
    numeric_changed = pd.Series(False, index=df.index)
    numeric_cleaned_counts = 0
    for field in NUMERIC_COLUMNS:
        if field not in df.columns:
            continue
        raw = df[field].astype(str)
        values = _numeric_series(raw)
        invalid_mask = values.isna()
        numeric_values[field] = values
        numeric_invalid_masks[field] = invalid_mask
        display = raw.map(_display_value)
        cleaned_changed = raw.map(_clean_numeric_text).ne(display) | display.str.endswith('%')
        numeric_changed |= cleaned_changed
        numeric_cleaned_counts += int(cleaned_changed.sum())
        if invalid_mask.any():
            format_ok = False
            bad_indices = _mask_rows(invalid_mask)
            issues.append(_issue(
                f'invalid_numeric_{field}', 'failed', 'format',
                f'{field} 存在 {len(bad_indices)} 条非数字值', len(bad_indices),
                _sample_rows(df, bad_indices, field, '可解析数值', parsed_date),
            ))
    normalized_fields['numeric'] = numeric_cleaned_counts

    # 价格值域
    non_positive_mask = pd.Series(False, index=df.index)
    price_too_large_mask = pd.Series(False, index=df.index)
    for field in PRICE_COLUMNS:
        values = numeric_values.get(field)
        if values is None:
            continue
        invalid = numeric_invalid_masks.get(field, pd.Series(False, index=df.index))
        non_positive_mask |= ~invalid & values.le(0)
        price_too_large_mask |= ~invalid & values.gt(PRICE_MAX)
    if non_positive_mask.any():
        bad_indices = _mask_rows(non_positive_mask)
        issues.append(_issue(
            'non_positive_price', 'failed', 'accuracy',
            f'价格存在 {len(bad_indices)} 条非正值', len(bad_indices),
            _sample_rows(df, bad_indices, 'open', '> 0', parsed_date),
        ))
    if price_too_large_mask.any():
        bad_indices = _mask_rows(price_too_large_mask)
        issues.append(_issue(
            'price_out_of_range', 'failed', 'accuracy',
            f'价格存在 {len(bad_indices)} 条超出上限', len(bad_indices),
            _sample_rows(df, bad_indices, 'open', f'<= {PRICE_MAX:g}', parsed_date),
        ))

    # 成交量、成交额、换手率不能为负
    for field, issue_code, label in (
        ('volume', 'negative_volume', '成交量'),
        ('amount', 'negative_amount', '成交额'),
        ('turnover', 'negative_turnover', '换手率'),
    ):
        values = numeric_values.get(field)
        if values is None:
            continue
        invalid = numeric_invalid_masks.get(field, pd.Series(False, index=df.index))
        negative_mask = ~invalid & values.lt(0)
        if negative_mask.any():
            bad_indices = _mask_rows(negative_mask)
            issues.append(_issue(
                issue_code, 'failed', 'accuracy',
                f'{label}存在 {len(bad_indices)} 条负值', len(bad_indices),
                _sample_rows(df, bad_indices, field, '>= 0', parsed_date),
            ))

    # OHLC 逻辑关系
    if all(field in numeric_values for field in ('high', 'low')):
        high, low = numeric_values['high'], numeric_values['low']
        valid = ~numeric_invalid_masks['high'] & ~numeric_invalid_masks['low']
        high_below_low = valid & high.lt(low)
        if high_below_low.any():
            bad_indices = _mask_rows(high_below_low)
            issues.append(_issue(
                'high_below_low', 'failed', 'logic',
                f'high < low 共 {len(bad_indices)} 条', len(bad_indices),
                _sample_rows(df, bad_indices, 'high', 'high >= low', parsed_date),
            ))

        for field in ('open', 'close'):
            values = numeric_values.get(field)
            if values is None:
                continue
            valid_field = valid & ~numeric_invalid_masks[field]
            outside = valid_field & (values.lt(low) | values.gt(high))
            if outside.any():
                bad_indices = _mask_rows(outside)
                issues.append(_issue(
                    'price_outside_high_low', 'failed', 'logic',
                    f'{field} 不在 [low, high] 区间内 {len(bad_indices)} 条',
                    len(bad_indices),
                    _sample_rows(df, bad_indices, field, 'low <= value <= high', parsed_date),
                ))

    # 未复权除权会造成大跳变，只能提示，不能判失败
    close = numeric_values.get('close')
    if close is not None and parsed_date is not None:
        valid_close = (
            ~numeric_invalid_masks['close']
            & parsed_date.notna()
            & close.gt(0)
        )
        prices = pd.DataFrame({
            'index': df.index,
            'date': parsed_date,
            'close': close,
        }).loc[valid_close].sort_values('date')
        previous = prices['close'].shift(1)
        jump = (prices['close'] / previous - 1).abs()
        jump_mask = jump.gt(PRICE_JUMP_WARNING_RATIO)
        if jump_mask.any():
            jump_rows = prices.loc[jump_mask, 'index'].tolist()
            max_jump = float(jump.loc[jump_mask].max() * 100)
            issues.append(_issue(
                'price_jump', 'warning', 'accuracy',
                f'疑似未复权价格跳变 {len(jump_rows)} 处，最大 {max_jump:.1f}%',
                len(jump_rows),
                _sample_rows(df, jump_rows, 'close', '相邻收盘价变化 <= 50%', parsed_date),
            ))

    # 成交量、成交额量纲不一致通常是单位或抓取字段错误，采用宽松阈值
    volume = numeric_values.get('volume')
    amount = numeric_values.get('amount')
    if volume is not None and amount is not None:
        valid_amount = (
            ~numeric_invalid_masks['volume']
            & ~numeric_invalid_masks['amount']
            & volume.gt(0)
            & amount.gt(0)
        )
        implied_price = amount.div(volume)
        low = numeric_values.get('low')
        high = numeric_values.get('high')
        if low is not None and high is not None:
            plausible = valid_amount & low.notna() & high.notna()
            mismatch = plausible & (
                implied_price.lt(low * 0.2) | implied_price.gt(high * 5)
            )
            if mismatch.any():
                bad_indices = _mask_rows(mismatch)
                issues.append(_issue(
                    'amount_volume_mismatch', 'warning', 'consistency',
                    f'成交额与量价关系疑似不一致 {len(bad_indices)} 条',
                    len(bad_indices),
                    _sample_rows(df, bad_indices, 'amount', 'amount 与 volume × price 同量纲', parsed_date),
                ))

    # 零成交记录可能是停牌，只做提示
    if volume is not None:
        zero_volume = ~numeric_invalid_masks['volume'] & volume.eq(0)
        if zero_volume.any():
            bad_indices = _mask_rows(zero_volume)
            issues.append(_issue(
                'zero_volume', 'warning', 'consistency',
                f'存在 {len(bad_indices)} 条零成交量记录，需结合停牌日核验',
                len(bad_indices),
                _sample_rows(df, bad_indices, 'volume', '> 0，或登记为停牌', parsed_date),
            ))

    severities = {item['severity'] for item in issues}
    if 'failed' in severities:
        status = 'failed'
    elif 'warning' in severities:
        status = 'warning'
    else:
        status = 'passed'

    last_date = ''
    if parsed_date is not None and parsed_date.notna().any():
        last_date = parsed_date.max().date().isoformat()

    changed = numeric_changed.copy()
    if normalized_code is not None:
        changed |= df['code'].astype(str).ne(normalized_code)
    if normalized_date is not None:
        changed |= df['date'].astype(str).map(_normalize_date_text).ne(normalized_date)
    standardized_records = int(changed.sum())

    return {
        'status': status,
        'format_ok': format_ok,
        'total_records': total_records,
        'last_date': last_date,
        'issues': issues,
        'normalized_fields': normalized_fields,
        'standardized_records': standardized_records,
    }


def safe_float(value) -> Optional[float]:
    """把可能为空的数值转成 float，供任务层做汇总时使用。"""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None
