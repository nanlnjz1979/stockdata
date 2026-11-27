"""数据巡检问题的修复：为问题股票生成「补数任务」。

设计原则（安全第一）：

- **不直接改库**。修复 = 为问题股票入队增量更新任务（`STOCK_Update`），由既有
  下载链路重新拉取数据。这条链路（写 CSV → 合并 → 导入 ClickHouse）是刻意的
  性能设计，修复走它既安全又不绕过合并/导入。
- **补数任务用东财优先**。2026-11-09 实测：待补的历史缺口里，99.8% 是两源
  都无成交的停牌日，真正漏采的 0.2% 集中在 1993-10-11 等日期——那是新浪源
  当年的批量漏采（本地 CSV 是新浪镜像）。默认多源降级按权重随机排序，新浪
  权重 8 > 东财 2，重下大概率又拿新浪的空结果，缺口永远补不上。因此这里给
  任务带上 `prefer_source='stock_zh_a_hist'`，执行时把东财排到首位；其余源
  保留兜底，避免东财整体不可达时任务直接失败重试。正常 16:30 增量任务不带
  这个参数，行为不变。
- **默认预览**。`dry_run=True` 只报告将要生成/跳过的数量，不真正入队。
- **幂等**。与 `IncrementalUpdateTask.generate` 相同的去重口径：同一 code 且相同
  区间已存在「待处理/处理中」任务时跳过。

只覆盖「可重下修复」的问题（缺失、滞后、连续性缺口、值域/重复）。数据集级问题
（如复权覆盖不足、行业归属缺失）不是重下个股能解决的，本模块不处理。
"""

import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set

from stocks.security_codes import is_a_share_code
from stocks.task_params import task_params_key

logger = logging.getLogger(__name__)

# 与 IncrementalUpdateTask 保持一致的任务类型
_TASK_TYPE = "STOCK_Update"
_DEFAULT_START = "20200101"


def _task_params_key(params) -> str:
    """与 incremental_update._task_params_key 一致的稳定比较键。

    实现已收口到 ``stocks.task_params``，两处共用同一份，避免口径漂移
    导致的「查重查不上 → 重复入队」。
    """
    return task_params_key(params)


def _parse_day(value) -> Optional[datetime]:
    """把 finding.last_date（'YYYY-MM-DD' 或 'YYYY-MM-DD HH:MM:SS'）解析为 datetime。"""
    if not value:
        return None
    text = str(value).split()[0].split('T')[0]
    for fmt in ('%Y-%m-%d', '%Y%m%d'):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def _start_for_finding(f) -> str:
    """根据 finding 计算补数起始日（YYYYMMDD）。

    优先取 `date_gap` 的最早缺失日——中段缺口必须从缺口起点重下，只补末尾补不到。
    否则取最后日期的次日；无历史数据时用默认起点。
    """
    try:
        issues = json.loads(f.issues) if f.issues else []
    except json.JSONDecodeError:
        issues = []
    gap_dates = []
    for issue in issues:
        # suspended_gap 也要作为起点候选：弱推断的「停牌日」可能是真数据缺口，
        # 修复必须从那里重下，不能跳过。
        if isinstance(issue, dict) and issue.get('code') in ('date_gap', 'suspended_gap'):
            gap_dates.extend(issue.get('dates') or [])
    if gap_dates:
        day = _parse_day(min(gap_dates))
        if day:
            return day.strftime('%Y%m%d')
    last = _parse_day(f.last_date)
    if last:
        return (last + timedelta(days=1)).strftime('%Y%m%d')
    return _DEFAULT_START


def _load_known_stock_codes() -> set[str]:
    """加载可信 A 股主目录；主目录不可用时失败关闭，禁止生成猜测性补数任务。"""
    from global_config.stock_info import StockInfo

    stocks = StockInfo.get_all_stocks(raise_on_error=True)
    codes = {
        str(stock.get('code'))
        for stock in (stocks or [])
        if is_a_share_code(stock.get('code'), stock.get('market'))
    }
    if not codes:
        raise RuntimeError('stock_info 股票主目录为空，拒绝生成补数任务')
    return codes


def _load_delisted_codes() -> set[str]:
    """已确认退市的股票代码集合（读不出来时返回空集，不做任何排除）。

    退市股不再交易，行情接口永远抓不到数据：巡检若为它生成补数任务，
    那个任务只会失败并被重试机制捡回来重入队，把队列拖到熔断。
    2026-10-29 就为 002680（长生退）生成过一条 20200101~20261029 的补数
    任务，此后一直失败重试。

    只认 ``confirmed``：``pending``（待核验）可能误登记，排除会漏掉真实缺口。
    """
    try:
        from stocks.models import DelistedStock

        return {
            item.code
            for item in DelistedStock.objects.filter(
                status=DelistedStock.STATUS_CONFIRMED
            )
        }
    except Exception as exc:  # noqa: BLE001
        logger.warning("[修复] 读取退市登记表失败，退市股过滤未生效: %s", exc)
        return set()


def _load_suspension_map(start, end) -> Dict[str, Set]:
    """目标区间内**确认停牌事实** ``{code: {date, ...}}``（只读本地表）。

    读不出来时返回空：宁可多生成一个注定失败一次的任务，也不能因为证据缺失
    漏掉真实缺口。

    2026-11-08 起 ``stock_suspension`` 只放权威事实（新浪观测 / 东财公告 /
    人工登记），DB 层 CHECK 也已收敛 source；48 万行「行情缺口推断」已迁到
    ``StockDailyGap``。弱证据绝不能用来跳过修复——真数据缺口和停牌在日线上
    长得一模一样，用弱证据跳过会把真实漏洞永久留在库里。
    """
    if not start or not end:
        return {}
    try:
        from stocks.models import StockSuspension

        rows = (
            StockSuspension.objects
            .filter(
                trade_date__gte=start,
                trade_date__lte=end,
                source__in=StockSuspension.CONFIRMED_SOURCES,
            )
            .values_list('code', 'trade_date')
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("[修复] 读取停牌事实失败，停牌过滤未生效: %s", exc)
        return {}
    out: Dict[str, Set] = {}
    for code, day in rows:
        out.setdefault(str(code), set()).add(day)
    return out


def _trading_days_between(start, end) -> Optional[List]:
    """区间内的交易日；日历不可用时返回 None，由调用方降级。"""
    try:
        from stocks.trading_calendar import get_published_calendar

        calendar = get_published_calendar()
    except Exception as exc:  # noqa: BLE001
        logger.warning("[修复] 读取交易日历失败，停牌区间判定降级: %s", exc)
        return None
    if not calendar:
        return None
    return sorted(
        day for day, is_open in calendar.items() if is_open and start <= day <= end
    )


def build_repair_tasks(run, *, dry_run: bool = True,
                       codes: Optional[List[str]] = None) -> Dict[str, object]:
    """为某次巡检的问题股票生成补数任务。

    Args:
        run: IntegrityRun 实例
        dry_run: True 只统计不入队
        codes: 只修复这些代码；None 表示该次运行的全部问题股票

    Returns:
        dict: generated / skipped_duplicate / skipped_no_range / skipped_dataset /
              skipped_non_stock / skipped_delisted / skipped_suspended / total
    """
    from stocks.tasks.tasksOrm import QtasksOrm
    from stocks.trading_calendar import latest_trading_day

    findings = run.findings.all()
    if codes:
        codes_set = set(codes)
        findings = findings.filter(code__in=codes_set)

    # 汇总待补数目标：每项为 (code, start_date_str)。
    # 起始日优先取 date_gap 的最早缺失日——中段缺口必须从缺口起点重下，只补末尾
    # 补不到；否则取最后日期的次日；无历史数据时用默认起点。
    targets = []
    dataset_count = 0
    recommendations = []   # 非「重下个股」能解决的数据集级问题，给出人工操作建议
    sw_index_missing_dates = set()
    for f in findings:
        if f.code == '__dataset__':
            dataset_count += 1
            # 数据集级 finding 里带回了缺失代码（行业归属/成份股），一并纳入补数
            try:
                issues = json.loads(f.issues) if f.issues else []
            except json.JSONDecodeError:
                issues = []
            for issue in issues:
                if not isinstance(issue, dict):
                    continue
                if issue.get('code') == 'adjustment_coverage_short' \
                        and 'update_adjust_factors' not in recommendations:
                    recommendations.append('update_adjust_factors')
                if issue.get('code') == 'future_data' \
                        and 'drop_future_data' not in recommendations:
                    recommendations.append('drop_future_data')
                if issue.get('code') == 'sw_index_missing_date':
                    for value in issue.get('dates') or []:
                        day = _parse_day(value)
                        if day:
                            sw_index_missing_dates.add(day.strftime('%Y-%m-%d'))
                for code in (issue.get('codes') or []):
                    targets.append((code, _DEFAULT_START))
        else:
            targets.append((f.code, _start_for_finding(f)))

    end_dt = latest_trading_day()
    if isinstance(end_dt, datetime):
        # latest_trading_day 正常返回 date；兼容测试与旧调用传入的 datetime。
        end_dt = end_dt.date()
    end_date = end_dt.strftime('%Y%m%d')

    known_stock_codes = _load_known_stock_codes() if targets else set()
    delisted_codes = _load_delisted_codes() if targets else set()
    # 停牌股补数必然抓不到数据：任务只会失败重试，把队列拖到熔断。
    range_start = None
    for _, start_text in targets:
        parsed = _parse_day(start_text)
        if parsed and (range_start is None or parsed.date() < range_start):
            range_start = parsed.date()
    suspension_map = (
        _load_suspension_map(range_start, end_dt) if targets else {}
    )

    orm = QtasksOrm.get_instance()

    # 收集已存在的同类型任务参数，用于去重。范围含「失败」：巡检每天跑，
    # 失败任务若不计入，每轮巡检都会为同一只股票、同一区间再造一条任务，
    # 与「失败重试」叠加后重复任务不断增生。
    active_keys = set()
    try:
        for status in ('待处理', '处理中', '失败'):
            for task in orm.list_tasks(status=status, task_type=_TASK_TYPE, limit=100000):
                active_keys.add(_task_params_key(task.get('task_params')))
    except Exception as exc:
        logger.warning("[修复] 查询已有任务失败: %s", exc)

    generated = 0
    skipped_duplicate = 0
    skipped_no_range = 0
    skipped_non_stock = 0
    skipped_delisted = 0
    skipped_suspended = 0
    seen_codes = set()

    for code, start_date in targets:
        if not code or code in seen_codes:
            continue
        seen_codes.add(code)

        if not is_a_share_code(code) or code not in known_stock_codes:
            skipped_non_stock += 1
            logger.info("[修复] 跳过非 A 股主目录代码 code=%s", code)
            continue

        # 已确认退市：行情接口永远抓不到，补数任务只会失败重试并拖垮队列
        if code in delisted_codes:
            skipped_delisted += 1
            logger.info("[修复] 跳过已确认退市代码 code=%s", code)
            continue

        # 当前仍停牌（最新交易日停牌）→ 现在重下必然空，等复牌后下一轮巡检再修。
        suspended_days = suspension_map.get(code) or set()
        if suspended_days and end_dt in suspended_days:
            skipped_suspended += 1
            logger.info("[修复] 跳过停牌代码 code=%s（最新交易日 %s 停牌）", code, end_dt)
            continue

        # 缺失日全为停牌时没有可补的交易日；部分停牌则从第一个非停牌缺失日开始。
        start_day = _parse_day(start_date)
        if start_day and suspended_days:
            window = _trading_days_between(start_day.date(), end_dt)
            if window:
                remaining = [day for day in window if day not in suspended_days]
                if not remaining:
                    skipped_suspended += 1
                    logger.info("[修复] 跳过停牌代码 code=%s（区间内缺失日全为停牌）", code)
                    continue
                start_date = remaining[0].strftime('%Y%m%d')

        if start_date >= end_date:
            skipped_no_range += 1
            continue

        params = {
            'code': code,
            'start_date': start_date,
            'end_date': end_date,
            'adjust': '',   # stock_daily 只保存不复权行情
            # 巡检补数要走东财：待补的常是新浪源漏采的历史日线。
            # 见 IncrementalUpdateTask.run 与 AkshareFetcher.fetch_stock_daily。
            # 这个值会进入去重建（task_params_key），因此与旧任务视为不同任务，
            # 旧的重下任务不会被误判成「已存在」而跳过。
            'prefer_source': 'stock_zh_a_hist',
        }
        params_key = _task_params_key(params)
        if params_key in active_keys:
            skipped_duplicate += 1
            continue

        if dry_run:
            generated += 1
            active_keys.add(params_key)
            continue

        orm.create_task(
            task_type=_TASK_TYPE,
            task_desc=f"巡检修复补数 {code} {start_date}~{end_date}",
            task_params=json.dumps(params, ensure_ascii=False),
            priority=1,
            status="待处理",
        )
        active_keys.add(params_key)
        generated += 1

    return {
        'generated': generated,
        'skipped_duplicate': skipped_duplicate,
        'skipped_no_range': skipped_no_range,
        'skipped_dataset': dataset_count,
        'skipped_non_stock': skipped_non_stock,
        'skipped_delisted': skipped_delisted,
        'skipped_suspended': skipped_suspended,
        'total': len(targets),
        'dry_run': dry_run,
        'end_date': end_date,
        'recommendations': recommendations,
        'sw_index_repair_required': bool(sw_index_missing_dates),
        'sw_index_missing_dates': sorted(sw_index_missing_dates),
    }
