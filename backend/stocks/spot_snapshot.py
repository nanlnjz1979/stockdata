"""全市场日终快照：取数、校验、批次落盘与恢复。

## 为什么单独一个模块

日终行情原先是「5400 只股票各发一次请求」。改成东财 clist 的分页快照后，一次
任务就要负责「取全市场 → 校验 → 写 5000 个文件 → 交给装载链路」，任何一步半途
失败都会留下「任务成功但数据没入库」的假象。这些逻辑既不属于任务调度（
QueueUpdateTask），也不属于装载器（views/restore_backup），所以单独成模块。

## 五条不变量

1. 没有可信的行情日期证明，不产生 `ready` 批次；
2. 没有 `ready` manifest，装载链路看不到该批次（批次目录不在 LOAD_SOURCES 里）；
3. 任务返回成功时，LoadJob 必须已经创建，且任务行能查到 `load_job_id`；
4. 失败时不得在 `data/daily_append` 留下当天行，否则 16:30 增量会误判为「已最新」；
5. 任何异常都回落到 16:30 逐股增量，不能造成永久缺日。

## 与既有链路的边界

- 不写 `data/daily_append`：16:30 `STOCK_Update` 的缺口判定只看
  `data/daily` + `data/daily_append`，批次目录不在扫描范围内，天然隔离。
- 不改 `save_to_csv()`：那个函数整文件覆盖、异常吞掉返回 0，不能当写事务用。
  这里的写函数失败必须抛异常，由调用方决定整批不发布。
- 装载复用 `start_load_pipeline`：`main_path=data/daily`、`append_path=<batch>/csv`。
  装载器只删快照过的 `*.csv`，manifest 留在 `csv/` 之外不会被误删。

## 状态机

```text
building -> ready -> loading -> completed
                    |            \
                    +-> load_failed -> ready（重试）/ needs_attention（超限）
building -> failed
ready/load_failed -> expired
```

实际可达状态：`ready`（写完 staging 后发布）、`loading`（已提交 LoadJob）、
`load_failed`（LoadJob 失败，待重试）、`completed`（已入库）、
`needs_attention`（重试超限，等人工）。

`building` / `failed` / `expired` 目前不产生：校验失败发生在发布之前，
批次目录根本不会出现；`expired` 尚未实现清理策略。状态机文档保留它们是为了
标注「将来若要支持清理，该走哪个状态」。

`needs_attention` 是自动重试的终点——恢复器不再扫它。复位入口是
`reset_batch()`（对外为 `POST /api/stocks/spot-snapshot/batches/<id>/reset`），
把状态退回 `ready` 并清零 `load_attempts`。

## 关于北交所

`StockNoTradeDaily` 只覆盖 sh/sz（`stocks/tasks/stock_no_trade.py` 的主循环写死
了这两个市场），因此北交所的无成交行永远拿不到「已解释」证据。若把它计入
`unexplained_missing`，任何一天有一只北交所股票停牌都会让整批失败。这里单列
`bj_unverifiable` 只告警不阻断；要真正判定需要先把无成交采集扩到 bj。
"""

from __future__ import annotations

import csv
import fcntl
import hashlib
import json
import logging
import os
import shutil
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime, timedelta
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import requests
from django.conf import settings

from stocks.price_scale import is_amplified
from stocks.security_codes import infer_a_share_market, is_a_share_code
from stocks.utils import join_path

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 数据源
# ---------------------------------------------------------------------------

SPOT_HOST = "https://82.push2.eastmoney.com"
SPOT_PATH = "/api/qt/clist/get"
# `fs` 与 `ut` 取自 akshare 的 stock_zh_a_spot_em（stock_feature/stock_hist_em.py），
# 覆盖沪市主板/科创板、深市主板/创业板、北交所。实测 2026-11-03：BJ 段
# （m:0 t:81 s:2048）单独返回 364 条，全部 920xxx。
SPOT_FS = "m:0 t:6,m:0 t:80,m:1 t:2,m:1 t:23,m:0 t:81 s:2048"
SPOT_UT = "bd1d9ddb04089700cf9c27f6f7426281"
# 字段含义：f2 最新价、f3 涨跌幅、f5 成交量(手)、f6 成交额(元)、f8 换手率(%)、
# f12 代码、f14 名称、f15 最高、f16 最低、f17 今开、f18 昨收、f124 行情时间。
#
# 精度说明（快照值低于增量链路，这是接口本身的限制，不是换算错误）：
#   - 成交量：f5 以「手」为单位且只有整数，×100 转股后必然是 100 的倍数。
#     增量链路拿到的成交量是精确到股的（如 2026-11-03 的 204535522 股），
#     快照会得到 204535500 股，差 22 股。
#   - 换手率：f8 只有 2 位小数（0.52 表示 0.52%），÷100 后是 0.0052；
#     库里存 9 位小数（0.005195451301231701），相对误差约 0.088%。
# 金额与 OHLC 是精确的。合并时 pending 优先级高于 formal，快照行会覆盖同一天
# 增量写入的行，因此这两个字段以快照值为准——已在设计文档中标注。
SPOT_FIELDS = "f2,f3,f5,f6,f8,f12,f14,f15,f16,f17,f18,f124"

# 分页大小必须等于服务端真实上限。2026-11-03 实测：clist/get 的 pz 传 100 / 200 /
# 500，服务端一律只返回 100 行（total=5927），传大不会报错、只会少给。
# 默认 200 会让首页只回 100 行、触发「非末页不满页」校验，快照 100% 失败。
DEFAULT_PAGE_SIZE = 100
DEFAULT_TIMEOUT_SECONDS = 15
DEFAULT_MAX_RETRIES = 3
REQUEST_INTERVAL_SECONDS = 0.4
MAX_PAGES = 200

# 目标表字段顺序，与 stocks/csv_contract.RESTORE_SCHEMAS['stock_daily'] 一致。
CSV_COLUMNS = ("code", "date", "open", "close", "high", "low", "volume", "amount", "turnover")

# ---------------------------------------------------------------------------
# 阈值（首轮用保守值，实测后按 §4.2 评审再定）
# ---------------------------------------------------------------------------

# 取数时刻不得早于此：早于它说明收盘数据可能还在刷新。这里判的是**本地墙钟**，
# 不是接口里的 f124——f124 是数据源刷新时间（实测停在 15:31–15:34），拿它跟
# 稳定时刻比会让门槛的通过与否取决于厂商的刷新时刻。
STABLE_TIME = dtime(15, 40)
# 无法解释的缺失：比例与绝对条数双门槛，**任一**超限就整批失败。
#
# 原先是 0.0（一只都不许有），实测标定后调宽——2026-11-03 有 8 只沪深停牌股
# 因 StockNoTradeDaily 在收盘后采集时识别不出（全零报价被 09:05 早盘门槛排除）
# 被判成「无法解释」，占股票池 0.14%，属正常波动，不该让整批失败。
#
# 为什么不是简单的 AND：两个门槛各自防一件事，缺一个都不成立。
#   - 比例门槛防「接口只回了几百行」这种大面积缺失；
#   - 绝对条数门槛防「股票池很大时少量缺失被比例稀释」。
# 用纯 AND 时，池子越大比例越低，反而越容易通过——池 20000 / 缺失 60 只时
# 比例只有 0.30%，AND 判定为放行，与「绝对条数防稀释」的意图正好相反。
# 用纯 OR 又太脆：10 只的池子里缺 1 只就是 10%，会被当成大面积缺失。
#
# 现在的判据是「比例超限且缺失量本身有意义」或「绝对条数超限」：
#   - 比例超限但只缺了几只（< MIN_UNEXPLAINED_COUNT_FOR_RATIO），是正常波动；
#   - 缺失量超过绝对上限，不管池子多大都拦下——这正是防稀释的那一道；
#   - 缺失量足够多时比例才有意义，据此拦住「只回了几百行」。
MAX_UNEXPLAINED_RATIO = 0.005      # 0.5%
MAX_UNEXPLAINED_COUNT = 50        # 绝对条数上限
# 比例门槛生效所需的最小缺失条数。低于这个数时，比例只是小池子的统计噪声。
MIN_UNEXPLAINED_COUNT_FOR_RATIO = 5
# 价格尺度异常：数量与比例双阈值，任一超限整批失败
MAX_PRICE_SCALE_RATIO = 0.005
MAX_PRICE_SCALE_ABS = 20
# 单行数值异常（OHLC 非法等）的比例上限
MAX_INVALID_RATIO = 0.002
# 快照覆盖股票池的下限比例，防止「接口只返回了几百行」被当成成功
MIN_COVERAGE_RATIO = 0.95
# 带行情时间（f124）的行占有效行的下限比例。
#
# 为什么要有这道门槛：日期证明原本按「带 f124 的行里有多少属于目标日」算，
# 而带 f124 的行本身可能只剩零星几行——接口一旦不再返回 f124（或只对个别
# 股票返回），判据会自动退化成「有一行对得上就算过」，正是 P0-2 要防的情况。
# 覆盖率不足时直接拒绝整批，并要求走昨收对账这条独立路径。
MIN_QUOTE_DATE_COVERAGE = 0.90
# 昨收对账的抽样规模与最少一致样本数。抽样是为了控制成本，不是为了取全量。
PREV_CLOSE_SAMPLE_SIZE = 30
MIN_PREV_CLOSE_SAMPLES = 5
# 价格尺度校验取历史收盘价的回溯窗口，与 incremental_update._get_all_stocks_last_date 一致
HISTORY_WINDOW_DAYS = 3650
# 未完成批次保留时长，超过即可清理
STAGING_TTL_HOURS = 24
# 同一批次的装载自动重试上限；超过后标记 needs_attention，等人工处理
MAX_LOAD_ATTEMPTS = 3


class SpotSnapshotError(RuntimeError):
    """快照流程中的可预期失败。消息直接进任务 error_message。"""


# ---------------------------------------------------------------------------
# 路径
# ---------------------------------------------------------------------------


def _base_dir() -> str:
    return str(settings.BASE_DIR)


def batch_root() -> str:
    return join_path(_base_dir(), "data", "spot_snapshot_batches")


def staging_root() -> str:
    return join_path(batch_root(), ".staging")


def lock_root() -> str:
    return join_path(batch_root(), ".locks")


def main_daily_dir() -> str:
    return join_path(_base_dir(), "data", "daily")


def batch_dir(target_date: date, batch_id: str) -> str:
    return join_path(batch_root(), target_date.isoformat(), batch_id)


def batch_csv_dir(target_date: date, batch_id: str) -> str:
    return join_path(batch_dir(target_date, batch_id), "csv")


def ensure_layout() -> None:
    for path in (batch_root(), staging_root(), lock_root()):
        os.makedirs(path, exist_ok=True)


@contextmanager
def batch_lock(batch_id: str):
    """批次互斥锁。

    锁文件**不删除**：删掉 inode 会让另一个进程在新 inode 上立刻拿到锁，
    互斥直接失效。文件留在 `.locks/` 下，数量与批次数同阶，可以忽略。
    """
    ensure_layout()
    path = join_path(lock_root(), f"{batch_id}.lock")
    handle = open(path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield handle
    finally:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()


# ---------------------------------------------------------------------------
# 取数
# ---------------------------------------------------------------------------


@dataclass
class FetchResult:
    """一次全市场取数的原始结果与分页统计。"""

    rows: List[Dict[str, Any]] = field(default_factory=list)
    total_reported: int = 0
    page_count: int = 0
    page_sizes: List[int] = field(default_factory=list)
    fetched_at: datetime = field(default_factory=datetime.now)

    @property
    def raw_rows(self) -> int:
        return len(self.rows)


def _request_page(page: int, page_size: int, host: str = SPOT_HOST) -> Dict[str, Any]:
    """拉取一页，带有限重试。返回原始 JSON。"""
    params = {
        "pn": str(page),
        "pz": str(page_size),
        "po": "1",
        "np": "1",
        "fltt": "2",
        "invt": "2",
        "fid": "f12",
        "fs": SPOT_FS,
        "fields": SPOT_FIELDS,
        "ut": SPOT_UT,
    }
    last_error: Optional[Exception] = None
    for attempt in range(DEFAULT_MAX_RETRIES):
        if attempt:
            time.sleep(0.5 * (2 ** (attempt - 1)))
        try:
            response = requests.get(
                f"{host}{SPOT_PATH}",
                params=params,
                timeout=DEFAULT_TIMEOUT_SECONDS,
                proxies={"http": None, "https": None},
            )
            if response.status_code >= 400:
                raise SpotSnapshotError(f"接口返回 HTTP {response.status_code}")
            payload = response.json()
            data = payload.get("data")
            if not isinstance(data, Mapping):
                raise SpotSnapshotError("接口返回缺少 data 字段")
            return data
        except Exception as exc:  # noqa: BLE001 - 网络层异常统一重试
            last_error = exc
            logger.warning("[快照] 第 %s 页第 %s 次请求失败: %s", page, attempt + 1, exc)
    raise SpotSnapshotError(f"第 {page} 页取数失败: {last_error}")


def fetch_all_spot(
    page_size: int = DEFAULT_PAGE_SIZE,
    host: str = SPOT_HOST,
    sleep: Callable[[float], None] = time.sleep,
) -> FetchResult:
    """分页拉取全市场快照，逐页校验条数。

    不用 akshare 的 `stock_zh_a_spot_em`：它拿第一页的实际条数推总页数，自己
    不做任何完整性校验，静默截断会被当成成功。这里每页都要求「非末页必须满页」，
    并把页大小记录进 manifest 供排查。
    """
    result = FetchResult()
    expected_total: Optional[int] = None
    page = 1
    # 某页瞬时失败（东财 clist/get 间歇性断连）时，重试该页而不是从头再来。
    # 全市场要取 60 页，一次抖动就整批放弃的话，已取到的几十页全部白费。
    page_retries = 0
    while page <= MAX_PAGES:
        try:
            data = _request_page(page, page_size, host=host)
        except SpotSnapshotError:
            page_retries += 1
            if page_retries > DEFAULT_MAX_RETRIES:
                raise
            logger.warning("[快照] 第 %s 页失败，第 %s 次重试同一页", page, page_retries)
            sleep(REQUEST_INTERVAL_SECONDS)
            continue
        page_retries = 0
        total = data.get("total")
        diff = data.get("diff")
        if not isinstance(total, int):
            raise SpotSnapshotError(f"第 {page} 页 total 非法: {total!r}")
        if not isinstance(diff, list):
            raise SpotSnapshotError(f"第 {page} 页 diff 非法")
        if expected_total is None:
            expected_total = total
            result.total_reported = total
        elif total != expected_total:
            # 分页过程中总数变化说明集合正在漂移（盘中/收盘边界），不能用
            raise SpotSnapshotError(
                f"分页期间 total 变化: 第 1 页 {expected_total} -> 第 {page} 页 {total}"
            )

        result.page_sizes.append(len(diff))
        result.page_count = page
        result.rows.extend(row for row in diff if isinstance(row, Mapping))

        if not diff:
            break
        if len(result.rows) >= expected_total:
            break
        if len(diff) < page_size:
            # 非末页却不满页：服务端可能不认这个 pz，或发生了截断。
            raise SpotSnapshotError(
                f"第 {page} 页只返回 {len(diff)} 行（请求 {page_size}），"
                f"累计 {len(result.rows)}/{expected_total}，拒绝按成功处理"
            )
        page += 1
        sleep(REQUEST_INTERVAL_SECONDS)

    if expected_total is None:
        raise SpotSnapshotError("接口未返回任何分页信息")
    if len(result.rows) != expected_total:
        raise SpotSnapshotError(
            f"累计行数 {len(result.rows)} 与接口 total {expected_total} 不一致"
        )
    logger.info(
        "[快照] 取数完成 rows=%s total=%s pages=%s page_sizes=%s",
        result.raw_rows, result.total_reported, result.page_count, result.page_sizes,
    )
    return result


# ---------------------------------------------------------------------------
# 归一与分类
# ---------------------------------------------------------------------------


def _as_float(value) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text or text == "-":
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _quote_moment(value) -> Optional[datetime]:
    """f124 是 unix 秒；非法值返回 None。"""
    number = _as_float(value)
    if number is None or number <= 0:
        return None
    try:
        return datetime.fromtimestamp(int(number))
    except (OverflowError, OSError, ValueError):
        return None


def _as_date(value) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    for pattern in ("%Y-%m-%d", "%Y%m%d", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, pattern).date()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        return None


@dataclass
class NormalizedRow:
    """一行归一后的行情，附带原始行供排查。"""

    code: str
    open: float
    close: float
    high: float
    low: float
    volume: int
    amount: float
    turnover: float
    quote_moment: Optional[datetime]
    raw: Dict[str, Any]
    # f18 昨收（不复权）。目标交易日的昨收 = 上一交易日的收盘价，
    # 用它和库里的历史收盘价对账，可以在不依赖 f124 的前提下证明
    # 「这批数据是今天的收盘，而不是上一交易日的残留」。
    prev_close: Optional[float] = None


@dataclass
class Classification:
    """整批的分类结果。"""

    valid: List[NormalizedRow] = field(default_factory=list)
    invalid: List[Tuple[str, str]] = field(default_factory=list)          # (code, 原因)
    no_trade: List[Tuple[str, str]] = field(default_factory=list)         # (code, 分类)
    not_listed: List[str] = field(default_factory=list)
    delisted: List[str] = field(default_factory=list)
    bj_unverifiable: List[str] = field(default_factory=list)
    unexplained: List[str] = field(default_factory=list)
    extras: List[str] = field(default_factory=list)                       # 池外代码
    duplicate_codes: List[str] = field(default_factory=list)
    quote_dates: Dict[str, int] = field(default_factory=dict)

    def missing_breakdown(self) -> Dict[str, int]:
        return {
            "no_trade": len(self.no_trade),
            "not_listed": len(self.not_listed),
            "delisted": len(self.delisted),
            "bj_unverifiable": len(self.bj_unverifiable),
            "unexplained": len(self.unexplained),
        }


def normalize_row(raw: Mapping) -> Optional[NormalizedRow]:
    """把一条原始行归一成 stock_daily 口径；字段不合法返回 None。

    单位口径沿用 `global_config/data_fetch.normalize_daily_frame` 对东财的既有
    定义：成交量「手」×100 转「股」，换手率「百分数」÷100 转小数比。
    2026-11-03 实测已用当日成交额/成交量反算均价与库内上一交易日收盘价交叉验证。
    """
    code = str(raw.get("f12") or "").strip()
    if len(code) != 6 or not code.isdigit():
        return None
    close = _as_float(raw.get("f2"))
    open_price = _as_float(raw.get("f17"))
    high = _as_float(raw.get("f15"))
    low = _as_float(raw.get("f16"))
    volume = _as_float(raw.get("f5"))
    amount = _as_float(raw.get("f6"))
    turnover = _as_float(raw.get("f8"))
    if None in (close, open_price, high, low, volume, amount, turnover):
        return None
    if close <= 0 or open_price <= 0 or high <= 0 or low <= 0:
        return None
    if volume < 0 or amount < 0 or turnover < 0:
        return None
    if low > min(open_price, close) or high < max(open_price, close):
        return None
    return NormalizedRow(
        code=code,
        open=open_price,
        close=close,
        high=high,
        low=low,
        volume=int(round(volume * 100)),
        amount=float(amount),
        turnover=float(turnover) / 100.0,
        quote_moment=_quote_moment(raw.get("f124")),
        raw=dict(raw),
        prev_close=_as_float(raw.get("f18")),
    )


def classify_rows(
    rows: Sequence[Mapping],
    pool_codes: Iterable[str],
    no_trade_codes: Iterable[str],
    delisted_codes: Iterable[str],
    listing_dates: Mapping[str, Optional[date]],
    target_date: date,
) -> Classification:
    """把原始行分成 valid / 各类缺失。

    缺失分类的优先级：已确认退市 > 上市日未到 > 无成交名单 > 北交所不可核验 >
    无法解释。前四类属于「预期缺失」，只有最后一类会阻断整批。
    """
    pool = {str(code) for code in pool_codes}
    no_trade = {str(code) for code in no_trade_codes}
    delisted = {str(code) for code in delisted_codes}
    result = Classification()

    seen: Dict[str, int] = {}
    for raw in rows:
        code = str(raw.get("f12") or "").strip()
        if len(code) != 6 or not code.isdigit():
            result.invalid.append((code or "-", "代码非法"))
            continue
        seen[code] = seen.get(code, 0) + 1
        if code not in pool:
            result.extras.append(code)
            continue
        normalized = normalize_row(raw)
        if normalized is None:
            # 收盘价为 "-" 或为 0 是无成交的候选形态，不能一律当数值异常
            if _as_float(raw.get("f2")) in (None, 0.0):
                _classify_absent(
                    code, target_date, no_trade, delisted, listing_dates, result, "无成交"
                )
            else:
                result.invalid.append((code, "OHLC/数值异常"))
            continue
        moment = normalized.quote_moment
        if moment is not None:
            key = moment.date().isoformat()
            result.quote_dates[key] = result.quote_dates.get(key, 0) + 1
        result.valid.append(normalized)

    result.duplicate_codes = sorted(code for code, count in seen.items() if count > 1)

    # 股票池里根本没出现的代码
    returned = set(seen)
    for code in sorted(pool - returned):
        _classify_absent(
            code, target_date, no_trade, delisted, listing_dates, result, "未返回"
        )

    return result


def _classify_absent(
    code: str,
    target_date: date,
    no_trade: set,
    delisted: set,
    listing_dates: Mapping[str, Optional[date]],
    result: Classification,
    reason: str,
) -> None:
    """给「没有有效行情」的代码归一个可解释的类别。"""
    if code in delisted:
        result.delisted.append(code)
        return
    listed = listing_dates.get(code)
    if listed is not None and listed > target_date:
        result.not_listed.append(code)
        return
    if code in no_trade:
        result.no_trade.append((code, "无成交名单"))
        return
    if infer_a_share_market(code) == "BJ":
        # 无成交名单不覆盖北交所，见模块文档
        result.bj_unverifiable.append(code)
        return
    result.unexplained.append(code)


# ---------------------------------------------------------------------------
# 价格尺度
# ---------------------------------------------------------------------------


def load_previous_closes(conn, target_date: date, codes: Sequence[str]) -> Dict[str, float]:
    """一次查出每只股票目标日之前最近的收盘价。

    与 `incremental_update._previous_close` 的逐股点查等价，但只发一条查询：
    5000 只股票逐条查会在这个任务里产生 5000 次 ClickHouse 往返。
    """
    if conn is None or not codes:
        return {}
    day = target_date.isoformat()
    try:
        rows = conn.execute(
            "SELECT code, argMax(close, date) AS prev_close "
            "FROM stock_daily "
            f"WHERE date < toDate('{day}') AND date >= toDate('{day}') - {HISTORY_WINDOW_DAYS} "
            "GROUP BY code"
        )
    except Exception as exc:  # noqa: BLE001
        raise SpotSnapshotError(f"读取历史收盘价失败: {exc}") from exc
    wanted = {str(code) for code in codes}
    return {
        str(row[0]): float(row[1])
        for row in rows
        if row and row[0] and row[1] is not None and str(row[0]) in wanted
    }


def check_price_scale(
    rows: Sequence[NormalizedRow],
    previous_closes: Mapping[str, float],
    listing_dates: Mapping[str, Optional[date]],
    target_date: date,
) -> Tuple[List[NormalizedRow], List[Dict[str, Any]], List[str]]:
    """逐股做尺度校验，返回 (通过的行, 被拒绝的明细, 无基准的代码)。

    复用 `stocks/price_scale.is_amplified`：相邻收盘价比值 > 3 或 < 1/3 即判为
    换了尺度（复权价、拆股未处理等）。无历史收盘价时，只有「目标日当天或之后
    上市」才算合理跳过；其余记为无基准，由调用方按阈值决定是否整批失败。
    """
    accepted: List[NormalizedRow] = []
    rejected: List[Dict[str, Any]] = []
    no_reference: List[str] = []
    for row in rows:
        previous = previous_closes.get(row.code)
        if previous is None:
            listed = listing_dates.get(row.code)
            if listed is not None and listed >= target_date:
                accepted.append(row)
                continue
            no_reference.append(row.code)
            accepted.append(row)
            continue
        if is_amplified(row.close, previous):
            rejected.append({
                "code": row.code,
                "previous_close": previous,
                "close": row.close,
                "ratio": round(row.close / previous, 6) if previous else None,
            })
            continue
        accepted.append(row)
    return accepted, rejected, no_reference


# ---------------------------------------------------------------------------
# 批次落盘
# ---------------------------------------------------------------------------


def _sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_write_text(path: str, text: str) -> None:
    directory = os.path.dirname(path)
    os.makedirs(directory, exist_ok=True)
    temp_path = f"{path}.tmp"
    with open(temp_path, "w", encoding="utf-8") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp_path, path)


def _write_code_csv(path: str, row: NormalizedRow, target_date: date) -> None:
    """写单只股票的一行 CSV。

    格式必须与 `global_config.utils.save_to_csv` 完全一致（utf-8-sig + QUOTE_ALL +
    `YYYY-MM-DD 00:00:00` 的日期），否则装载器的列解析会对不上。这里不复用那个
    函数，是因为它整文件覆盖且把写异常吞成返回值 0，不能当写事务用。
    """
    temp_path = f"{path}.tmp"
    with open(temp_path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle, quoting=csv.QUOTE_ALL)
        writer.writerow(CSV_COLUMNS)
        writer.writerow([
            row.code,
            f"{target_date.isoformat()} 00:00:00",
            row.open,
            row.close,
            row.high,
            row.low,
            row.volume,
            row.amount,
            row.turnover,
        ])
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp_path, path)


def write_staging_batch(
    batch_id: str,
    target_date: date,
    rows: Sequence[NormalizedRow],
    manifest_extra: Mapping[str, Any],
) -> Tuple[str, Dict[str, Any]]:
    """在 `.staging/<batch_id>/` 写完 CSV 与 manifest，返回 (staging 目录, manifest)。

    任何一步失败都直接抛异常；staging 目录不会被发布，装载链路看不到它。
    """
    ensure_layout()
    staging = join_path(staging_root(), batch_id)
    if os.path.isdir(staging):
        shutil.rmtree(staging)
    csv_dir = join_path(staging, "csv")
    os.makedirs(csv_dir, exist_ok=True)

    file_hashes: Dict[str, str] = {}
    for row in rows:
        path = join_path(csv_dir, f"{row.code}.csv")
        _write_code_csv(path, row, target_date)
        file_hashes[f"{row.code}.csv"] = _sha256_file(path)

    content_sha = hashlib.sha256()
    for name in sorted(file_hashes):
        content_sha.update(f"{name}:{file_hashes[name]}\n".encode("utf-8"))

    manifest: Dict[str, Any] = {
        "schema_version": 1,
        "batch_id": batch_id,
        "target_date": target_date.isoformat(),
        "written_codes": len(rows),
        "file_count": len(file_hashes),
        "content_sha256": content_sha.hexdigest(),
        "state": "ready",
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "updated_at": datetime.now().isoformat(timespec="seconds"),
        "load_job_id": "",
        "load_attempts": 0,
        "error_message": "",
    }
    manifest.update(dict(manifest_extra))
    _atomic_write_text(
        join_path(staging, "manifest.json"),
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
    )
    return staging, manifest


def publish_batch(staging: str, target_date: date, batch_id: str) -> str:
    """把 staging 目录原子移动到 `<target_date>/<batch_id>`，返回最终目录。

    `os.rename` 要求目标不存在且父目录存在；两者都在同一文件系统下（同属
    `data/spot_snapshot_batches`），因此这一步是原子的：装载链路要么看到完整
    批次，要么什么都看不到。
    """
    final_dir = batch_dir(target_date, batch_id)
    parent = os.path.dirname(final_dir)
    os.makedirs(parent, exist_ok=True)
    if os.path.exists(final_dir):
        raise SpotSnapshotError(f"批次目录已存在，拒绝覆盖: {final_dir}")
    os.rename(staging, final_dir)
    return final_dir


def read_manifest(directory: str) -> Optional[Dict[str, Any]]:
    path = join_path(directory, "manifest.json")
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def update_manifest(directory: str, **fields) -> Dict[str, Any]:
    """原子更新 manifest 字段；读不到时抛异常，不允许「只改内存状态」。"""
    manifest = read_manifest(directory)
    if manifest is None:
        raise SpotSnapshotError(f"manifest 不存在或不可读: {directory}")
    manifest.update(fields)
    manifest["updated_at"] = datetime.now().isoformat(timespec="seconds")
    _atomic_write_text(
        join_path(directory, "manifest.json"),
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
    )
    return manifest


def mark_batch_load_failed(directory: str, message: str) -> Dict[str, Any]:
    """把批次标记为装载失败（load_failed），供恢复器重试。

    状态机里 `load_failed` 原本只被读、从不被写——LoadJob 失败时 manifest 仍停在
    `loading`，只能靠恢复器反查 LoadJob 状态来识别。逻辑上能跑通，但 manifest
    与真实装载状态对不上，排查时容易误判，也让「装载失败」这一状态在状态机里
    形同虚设。写出来之后，状态机与实现一致。
    """
    return update_manifest(directory, state="load_failed", error_message=str(message)[:500])


def reset_batch(directory: str) -> Dict[str, Any]:
    """把 `needs_attention` 的批次退回 `ready`，供人工重试装载。

    `needs_attention` 是自动重试的终点：恢复器不再扫它，也没有别的入口能把它
    退回可提交状态，于是那一天的快照会永久卡死，只能手工改目录里的
    manifest.json。这里提供显式的复位入口。
    """
    manifest = read_manifest(directory)
    if manifest is None:
        raise SpotSnapshotError(f"manifest 不存在或不可读: {directory}")
    state = manifest.get("state")
    if state not in ("needs_attention", "load_failed", "failed"):
        raise SpotSnapshotError(
            f"批次状态 {state} 不需要复位（只有 needs_attention / load_failed / failed 可复位）"
        )
    return update_manifest(
        directory,
        state="ready",
        load_attempts=0,
        error_message="",
    )


def iter_batches(states: Optional[Iterable[str]] = None) -> List[Dict[str, Any]]:
    """列出已发布批次（只扫 `<target_date>/<batch_id>`，不含 .staging/.locks）。"""
    wanted = set(states) if states else None
    root = batch_root()
    if not os.path.isdir(root):
        return []
    found: List[Dict[str, Any]] = []
    for name in sorted(os.listdir(root), reverse=True):
        if name.startswith("."):
            continue
        day_dir = join_path(root, name)
        if not os.path.isdir(day_dir):
            continue
        for batch in sorted(os.listdir(day_dir), reverse=True):
            directory = join_path(day_dir, batch)
            if not os.path.isdir(directory):
                continue
            manifest = read_manifest(directory)
            if not manifest:
                continue
            if wanted is not None and manifest.get("state") not in wanted:
                continue
            manifest["directory"] = directory
            found.append(manifest)
    return found


def find_batch(target_date: date) -> Optional[Dict[str, Any]]:
    """返回目标日最新的一个批次（任意状态）。"""
    for manifest in iter_batches():
        if manifest.get("target_date") == target_date.isoformat():
            return manifest
    return None


def cleanup_staging(older_than_hours: int = STAGING_TTL_HOURS) -> int:
    """清理过期未发布批次。带 ready manifest 的残留说明「写完 manifest 但没来得及
    rename」，属于异常路径，单独告警而不是静默删掉。"""
    root = staging_root()
    if not os.path.isdir(root):
        return 0
    cutoff = time.time() - older_than_hours * 3600
    removed = 0
    for name in os.listdir(root):
        directory = join_path(root, name)
        if not os.path.isdir(directory):
            continue
        try:
            if os.path.getmtime(directory) > cutoff:
                continue
        except OSError:
            continue
        manifest = read_manifest(directory)
        if manifest and manifest.get("state") == "ready":
            logger.warning(
                "[快照] 发现已 ready 但未发布的残留批次，已清理: %s（%s 只）",
                name, manifest.get("written_codes"),
            )
        shutil.rmtree(directory, ignore_errors=True)
        removed += 1
    return removed


# ---------------------------------------------------------------------------
# 完整性判定
# ---------------------------------------------------------------------------


def evaluate_gate(
    classification: Classification,
    pool_size: int,
    total_reported: int,
    raw_rows: int,
    price_scale_rejected: Sequence[Mapping],
    no_reference: Sequence[str],
) -> List[str]:
    """按硬门槛逐条判定，返回失败原因列表（空表示可以发布）。

    阈值集中在这里，任务层只负责把原因写进 record_error()，不重复判断。
    """
    reasons: List[str] = []
    if pool_size <= 0:
        reasons.append("股票池为空")
    if raw_rows != total_reported:
        reasons.append(f"累计行数 {raw_rows} != total {total_reported}")
    if classification.duplicate_codes:
        reasons.append(f"重复代码 {len(classification.duplicate_codes)} 个")
    if pool_size:
        missing_ratio = len(classification.unexplained) / pool_size
        unexplained_count = len(classification.unexplained)
        # 比例与条数是两道互补的门槛，不能用 AND 串起来（那会让大池子稀释掉
        # 少量缺失），也不能用纯 OR（那会让小池子缺一只就整批失败）。
        ratio_exceeded = (
            missing_ratio > MAX_UNEXPLAINED_RATIO
            and unexplained_count >= MIN_UNEXPLAINED_COUNT_FOR_RATIO
        )
        count_exceeded = unexplained_count > MAX_UNEXPLAINED_COUNT
        if ratio_exceeded or count_exceeded:
            reasons.append(
                f"无法解释缺失 {unexplained_count} 只（{missing_ratio:.2%}），"
                f"超过比例 {MAX_UNEXPLAINED_RATIO:.1%}"
                f"（需至少 {MIN_UNEXPLAINED_COUNT_FOR_RATIO} 只）或条数 "
                f"{MAX_UNEXPLAINED_COUNT} 阈值"
            )
        coverage = len(classification.valid) / pool_size
        if coverage < MIN_COVERAGE_RATIO:
            reasons.append(f"有效覆盖 {coverage:.2%} 低于下限 {MIN_COVERAGE_RATIO:.0%}")
        invalid_ratio = len(classification.invalid) / pool_size
        if invalid_ratio > MAX_INVALID_RATIO:
            reasons.append(f"数值异常比例 {invalid_ratio:.2%} 超过阈值")
        scale_ratio = len(price_scale_rejected) / pool_size
        if len(price_scale_rejected) > MAX_PRICE_SCALE_ABS or scale_ratio > MAX_PRICE_SCALE_RATIO:
            reasons.append(
                f"价格尺度异常 {len(price_scale_rejected)} 只"
                f"（{scale_ratio:.2%}）超过阈值"
            )
        if len(no_reference) / pool_size > MAX_INVALID_RATIO:
            reasons.append(f"无历史收盘价可校验 {len(no_reference)} 只，超过阈值")
    return reasons


def verify_quote_date(classification: Classification, target_date: date) -> Optional[str]:
    """证明这批数据属于 target_date。返回失败原因，None 表示通过。

    判据是 `f124` 的日期。注意它只能证明「数据是哪一天的」，不能证明「字段已经
    稳定」——后者是本地取数时刻的事，见 `check_fetch_window`。

    **覆盖率是这道门槛的一部分**：原实现只按「带 f124 的行里有多少属于目标日」
    判定，于是接口一旦不再返回 `f124`（或只对个别股票返回），判据会自动退化成
    「有一行对得上就算过」——5000 行只有 1 行带 `f124` 也能通过，正是 P0-2 要防
    的「没有证明数据属于目标交易日」。现在带日期的行必须覆盖绝大多数有效行，
    否则整批拒绝，并要求走 `verify_prev_close_alignment` 这条独立路径。
    """
    if not classification.quote_dates:
        return "接口未返回任何行情时间，无法证明目标交易日"
    coverage_error = quote_date_coverage_error(classification)
    if coverage_error:
        return f"{coverage_error}，无法证明目标交易日"
    total = sum(classification.quote_dates.values())
    matched = classification.quote_dates.get(target_date.isoformat(), 0)
    if matched == 0:
        stale = sorted(classification.quote_dates)[-1:]
        return (
            f"行情日期与目标日不符：目标 {target_date.isoformat()}，"
            f"实际 {', '.join(stale) or '未知'}"
        )
    if matched < total:
        return (
            f"行情日期混杂：{matched}/{total} 行属于 {target_date.isoformat()}，"
            "疑似盘中或跨日边界取数"
        )
    return None


def quote_date_coverage_error(classification: Classification) -> Optional[str]:
    """行情时间覆盖不足时返回原因；覆盖充足时返回 None。

    与 `verify_quote_date` 里的判据一致，抽出来是为了让调用方能判断
    「该走昨收对账这条独立路径」——覆盖不足本身不直接判整批失败，
    但必须有另一条证据顶上，否则就是没证明。
    """
    valid_rows = len(classification.valid)
    dated = sum(classification.quote_dates.values())
    if valid_rows and dated < valid_rows * MIN_QUOTE_DATE_COVERAGE:
        return (
            f"行情时间覆盖不足：仅 {dated}/{valid_rows} 行带行情时间，"
            f"低于下限 {MIN_QUOTE_DATE_COVERAGE:.0%}"
        )
    return None


def verify_prev_close_alignment(
    rows: Sequence[NormalizedRow],
    previous_closes: Mapping[str, float],
    target_date: date,
    sample_size: int = PREV_CLOSE_SAMPLE_SIZE,
) -> Optional[str]:
    """用「昨收 vs 历史收盘价」独立证明这批数据属于目标交易日。

    这条路径不依赖 `f124`：东财的 `f18` 是昨收（不复权），对目标交易日而言，
    `f18` 就等于库里的上一交易日收盘价。于是有两种可观察结果：

    - ``f18 == 上一交易日收盘价`` 且 ``f2 != 上一交易日收盘价`` → 这是**今天**的收盘；
    - ``f2 == 上一交易日收盘价`` → 这还是**上一交易日**的残留，必须整批拒绝。

    两种情况之外的第三种（`f18` 与库里的值对不上）说明两边口径不一致，
    不能作为证明，按「无法判定」处理。

    抽样而非全量：目的是拿到足够的一致样本做判定，不是逐股审计。
    """
    candidates = [
        row for row in rows
        if row.prev_close and row.prev_close > 0
        and previous_closes.get(row.code)
    ]
    if len(candidates) < MIN_PREV_CLOSE_SAMPLES:
        return (
            f"昨收对账样本不足：只有 {len(candidates)} 只同时有昨收与历史收盘价，"
            f"少于 {MIN_PREV_CLOSE_SAMPLES} 只，无法独立证明目标交易日"
        )

    # 均匀抽样，避免只取到列表头部（同板块同价位）的股票
    step = max(1, len(candidates) // max(1, sample_size))
    sample = candidates[::step][:sample_size]

    aligned = 0
    stale = 0
    mismatch = 0
    for row in sample:
        previous = float(previous_closes[row.code])
        if abs(row.prev_close - previous) > previous * 0.005:
            mismatch += 1
            continue
        if abs(row.close - previous) <= previous * 0.005:
            stale += 1
        else:
            aligned += 1

    total = len(sample)
    if aligned == 0:
        if stale == total:
            return (
                f"昨收对账失败：抽样的 {total} 只全部仍是上一交易日收盘价"
                f"（{previous_closes.get(sample[0].code)}），这批数据不是目标交易日的"
            )
        return (
            f"昨收对账失败：抽样的 {total} 只既不匹配上一交易日收盘价，也不构成"
            f"新的收盘（口径不一致 {mismatch} 只），无法证明目标交易日"
        )
    if stale == total:
        return (
            f"昨收对账失败：抽样的 {total} 只全部仍是上一交易日收盘价，这批数据不是"
            f"目标交易日的"
        )
    if stale > total * 0.05:
        return (
            f"昨收对账失败：抽样 {total} 只里有 {stale} 只仍是上一交易日收盘价"
            f"（超过 5%），疑似取到跨日残留"
        )
    return None


def check_fetch_window(fetched_at: datetime, stable_time: dtime = STABLE_TIME) -> Optional[str]:
    """本地取数时刻必须晚于稳定时刻。"""
    if fetched_at.time() < stable_time:
        return (
            f"取数时刻 {fetched_at.strftime('%H:%M:%S')} 早于稳定时刻 "
            f"{stable_time.strftime('%H:%M:%S')}，收盘数据可能仍在刷新"
        )
    return None


# ---------------------------------------------------------------------------
# 恢复
# ---------------------------------------------------------------------------


def recover_batches(submit: Callable[[Dict[str, Any]], Optional[str]]) -> Dict[str, Any]:
    """扫描需要重新提交装载的批次。

    `submit` 由调用方注入（通常包装 `start_load_pipeline`），避免本模块反向
    依赖 views 造成循环导入。返回每个批次处理后的状态。
    """
    result: Dict[str, Any] = {"scanned": 0, "submitted": 0, "skipped": 0, "attention": 0, "details": []}
    from stocks.models import LoadJob

    for manifest in iter_batches():
        state = manifest.get("state")
        if state not in ("ready", "loading", "load_failed"):
            continue
        result["scanned"] += 1
        batch_id = manifest.get("batch_id") or ""
        directory = manifest["directory"]
        try:
            with batch_lock(batch_id):
                job_id = manifest.get("load_job_id") or ""
                job = None
                if job_id:
                    job = LoadJob.objects.filter(job_id=job_id).first()
                if job is not None and job.status == LoadJob.STATUS_COMPLETED:
                    update_manifest(directory, state="completed", error_message="")
                    result["skipped"] += 1
                    result["details"].append({"batch_id": batch_id, "action": "already_completed"})
                    continue
                if job is not None and job.status in (
                    LoadJob.STATUS_QUEUED, LoadJob.STATUS_RUNNING,
                ):
                    result["skipped"] += 1
                    result["details"].append({"batch_id": batch_id, "action": "in_flight"})
                    continue
                attempts = int(manifest.get("load_attempts") or 0)
                if attempts >= MAX_LOAD_ATTEMPTS:
                    update_manifest(directory, state="needs_attention")
                    result["attention"] += 1
                    result["details"].append({"batch_id": batch_id, "action": "needs_attention"})
                    continue
                if job is not None and job.status == LoadJob.STATUS_FAILED:
                    # 上一轮装载确实失败了：先把状态写实，再重提。
                    # 之前 manifest 一直停在 loading，状态机里的 load_failed
                    # 形同虚设，排查时看不出「这批装载失败过」。
                    mark_batch_load_failed(
                        directory, getattr(job, "error_message", "") or "上一轮装载失败"
                    )
                new_job_id = submit(manifest)
                if not new_job_id:
                    result["details"].append({"batch_id": batch_id, "action": "submit_failed"})
                    continue
                update_manifest(
                    directory,
                    state="loading",
                    load_job_id=new_job_id,
                    load_attempts=attempts + 1,
                    error_message="",
                )
                result["submitted"] += 1
                result["details"].append({"batch_id": batch_id, "action": "submitted"})
        except SpotSnapshotError as exc:
            logger.warning("[快照] 恢复批次失败 batch=%s error=%s", batch_id, exc)
            result["details"].append({"batch_id": batch_id, "action": "error", "error": str(exc)})
        except Exception as exc:  # noqa: BLE001
            logger.exception("[快照] 恢复批次异常 batch=%s", batch_id)
            result["details"].append({"batch_id": batch_id, "action": "error", "error": str(exc)})
    return result


def submit_load(manifest: Mapping[str, Any], task_id: str = "") -> str:
    """把 ready 批次提交给装载链路，返回 job_id。

    提交失败（装载队列满、启动异常）时批次保持 ready，由恢复器重试；
    这里不重试，重试策略留在任务层，避免两处各写一套退避。
    """
    from views.restore_backup import start_load_pipeline

    target_date = _as_date(manifest.get("target_date"))
    if target_date is None:
        raise SpotSnapshotError(f"批次 {manifest.get('batch_id')} 的 target_date 非法")
    append_path = batch_csv_dir(target_date, str(manifest.get("batch_id")))
    job = start_load_pipeline(
        "data/daily",
        os.path.relpath(append_path, _base_dir()),
        "stock_daily",
        source_task_ids=[task_id] if task_id else None,
        trigger="spot_snapshot",
    )
    return str(job.get("job_id") or "")


def new_batch_id(target_date: date) -> str:
    """批次 ID：目标日 + UTC 时间戳 + 短随机后缀，与仓库其他 ID 风格一致。"""
    return f"spot_{target_date.strftime('%Y%m%d')}_{datetime.utcnow().strftime('%H%M%S')}_{uuid.uuid4().hex[:8].upper()}"
