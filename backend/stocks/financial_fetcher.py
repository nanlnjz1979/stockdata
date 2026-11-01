"""财务数据抓取执行器：限流、退避、隔离。

新浪接口在并发过高时会抛 ``SSLError``（实测累计 400+ 请求后开始出现），
但它是瞬时的、IP 不封禁（熔断后单发探测 8/8 立刻恢复）。因此策略是
**低并发长时间跑**，而不是高并发快速重试。

并发上限必须落在**进程级**：队列有 N 个 worker，若每个 worker 各自开 4 个
连接，实际并发是 4N，会直接撞上熔断。这里用模块级信号量保证全进程只有
GLOBAL_CONCURRENCY 个在途请求。
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Optional, Sequence

logger = logging.getLogger(__name__)

# 全进程在途请求上限。实测 4 并发零失败、延迟 p90 0.41s、吞吐 13 req/s；
# 16 并发短压测也不报错，但持续跑必然触发 SSLError 风暴。
GLOBAL_CONCURRENCY = 4

# 指数退避序列（秒）。实测熔断为瞬时 SSLError，退避后即可恢复。
RETRY_BACKOFF_SECONDS = (2, 4, 8, 16, 30)

# 单只股票最多重试次数 = len(RETRY_BACKOFF_SECONDS)。
MAX_RETRIES = len(RETRY_BACKOFF_SECONDS)

# 全局熔断检测：连续这么多请求失败就整体暂停。
GLOBAL_BREAKER_THRESHOLD = 10
GLOBAL_BREAKER_SLEEP_SECONDS = 60

_SLOTS = threading.Semaphore(GLOBAL_CONCURRENCY)
_breaker_lock = threading.Lock()
_consecutive_failures = 0


@dataclass
class FetchReport:
    """一批抓取的结果汇总。

    ``failed`` 的股票进隔离列表，不阻塞其余股票 —— 4983 只里有几只网络抖动
    是正常的，为一只股票反复重试会拖垮整体。
    """

    ok: int = 0
    failed: int = 0
    failures: list[dict] = field(default_factory=list)

    def record_failure(self, code: str, error: str) -> None:
        self.failed += 1
        self.failures.append({"code": code, "error": error})
        logger.warning("[财务抓取] %s 失败: %s", code, error)

    def record_success(self) -> None:
        self.ok += 1


def _note_failure() -> None:
    global _consecutive_failures
    with _breaker_lock:
        _consecutive_failures += 1
        if _consecutive_failures >= GLOBAL_BREAKER_THRESHOLD:
            logger.warning(
                "连续 %d 次抓取失败，暂停 %d 秒",
                _consecutive_failures, GLOBAL_BREAKER_SLEEP_SECONDS,
            )
            time.sleep(GLOBAL_BREAKER_SLEEP_SECONDS)
            _consecutive_failures = 0


def _note_success() -> None:
    global _consecutive_failures
    with _breaker_lock:
        _consecutive_failures = 0


def fetch_with_backoff(func: Callable, *args, **kwargs):
    """调用 ``func``，失败时按指数退避重试，超过次数后抛出最后一个异常。

    单只股票失败超过上限就放弃并进隔离列表 —— 不阻塞其余股票。
    """
    last_error: Optional[BaseException] = None
    for attempt in range(MAX_RETRIES + 1):
        try:
            with _SLOTS:
                result = func(*args, **kwargs)
            _note_success()
            return result
        except Exception as exc:  # noqa: BLE001 — 网络异常种类多，统一退避
            last_error = exc
            _note_failure()
            if attempt >= MAX_RETRIES:
                break
            delay = RETRY_BACKOFF_SECONDS[
                min(attempt, len(RETRY_BACKOFF_SECONDS) - 1)
            ]
            logger.warning(
                "抓取失败(%s/%s): %s，%s 秒后重试",
                attempt + 1, MAX_RETRIES + 1, exc, delay,
            )
            time.sleep(delay)
    raise last_error  # type: ignore[misc]


def fetch_many(codes: Sequence[str], mode: str = "incremental") -> FetchReport:
    """并发抓取财务数据，汇总成功与失败。

    ``codes`` 由调用方按报告期新鲜度预先筛好；本函数只负责执行与容错。

    并发度由模块级信号量统一限制（:data:`GLOBAL_CONCURRENCY`），因此这里
    的线程数可以开满 —— 真正的闸门在信号量，不在线程数。串行抓取会让
    全量耗时从 ~20 分钟退化到 ~3 小时（实测单只 2.06s）。
    """
    from concurrent.futures import ThreadPoolExecutor

    from views.financial_data_views import fetch_financial_csv

    report = FetchReport()
    if not codes:
        return report

    def run_one(code):
        try:
            ok, _count, error = fetch_with_backoff(fetch_financial_csv, code, mode)
            return code, ok, error
        except Exception as exc:  # noqa: BLE001
            return code, False, str(exc)

    # 线程数开到信号量的 2 倍，让退避等待期间不空转槽位
    workers = max(1, GLOBAL_CONCURRENCY * 2)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        for code, ok, error in executor.map(run_one, codes):
            if ok:
                report.record_success()
            else:
                report.record_failure(code, error or "抓取失败")
    return report
