"""全市场日终快照任务。

一次任务替代约 5400 个逐股请求：拉全市场分页快照 → 校验 → 写独立批次目录 →
主动提交装载。16:30 的 `STOCK_Update` 保持开启，作为逐股兜底。

## 为什么装载不放在 finalize

`QueueUpdateTask._run_finalizers` 只在「队列正常跑空且本类型至少成功过一条」时
执行。任务成功但队列被人为停止、熔断或 finalize 自身抛异常时，CSV 会永远躺在
那里没人装载。所以主路径是任务内主动调 `start_load_pipeline`，`finalize` 只做
幂等恢复——即使它一次都没被调用，启动恢复和 16:20 的定时恢复也能兜住。

## 为什么成功要回查 load_job_id

任务返回 True 代表「批次已经交给装载链路」，不代表「已经进 ClickHouse」。如果
任务行拿不到 `load_job_id`，界面就会显示成「下载完成但没入库」，而恢复器又
不知道这个任务对应哪个 job。回查失败就返回失败，让队列重试或恢复器接管。
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime
from typing import Any, Dict, Optional

from .base import BaseTask

logger = logging.getLogger(__name__)

TASK_ID = "SPOT_SNAPSHOT_Update"


class SpotSnapshotTask(BaseTask):
    """全市场日终快照。

    params：
      - ``target_date``：期望写入的交易日，ISO 日期。手工触发必须显式提供；
        调度触发时由 generate() 按当天写入，不接受「默认今天」的隐式行为。
      - ``mode``：``scheduled`` / ``manual``，仅用于日志与任务描述。
    """

    def __init__(self, orm=None):
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    @classmethod
    def taskID(cls) -> str:
        return TASK_ID

    # ------------------------------------------------------------------
    # generate
    # ------------------------------------------------------------------

    def generate(
        self,
        task_type: str = TASK_ID,
        task_desc: str = "",
        params: Optional[Dict[str, Any]] = None,
        priority: int = 1,
        conn=None,
        dry_run: bool = False,
    ) -> Dict[str, int]:
        """交易日生成恰好一条任务；非交易日返回 0 条；日历不可判定时抛异常。

        抛异常而不是「返回 0 条」：日历读不到时静默跳过会让当天数据永久缺失，
        而调度器会把异常记进日志并让计划显示失败。
        """
        from stocks.spot_snapshot import SpotSnapshotError
        from stocks.trading_calendar import CalendarSyncError, is_trading_day

        self.task_type = task_type or TASK_ID
        payload = dict(params or {})
        target_date = _parse_target_date(payload.get("target_date")) or date.today()

        try:
            trading = is_trading_day(target_date)
        except CalendarSyncError as exc:
            raise SpotSnapshotError(f"交易日历不可用或日期超出覆盖范围: {exc}") from exc
        if not trading:
            logger.info("[快照] %s 非交易日，不生成任务", target_date)
            return {"generated": 0, "skipped": 1, "reason": "non_trading_day"}

        if _pending_same_day(self.orm, self.task_type, target_date):
            logger.info("[快照] %s 已有待处理/处理中的快照任务，跳过生成", target_date)
            return {"generated": 0, "skipped": 1, "reason": "duplicate"}

        payload["target_date"] = target_date.isoformat()
        payload.setdefault("mode", "scheduled")
        self.task_desc = task_desc or f"全市场日终快照 {target_date.isoformat()}"
        self.params_str = self._ensure_json_str(payload)
        self.priority = priority

        if dry_run:
            return {"generated": 1, "skipped": 0, "dry_run": 1}

        super().generate()
        logger.info("[快照] 已生成任务 task_id=%s target_date=%s", self.task_id, target_date)
        return {"generated": 1, "skipped": 0}

    # ------------------------------------------------------------------
    # run
    # ------------------------------------------------------------------

    def run(self, conn=None, params_str: Optional[str] = None) -> bool:
        from stocks import spot_snapshot as snapshot
        from stocks.trading_calendar import CalendarSyncError, is_trading_day

        if params_str:
            self.params_str = params_str
        params = _load_params(self.params_str)
        target_date = _parse_target_date(params.get("target_date"))
        if target_date is None:
            # 不允许默认「今天」：手工补历史日期时猜错会写脏数据
            self.record_error("缺少 target_date 参数，拒绝执行")
            return False

        try:
            if not is_trading_day(target_date):
                logger.info("[快照] %s 非交易日，任务直接成功跳过", target_date)
                return True
        except CalendarSyncError as exc:
            self.record_error(f"交易日历不可用: {exc}")
            return False

        # 同日已有批次：不重复抓取，按状态走幂等成功或恢复
        existing = snapshot.find_batch(target_date)
        if existing is not None:
            return self._resume_existing(existing, target_date)

        return self._build_batch(target_date, conn)

    def _resume_existing(self, manifest: Dict[str, Any], target_date: date) -> bool:
        """同日批次已存在时：completed 幂等成功，其余状态只补提交、不重新取数。

        补提交前必须先看 LoadJob 的状态：`recover_batches()` 会跳过 queued/running
        的作业，这里原本无条件重提，于是 15:45 跑完、16:45 手工补抓同一天时会
        给同一个批次注册**第二个** LoadJob。装载链路是单并发的，重复提交会把批次
        排到队尾，并让同一个 append_path 被两个作业先后处理。
        """
        from stocks import spot_snapshot as snapshot

        state = manifest.get("state")
        batch_id = str(manifest.get("batch_id") or "")
        directory = manifest.get("directory") or ""
        if state == "completed":
            return self._bind_completed(manifest, target_date)
        if state not in ("ready", "loading", "load_failed"):
            self.record_error(f"同日批次 {batch_id} 处于 {state}，需人工处理")
            return False

        try:
            with snapshot.batch_lock(batch_id):
                existing_job = self._existing_load_job(manifest)
                if existing_job is not None:
                    status = getattr(existing_job, "status", "")
                    if status == "completed":
                        # 批次已入库，只是 manifest 状态没跟上：补状态再绑任务
                        snapshot.update_manifest(
                            directory, state="completed", error_message="",
                        )
                        return self._bind_completed(manifest, target_date)
                    if status in ("queued", "running"):
                        # 作业还在跑：幂等成功，绝不能再提交一次
                        logger.info(
                            "[快照] 批次 %s 的 LoadJob %s 仍在 %s，跳过重复提交",
                            batch_id, getattr(existing_job, "job_id", ""), status,
                        )
                        return self._verify_task_binding(
                            str(getattr(existing_job, "job_id", "") or "")
                        )

                attempts = int(manifest.get("load_attempts") or 0)
                if attempts >= snapshot.MAX_LOAD_ATTEMPTS:
                    self.record_error(
                        f"批次 {batch_id} 装载重试已达 {attempts} 次上限，需人工处理"
                    )
                    return False

                job_id = snapshot.submit_load(manifest, task_id=self.task_id or "")
                if not job_id:
                    raise snapshot.SpotSnapshotError("装载链路未返回 job_id")
                snapshot.update_manifest(
                    directory,
                    state="loading",
                    load_job_id=job_id,
                    load_attempts=attempts + 1,
                    error_message="",
                )
        except Exception as exc:  # noqa: BLE001
            logger.exception("[快照] 恢复批次失败 batch=%s", batch_id)
            self.record_error(f"批次 {batch_id} 装载提交失败: {exc}")
            return False
        return self._verify_task_binding(job_id)

    @staticmethod
    def _existing_load_job(manifest: Dict[str, Any]):
        """按 manifest 里的 load_job_id 查 LoadJob；查不到或出错返回 None。"""
        job_id = str(manifest.get("load_job_id") or "")
        if not job_id:
            return None
        try:
            from stocks.models import LoadJob

            return LoadJob.objects.filter(job_id=job_id).first()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[快照] 查询 LoadJob %s 失败: %s", job_id, exc)
            return None

    def _bind_completed(self, manifest: Dict[str, Any], target_date: date) -> bool:
        """批次已入库：把当前任务挂到那个 LoadJob 上，再幂等返回成功。"""
        job_id = str(manifest.get("load_job_id") or "")
        if not job_id:
            self.record_error(
                f"同日批次 {manifest.get('batch_id')} 已 completed 但没有 load_job_id"
            )
            return False
        try:
            from stocks.tasks.tasksOrm import QtasksOrm

            QtasksOrm.get_instance().update_task_load_state(
                [self.task_id],
                load_job_id=job_id,
                load_status="completed",
                loaded_at=datetime.now(),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[快照] 绑定已完成批次失败 task=%s: %s", self.task_id, exc)
        return True

    def _build_batch(self, target_date: date, conn) -> bool:
        """取数 → 校验 → 落盘 → 发布 → 提交装载。任何一步失败都不留可装载批次。"""
        from stocks import spot_snapshot as snapshot

        try:
            fetched = snapshot.fetch_all_spot()
        except Exception as exc:  # noqa: BLE001
            self.record_error(f"取数失败: {exc}")
            return False

        window_error = snapshot.check_fetch_window(fetched.fetched_at)
        if window_error:
            self.record_error(window_error)
            return False

        try:
            pool, listing_dates = _load_pool()
            if not pool:
                raise snapshot.SpotSnapshotError("stock_info 股票主目录为空")
            no_trade = _load_no_trade_codes(target_date)
            delisted = _load_delisted_codes()
            classification = snapshot.classify_rows(
                fetched.rows, pool, no_trade, delisted, listing_dates, target_date,
            )
        except Exception as exc:  # noqa: BLE001
            self.record_error(f"股票池或分类失败: {exc}")
            return False

        # 行情日期证明。f124 覆盖充足时它是主判据；覆盖不足（接口不再返回
        # f124，或只对个别股票返回）时不能直接放行，必须用昨收对账这条独立
        # 路径顶上——所以这里先记下覆盖问题，等历史收盘价取回来再定夺。
        coverage_error = snapshot.quote_date_coverage_error(classification)
        quote_error = snapshot.verify_quote_date(classification, target_date)
        if quote_error and not coverage_error:
            self.record_error(quote_error)
            return False

        try:
            previous = snapshot.load_previous_closes(
                conn, target_date, [row.code for row in classification.valid]
            )
        except Exception as exc:  # noqa: BLE001
            self.record_error(str(exc))
            return False

        if coverage_error:
            # 昨收对账：f18（昨收）== 库里的上一交易日收盘价，且收盘价 != 它，
            # 才说明这批数据是今天的收盘。判定不依赖对第三方时间字段语义的猜测。
            alignment_error = snapshot.verify_prev_close_alignment(
                classification.valid, previous, target_date,
            )
            if alignment_error:
                self.record_error(f"{coverage_error}；{alignment_error}")
                return False
            logger.info("[快照] 行情时间覆盖不足，改用昨收对账证明目标交易日")
        elif quote_error:
            # 覆盖充足但日期对不上（取到上一交易日或跨日边界）：没有兜底路径
            self.record_error(quote_error)
            return False

        accepted, scale_rejected, no_reference = snapshot.check_price_scale(
            classification.valid, previous, listing_dates, target_date,
        )

        reasons = snapshot.evaluate_gate(
            classification,
            pool_size=len(pool),
            total_reported=fetched.total_reported,
            raw_rows=fetched.raw_rows,
            price_scale_rejected=scale_rejected,
            no_reference=no_reference,
        )
        if reasons:
            self.record_error("；".join(reasons))
            return False

        batch_id = snapshot.new_batch_id(target_date)
        manifest_extra = {
            "task_id": self.task_id or "",
            "quote_date": max(classification.quote_dates) if classification.quote_dates else "",
            "quote_time": _dominant_quote_time(classification),
            "source": {
                "host": snapshot.SPOT_HOST,
                "fs": snapshot.SPOT_FS,
                "fields": snapshot.SPOT_FIELDS,
                "page_size": snapshot.DEFAULT_PAGE_SIZE,
                "page_sizes": fetched.page_sizes,
                "fetched_at": fetched.fetched_at.isoformat(timespec="seconds"),
            },
            "raw_rows": fetched.raw_rows,
            "total_reported": fetched.total_reported,
            "unique_codes": _count_unique_codes(fetched.rows),
            "duplicate_codes": classification.duplicate_codes,
            "pool_codes": len(pool),
            "returned_pool_codes": len({row.code for row in classification.valid}),
            "missing_codes": sorted(
                classification.unexplained
                + classification.bj_unverifiable
                + classification.not_listed
                + classification.delisted
                + [code for code, _ in classification.no_trade]
            ),
            "missing_classification": classification.missing_breakdown(),
            "invalid_rows": [
                {"code": code, "reason": reason} for code, reason in classification.invalid
            ],
            "extras": sorted(set(classification.extras)),
            "price_scale_rejected": scale_rejected,
            "no_reference_codes": sorted(no_reference),
        }

        try:
            staging, manifest = snapshot.write_staging_batch(
                batch_id, target_date, accepted, manifest_extra,
            )
        except Exception as exc:  # noqa: BLE001
            self.record_error(f"写批次失败: {exc}")
            return False

        try:
            directory = snapshot.publish_batch(staging, target_date, batch_id)
        except Exception as exc:  # noqa: BLE001
            self.record_error(f"发布批次失败: {exc}")
            return False

        try:
            job_id = snapshot.submit_load(manifest, task_id=self.task_id or "")
        except Exception as exc:  # noqa: BLE001
            # 批次保持 ready，恢复器会重提；这里只记录原因
            self.record_error(f"批次已发布但装载提交失败: {exc}")
            return False
        if not job_id:
            self.record_error("装载链路未返回 job_id")
            return False

        snapshot.update_manifest(
            directory, state="loading", load_job_id=job_id, load_attempts=1, error_message="",
        )
        logger.info(
            "[快照] 批次已提交 target=%s batch=%s codes=%s job=%s",
            target_date, batch_id, len(accepted), job_id,
        )
        return self._verify_task_binding(job_id)

    def _verify_task_binding(self, job_id: str) -> bool:
        """回查任务行的 load_job_id；对不上就不算成功。

        查不到任务行**不能**当成成功：`load_job_id` 的回填是尽力而为的
        （`_update_task_load_state` 内部吞异常），任务表被锁、迁移未完成或磁盘
        异常时回填会真的失败。此时报成功，界面显示成「下载完成但没入库」，
        而恢复器也不知道该找哪个 job——正是设计第 3 条不变量要防的情况。
        """
        if not self.task_id:
            return True
        try:
            from stocks.models import Task

            bound = (
                Task.objects.filter(task_id=self.task_id)
                .values_list("load_job_id", flat=True)
                .first()
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[快照] 回查任务装载状态失败 task=%s: %s", self.task_id, exc)
            self.record_error(f"回查任务装载状态失败，无法确认 load_job_id: {exc}")
            return False
        if bound and bound != job_id:
            self.record_error(f"任务已绑定到另一个 LoadJob：{bound} != {job_id}")
            return False
        if not bound:
            # 回填是尽力而为的（_update_task_load_state 内部吞异常），这里补一次
            try:
                from stocks.tasks.tasksOrm import QtasksOrm

                QtasksOrm.get_instance().update_task_load_state(
                    [self.task_id], load_job_id=job_id, load_status="loading",
                )
                bound = (
                    Task.objects.filter(task_id=self.task_id)
                    .values_list("load_job_id", flat=True)
                    .first()
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("[快照] 补写任务装载状态失败 task=%s: %s", self.task_id, exc)
                self.record_error(f"补写任务装载状态失败，无法确认 load_job_id: {exc}")
                return False
        if not bound:
            self.record_error(f"任务未能关联到 LoadJob {job_id}")
            return False
        return True

    # ------------------------------------------------------------------
    # finalize
    # ------------------------------------------------------------------

    @classmethod
    def finalize(cls, stats=None, task_ids=None) -> Optional[str]:
        """只做幂等恢复。真正的装载入口在 run() 里，这里不承担保证。"""
        from stocks import spot_snapshot as snapshot

        try:
            result = snapshot.recover_batches(
                lambda manifest: snapshot.submit_load(manifest)
            )
        except Exception:  # noqa: BLE001
            logger.exception("[快照] finalize 恢复失败")
            return "快照恢复失败"
        if not result.get("scanned"):
            return None
        return (
            f"快照批次恢复：扫描 {result['scanned']}，"
            f"重提 {result['submitted']}，跳过 {result['skipped']}，"
            f"需人工 {result['attention']}"
        )


# ----------------------------------------------------------------------
# 辅助
# ----------------------------------------------------------------------


def _load_params(params_str: Optional[str]) -> Dict[str, Any]:
    try:
        value = json.loads(params_str or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _parse_target_date(value) -> Optional[date]:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value or "").strip()
    if not text:
        return None
    for pattern in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, pattern).date()
        except ValueError:
            continue
    return None


def _pending_same_day(orm, task_type: str, target_date: date) -> bool:
    """队列里已有同一 target_date 的待处理/处理中任务时不再生成。"""
    if orm is None or not hasattr(orm, "list_tasks"):
        return False
    for status in ("待处理", "处理中"):
        try:
            items = orm.list_tasks(status=status, task_type=task_type, limit=1000) or []
        except Exception:  # noqa: BLE001
            continue
        for item in items:
            params = _load_params(item.get("task_params"))
            if _parse_target_date(params.get("target_date")) == target_date:
                return True
    return False


def _load_pool():
    """股票主目录：与 IncrementalUpdateTask.generate 同口径。

    额外排除**已确认退市**的代码：设计 §4.1 要求「排除已确认退市代码，但保留
    pending 退市状态」。实测当前股票池 5577 只与 339 只已确认退市无交集，所以
    这条是隐式成立的——但那是缓存内容恰好如此，不是代码保证。退市股一旦残留在
    `stock_info` 缓存里，它既不会出现在行情快照中（会被算成「无法解释缺失」），
    也不该出现在股票池里，所以这里显式排除。
    """
    from global_config.stock_info import StockInfo
    from stocks.models import DelistedStock
    from stocks.security_codes import is_a_share_code

    delisted = {
        item.code for item in
        DelistedStock.objects.filter(status=DelistedStock.STATUS_CONFIRMED)
    }
    stocks = StockInfo.get_all_stocks(raise_on_error=True) or []
    pool = set()
    listing_dates: Dict[str, Optional[date]] = {}
    for stock in stocks:
        code = str(stock.get("code") or "").strip()
        if not code or not is_a_share_code(code, stock.get("market")):
            continue
        if code in delisted:
            continue
        pool.add(code)
        listing_dates[code] = _parse_target_date(stock.get("listing_date"))
    return pool, listing_dates


def _load_no_trade_codes(target_date: date) -> set:
    from stocks.models import StockNoTradeDaily

    return set(
        StockNoTradeDaily.objects.filter(trade_date=target_date)
        .values_list("code", flat=True)
    )


def _count_unique_codes(rows) -> int:
    """统计东财原始行里的唯一代码数。

    ``fetch_all_spot`` 返回的 rows 是原始 dict（代码在 ``f12``），
    不是 NormalizedRow——早前在这里写 ``row.code``，取数成功后立刻抛
    ``AttributeError: 'dict' object has no attribute 'code'``，快照 100% 失败。
    """
    return len({str(row.get("f12")) for row in rows if row.get("f12")})


def _load_delisted_codes() -> Dict[str, str]:
    from stocks.models import DelistedStock

    return {
        item.code: item.name
        for item in DelistedStock.objects.filter(status=DelistedStock.STATUS_CONFIRMED)
    }


def _dominant_quote_time(classification) -> str:
    """取最新一条行情时间，仅用于排查展示。"""
    moments = [row.quote_moment for row in classification.valid if row.quote_moment]
    if not moments:
        return ""
    return max(moments).isoformat(timespec="seconds")


def recover_job() -> str:
    """16:20 的轻量恢复作业：只重提未完成的装载，不重新请求行情。

    排在 15:45 快照与 16:30 逐股兜底之间。它的存在是为了兜住「任务成功但
    装载没提交上」这种情况——finalize 只在队列正常跑空时执行，靠不住。
    """
    from stocks import spot_snapshot as snapshot

    snapshot.cleanup_staging()
    result = snapshot.recover_batches(lambda manifest: snapshot.submit_load(manifest))
    message = (
        f"快照恢复：扫描 {result['scanned']}，重提 {result['submitted']}，"
        f"跳过 {result['skipped']}，需人工 {result['attention']}"
    )
    logger.info("[快照] %s", message)
    return message
