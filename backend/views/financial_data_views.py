"""财务数据抓取（生成队列任务 -> 逐只抓取写 CSV -> 队列跑空后装载）。

路由：``/api/stocks/update/financial_data/generate``。

数据源是新浪三大报表（利润表/资产负债表/现金流量表），而不是关键指标摘要。
原因：摘要接口不返回「更新日期」，无法定位财务报告的可见时点，而没有可见时点
就无法做时点安全的回测。每期记录会带上 ``visible_date``（该期最早可用于交易
信号的交易日）与 ``pit_status``（可见时点可信度）。

和指数日线同一套模式：接口只把任务写进 ``tasks`` 表，真正抓取由任务队列消费，
每只股票一条任务，「计划任务」页能看到每一条。装载是整目录的批量操作，由队列
跑空后的收尾统一触发（见 ``FinancialDataTask.finalize``），不在单个任务里做。

``fetch_financial_csv`` 是抓取单只股票的唯一实现，队列任务直接调用它。
"""

import csv
import logging
import os
from datetime import date, datetime

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

import pandas as pd
from django.conf import settings

from global_config.data_fetch import AkshareFetcher
from stocks.financial_pit import next_trading_day, visible_date_for

logger = logging.getLogger(__name__)


# 财务 CSV 所在目录。抽成模块常量便于测试替换。
FINANCIAL_DATA_DIR = os.path.join(settings.BASE_DIR, 'data', 'financial_data')

# 单次抓取的预计体积（KB），用于界面预估。
# 实测 num=30 为 576KB、num=1000 为 1975KB。
ESTIMATED_KB_PER_REQUEST = {"incremental": 576, "full": 1975}

# 每只股票要抓三张报表 + 一份关键指标摘要。
STATEMENTS_PER_STOCK = 3


def local_max_report_period(code: str):
    """返回本地 CSV 中该股票已有的最大报告期（YYYY-MM-DD）。

    用于增量判定 —— 「本地最新报告期落后于目标报告期」才需要重抓。

    这是修复现有缺陷的关键：旧实现按「CSV 文件是否存在」判断，首次全量
    下载后每天生成的必然是 0 条任务，财务数据永不刷新。而报告期会随新财报
    发布而推进，「文件在」并不代表「内容是最新的」。
    """
    path = os.path.join(FINANCIAL_DATA_DIR, f"{code}.csv")
    if not os.path.exists(path):
        return None
    latest = None
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as fh:
            for record in csv.DictReader(fh):
                value = (record.get("date") or "").strip()
                if value and (latest is None or value > latest):
                    latest = value
    except Exception:
        logger.exception("读取本地财务快照失败 code=%s", code)
        return None
    return latest


def target_report_period() -> str:
    """探测新浪当前最新报告期（YYYY-MM-DD）。

    实测新浪各股票的期数一致（600519 与 000001 的利润表均到 20260930），
    因此取一只代表股票的最大报告期即可，不必逐只探测。
    """
    from global_config.data_fetch import AkshareFetcher
    try:
        fetcher = AkshareFetcher()
        df = fetcher.fetch_stock_financial_report("sh600519", "利润表", num=30)
        periods = [str(v) for v in df["报告日"].tolist()]
        if not periods:
            return ""
        best = max(periods)
        return f"{best[:4]}-{best[4:6]}-{best[6:8]}"
    except Exception:
        logger.exception("探测新浪最新报告期失败")
        return ""


def select_pending_stock_codes(mode='incremental'):
    """按模式挑出这次要抓的股票代码。

    incremental：只抓「本地最新报告期落后于新浪目标报告期」的股票。
    full：全量重抓。

    返回 (待抓代码列表, 统计字典)。
    """
    from global_config.stock_info import StockInfo

    basics = StockInfo.get_all_stocks()
    stock_codes = [stock.get('code', '') for stock in basics if stock.get('code')]

    os.makedirs(FINANCIAL_DATA_DIR, exist_ok=True)

    if mode == 'full':
        # 全量模式不只抓当前股票池：已退市/暂停上市但本地仍有历史 CSV 的代码
        # 也要保留，否则“全量历史回填”会悄悄丢掉这些样本。
        known = set(stock_codes)
        for name in os.listdir(FINANCIAL_DATA_DIR):
            code, ext = os.path.splitext(name)
            if ext.lower() == ".csv" and len(code) == 6 and code.isdigit():
                known.add(code)
        stock_codes = sorted(known)
        logger.info("full 模式：全量重抓 %d 只股票的财务数据", len(stock_codes))
        return list(stock_codes), {
            "total": len(stock_codes),
            "skipped_fresh": 0,
            "skipped_duplicate": 0,
            "mode": mode,
        }

    target = target_report_period()
    if not target:
        logger.warning("无法探测新浪最新报告期，本轮不生成任务")
        return [], {
            "total": len(stock_codes),
            "skipped_fresh": len(stock_codes),
            "skipped_duplicate": 0,
            "mode": mode,
            "target_report_period": "",
        }

    pending = []
    skipped_fresh = 0
    for code in stock_codes:
        local = local_max_report_period(code)
        if local is None or local < target:
            pending.append(code)
        else:
            skipped_fresh += 1
    logger.info("增量模式：目标报告期 %s，需抓 %d 只，已最新 %d 只",
                target, len(pending), skipped_fresh)
    return pending, {
        "total": len(stock_codes),
        "skipped_fresh": skipped_fresh,
        "skipped_duplicate": 0,
        "mode": mode,
        "target_report_period": target,
    }


def _abstract_columns():
    """gjzb（关键指标摘要）提供的 80 个衍生指标列名。

    三大报表只给原始科目，ROE / 毛利率 / 资产负债率这些衍生指标只有
    gjzb 才有。两者按报告期合并成完整宽表。

    gjzb 不返回「更新日期」，所以它只提供**数值**；可见时点一律由三大报表
    的「更新日期」决定。
    """
    from global_config.data_fetch import CHINESE_TO_ENGLISH_MAPPING

    return sorted(set(CHINESE_TO_ENGLISH_MAPPING.values()))


_ABSTRACT_COLUMNS = _abstract_columns()


def _parse_update_time(text):
    """把新浪「更新日期」解析成 datetime；无法解析返回 None。"""
    text = str(text or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(text[:19], fmt)
        except ValueError:
            continue
    return None


def _parse_publish_date(text):
    """把新浪「公告日期」解析成 date；无法解析返回 None。

    该字段已知按财年循环错位（同一披露日被复用到相邻年份的同期报告期），
    只作审计留存，**不参与**可见时点计算。
    """
    text = str(text or "").strip()
    if not text:
        return None
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(text[:10] if fmt == "%Y-%m-%d" else text[:8], fmt).date()
        except ValueError:
            continue
    return None


def build_financial_rows(code, reports, abstract=None, trading_days=None):
    """把三大报表与关键指标摘要合成 stock_fin 的宽行。

    ``reports`` 是 {source: DataFrame}，新浪返回的结构是**转置**的：
    每行一个报告期，每列一个项目（如「营业总收入」），另有「报告日」「公告日期」
    「更新日期」等元信息列。

    ``abstract`` 是 gjzb（关键指标摘要）表：同为「每行一个报告期、每列一个指标」，
    但列名是「指标」而列值按报告期展开，需要转置后才能与三大报表按报告期合并。

    两者的分工：
    - 三大报表提供**原始科目**与**可见时点**（「更新日期」只在这里有）；
    - gjzb 提供 80 个**衍生指标**（ROE / 毛利率 / 资产负债率…）与每股指标，
      它不返回「更新日期」，因此只贡献数值。

    返回每期一行的字典列表，列与 csv_contract 的 stock_fin 清单一致。
    缺失科目写 None（入库后为 NULL），**绝不写 0** —— 早期实现在装载阶段把空值
    落成了 0，导致「没有披露数据」与「数值为零」无法区分。
    """
    from global_config.data_fetch import (
        CHINESE_TO_ENGLISH_MAPPING,
        SINA_ITEM_TO_COLUMN,
    )

    frames = []
    for frame in (reports or {}).values():
        if frame is None or getattr(frame, "empty", True):
            continue
        working = frame.copy()
        working["报告日"] = working["报告日"].astype(str)
        frames.append(working)
    if not frames:
        return []

    # 报告期集合取三表并集
    periods = set()
    for working in frames:
        periods.update(working["报告日"].tolist())
    if abstract is not None and not getattr(abstract, "empty", True):
        for iso in abstract["date"].astype(str).tolist():
            periods.add(iso.replace("-", ""))
    if not periods:
        return []

    # gjzb 经 :meth:`AkshareFetcher.fetch_stock_financial_data` 后已是**转换后的宽表**
    # （code/date/CM_* 形态），不是原始的「选项/指标」形态。直接按报告期取值即可。
    abstract_values = {}
    if abstract is not None and not getattr(abstract, "empty", True):
        working = abstract.copy()
        working["date"] = working["date"].astype(str)
        for _, record in working.iterrows():
            iso = str(record["date"])
            bucket = abstract_values.setdefault(iso, {})
            for column in _ABSTRACT_COLUMNS:
                if column not in working.columns:
                    continue
                value = record[column]
                bucket[column] = None if pd.isna(value) else float(value)

    rows = []
    for period in sorted(periods):
        try:
            report_period = datetime.strptime(period, "%Y%m%d").date()
        except ValueError:
            continue

        # 目标列固定，缺失一律写 None —— 宽表每行列集必须一致，
        # 否则写 CSV 时会出现列数漂移，且「缺失」与「零」无法区分。
        items = {column: None for column in SINA_ITEM_TO_COLUMN.values()}
        items.update({column: None for column in _ABSTRACT_COLUMNS})
        iso_period = f"{period[:4]}-{period[4:6]}-{period[6:8]}"
        for column, value in abstract_values.get(iso_period, {}).items():
            items[column] = value
        publish_dates = []
        update_times = []
        for working in frames:
            matched = working[working["报告日"] == period]
            if matched.empty:
                continue
            record = matched.iloc[0]
            for item, value in record.items():
                column = SINA_ITEM_TO_COLUMN.get(str(item).strip())
                if column is None:
                    continue
                items[column] = None if pd.isna(value) else float(value)
            if parsed := _parse_publish_date(record.get("公告日期")):
                publish_dates.append(parsed)
            if parsed := _parse_update_time(record.get("更新日期")):
                update_times.append(parsed)

        # 一行财务数据来自三张表，只有最后一张表也更新后，整行才完整可见。
        # 若取第一张表的更新时间，会把资产负债表的晚到修订提前暴露，造成前视。
        publish = max(publish_dates) if publish_dates else None
        update = max(update_times) if update_times else None
        quarter = f"{(report_period.month - 1) // 3 + 1:02d}"
        quarterly_series = {quarter: [(report_period, update)]} if update else None
        visible, status = visible_date_for(report_period, update, quarterly_series)
        visible = next_trading_day(visible, trading_days)
        row = {"code": code, "date": report_period.isoformat()}
        row.update(items)
        row["visible_date"] = visible.isoformat()
        row["pit_status"] = status
        row["source_updated_at"] = update.strftime("%Y-%m-%d %H:%M:%S") if update else None
        row["source_publish_date"] = publish.isoformat() if publish else None
        rows.append(row)
    return rows


def fetch_financial_csv(code, mode="incremental"):
    """抓单只股票的财务数据并写 CSV，返回 (成功, 行数, 错误信息)。

    抓新浪三大报表（利润表/资产负债表/现金流量表）。单表失败不阻塞其它表 ——
    缺一张表只是少几列指标，不该让整只股票失败。

    ``mode`` 决定抓取范围：incremental 只取最近 30 期（实测单次 576KB），
    full 取全部历史（实测单次 1975KB）。
    """
    from global_config.data_fetch import SINA_STATEMENT_TYPES

    financial_data_dir = os.path.join(settings.BASE_DIR, 'data', 'financial_data')
    os.makedirs(financial_data_dir, exist_ok=True)
    try:
        fetcher = AkshareFetcher()
        num = 1000 if mode == "full" else 30
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        reports = {}
        for source, statement in SINA_STATEMENT_TYPES.items():
            try:
                reports[source] = fetcher.fetch_stock_financial_report(
                    f"{prefix}{code}", statement, num=num
                )
            except Exception as exc:
                logger.warning("股票%s的%s抓取失败: %s", code, statement, exc)

        # gjzb 提供 80 个衍生指标（ROE/毛利率/资产负债率…），三大报表没有；
        # 它不返回「更新日期」，所以只贡献数值，可见时点仍由三大报表决定。
        abstract = None
        try:
            abstract = fetcher.fetch_stock_financial_data(code)
        except Exception as exc:
            logger.warning("股票%s的关键指标摘要抓取失败: %s", code, exc)

        trading_days = None
        try:
            from stocks.trading_calendar import get_published_calendar
            trading_days = {
                day for day, is_open in get_published_calendar().items() if is_open
            }
        except Exception as exc:
            logger.warning("股票%s读取交易日历失败，财务可见日退化为跳过周末: %s", code, exc)

        rows = build_financial_rows(
            code, reports, abstract=abstract, trading_days=trading_days,
        )
        if not rows:
            return (False, 0, "没有获取到有效数据")
        df = pd.DataFrame(rows)
        csv_file_path = os.path.join(financial_data_dir, f"{code}.csv")
        df.to_csv(csv_file_path, index=False, encoding='utf-8')
        logger.info("成功保存股票%s的金融数据到%s，共%d条记录", code, csv_file_path, len(df))
        return (True, len(df), None)
    except Exception as e:
        logger.exception("处理股票%s的金融数据失败", code)
        return (False, 0, str(e))


class FinancialDataStatusView(APIView):
    """财务数据抓取状态：距上次抓取多久、待抓多少只、预估代价。

    界面用它显示「上次抓取」时间与预估流量/耗时。

    注意「上次抓取」与「数据最新（报告期）」是两个概念：前者是我什么时候去
    新浪抓的，后者是抓到的最新一期报告是哪期。报告期不变不代表内容不变
    （新浪可能发布修订版），所以「距上次」才是刷新建议的依据。
    """

    def get(self, request):
        last_run_at = None
        try:
            from stocks.models import Task

            latest = (
                Task.objects
                .filter(
                    task_type='FINANCIAL_DATA_Update',
                    status__in=('成功', 'success', 'done', 'finished'),
                    ended_at__isnull=False,
                )
                .order_by('-ended_at')
                .values_list('ended_at', flat=True)
                .first()
            )
            if latest:
                last_run_at = latest.isoformat(timespec='seconds')
        except Exception:
            logger.exception("读取财务任务历史失败")

        if last_run_at is None:
            try:
                files = [
                    os.path.join(FINANCIAL_DATA_DIR, name)
                    for name in os.listdir(FINANCIAL_DATA_DIR)
                    if name.endswith('.csv')
                ]
                if files:
                    newest = max(os.path.getmtime(path) for path in files)
                    last_run_at = datetime.fromtimestamp(newest).isoformat(timespec='seconds')
            except Exception:
                logger.exception("读取财务目录 mtime 失败")

        days_since = None
        if last_run_at:
            try:
                stamp = datetime.fromisoformat(last_run_at)
                if stamp.tzinfo is None:
                    stamp = stamp.astimezone()
                days_since = (datetime.now(stamp.tzinfo) - stamp).days
            except (TypeError, ValueError):
                days_since = None

        pending, stats = select_pending_stock_codes("incremental")
        per_request_kb = ESTIMATED_KB_PER_REQUEST["incremental"]
        estimated_mb = round(len(pending) * STATEMENTS_PER_STOCK * per_request_kb / 1024)
        # 实测单表约 0.3s、并发 4 时吞吐约 13 req/s
        estimated_minutes = (
            max(1, round(len(pending) * STATEMENTS_PER_STOCK / 13 / 60)) if pending else 0
        )

        return Response({
            "last_run_at": last_run_at,
            "days_since": days_since,
            "target_report_period": stats.get("target_report_period"),
            "pending_codes": len(pending),
            "total_codes": stats.get("total", 0),
            "estimated_mb": estimated_mb,
            "estimated_minutes": estimated_minutes,
        })


class FinancialDataGenerateView(APIView):
    """生成财务数据更新任务（入队，不执行）。

    POST ``/api/stocks/update/financial_data/generate``
      - 默认 incremental：只给「本地最新报告期落后于新浪最新报告期」的股票生成任务
      - ``mode=full``：全部股票重新生成，用于首次接入或数据损坏时重抓
      - ``dry_run=1``：只预览将生成的条数与预估代价

    抓取只写 CSV，装载要等队列跑空后统一做。

    注意 incremental 的判定依据是**报告期新鲜度**，不是「CSV 文件是否存在」。
    旧实现按文件存在与否判断，首次全量下载后每天生成的必然是 0 条任务，
    财务数据永远不刷新。
    """

    def post(self, request):
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import FinancialDataTask, QtasksOrm

        data = getattr(request, "data", None) or {}
        mode = str(request.query_params.get("mode") or data.get("mode") or "incremental").strip().lower()
        if mode not in ("incremental", "full"):
            mode = "incremental"
        dry_run = str(
            request.query_params.get("dry_run") or data.get("dry_run") or ""
        ).lower() in ("1", "true", "yes")

        conn = None
        try:
            orm = QtasksOrm.get_instance()
            conn = get_conn()
            result = FinancialDataTask(orm).generate(
                FinancialDataTask.taskID(),
                "更新财务数据",
                params={"mode": mode},
                priority=1,
                conn=conn,
                dry_run=dry_run,
            )
            generated = int(result.get("generated", 0))
            label = "全量重抓" if mode == "full" else "增量刷新"

            # 预估代价：实测 num=30 为 576KB/次、num=1000 为 1975KB/次，
            # 每只股票 3 张报表；单表约 0.3s、并发 4 时吞吐约 13 req/s。
            per_request_kb = ESTIMATED_KB_PER_REQUEST[mode]
            estimated_mb = round(generated * STATEMENTS_PER_STOCK * per_request_kb / 1024)
            estimated_minutes = max(1, round(generated * STATEMENTS_PER_STOCK / 13 / 60)) if generated else 0

            if not generated and mode == "incremental":
                message = "本地报告期均已是最新，无需增量更新；如需重抓请用 mode=full"
            elif dry_run:
                message = (
                    f"将生成 {generated} 个财务数据任务（{label}）"
                    f"，预计流量约 {estimated_mb}MB、耗时约 {estimated_minutes} 分钟"
                )
            else:
                message = f"已生成 {generated} 个财务数据任务（{label}）"
            if result.get("skipped_duplicate"):
                message += f"，跳过重复 {result['skipped_duplicate']} 个"
            if result.get("skipped_fresh"):
                message += f"，报告期已最新跳过 {result['skipped_fresh']} 个"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "mode": mode,
                "message": message,
                "estimated_mb": estimated_mb,
                "estimated_minutes": estimated_minutes,
                **result,
            })
        except Exception as exc:
            logger.exception("生成财务数据任务失败")
            return Response(
                {"success": False, "message": f"生成失败: {exc}"},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
        finally:
            if conn:
                put_conn(conn)
