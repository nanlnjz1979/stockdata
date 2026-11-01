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
from stocks.financial_pit import visible_date_for

logger = logging.getLogger(__name__)


def select_pending_stock_codes(mode='incremental'):
    """按模式挑出这次要抓的股票代码。

    incremental 跳过已落盘的 CSV（断点续传），refresh 强制全量重下。抽成函数是
    为了让生成任务与任何手工补数入口走同一份逻辑——两边各写一遍很容易只改一处。
    """
    from global_config.stock_info import StockInfo

    basics = StockInfo.get_all_stocks()
    stock_codes = [stock.get('code', '') for stock in basics if stock.get('code')]

    financial_data_dir = os.path.join(settings.BASE_DIR, 'data', 'financial_data')
    os.makedirs(financial_data_dir, exist_ok=True)

    downloaded_codes = {
        os.path.splitext(name)[0]
        for name in os.listdir(financial_data_dir)
        if name.endswith('.csv')
    }
    if mode == 'incremental':
        stock_codes = [code for code in stock_codes if code not in downloaded_codes]
        logger.info("已下载%d只股票的金融数据，本次需要下载%d只股票",
                    len(downloaded_codes), len(stock_codes))
    else:
        logger.info("refresh 模式：全量重下 %d 只股票的金融数据", len(stock_codes))
    return stock_codes, downloaded_codes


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


def build_financial_rows(code, reports, abstract=None):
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
        publish = None
        update = None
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
            if publish is None:
                publish = _parse_publish_date(record.get("公告日期"))
            if update is None:
                update = _parse_update_time(record.get("更新日期"))

        visible, status = visible_date_for(report_period, update, None)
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

        rows = build_financial_rows(code, reports, abstract=abstract)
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


class FinancialDataGenerateView(APIView):
    """生成财务数据更新任务（入队，不执行）。

    POST ``/api/stocks/update/financial_data/generate``
      - 默认 incremental：只给本地还没有 CSV 的股票生成任务（断点续传）
      - ``mode=refresh``：全部股票重新生成，用于财报季刷新
      - ``dry_run=1``：只预览将生成的条数

    抓取只写 CSV，装载要等队列跑空后统一做。
    """

    def post(self, request):
        from db.db_pool import get_conn, put_conn
        from stocks.tasks import FinancialDataTask, QtasksOrm

        data = getattr(request, "data", None) or {}
        mode = str(request.query_params.get("mode") or data.get("mode") or "incremental").strip().lower()
        if mode not in ("incremental", "refresh"):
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
            label = "强制刷新" if mode == "refresh" else "增量"
            if not generated and result.get("nothing_pending"):
                message = "所有股票的财务数据都已下载，无需增量更新；如需强制刷新请用 mode=refresh"
            elif dry_run:
                message = f"将生成 {generated} 个财务数据任务（{label}）"
            else:
                message = f"已生成 {generated} 个财务数据任务（{label}）"
            if result.get("skipped_duplicate"):
                message += f"，跳过重复 {result['skipped_duplicate']} 个"
            return Response({
                "success": True,
                "dry_run": dry_run,
                "mode": mode,
                "message": message,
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
