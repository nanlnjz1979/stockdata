"""行情分析页接口（市场概览 / 行业排行 / 行业成分 / 个股财务）。

路由：``/api/stocks/analysis/...``。数据全部实时查 ClickHouse，不落缓存；
涨跌幅等比率以百分比数值（非小数）返回。
"""

import logging
import re

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

# 申万代码去后缀与 sw_industry_api 共用，避免两处各写一份归一化逻辑。
from views.sw_industry_api import _normalize_sw_code

logger = logging.getLogger(__name__)

# ClickHouse stock_fin 表字段 -> 中文名映射；顺序即查询列顺序，勿随意调整
FINANCIAL_FIELDS = {
    # 常用指标 (CM)
    "CM_NPAS": "归母净利润",
    "CM_TOR": "营业总收入",
    "CM_OC": "营业成本",
    "CM_NP": "净利润",
    "CM_NRNP": "扣非净利润",
    "CM_TSE_NA": "股东权益合计(净资产)",
    "CM_GW": "商誉",
    "CM_NOCF": "经营现金流量净额",
    "CM_BEPS": "基本每股收益",
    "CM_NAPS": "每股净资产",
    "CM_CFPS": "每股现金流",
    "CM_ROE": "净资产收益率(ROE)",
    "CM_ROA": "总资产报酬率(ROA)",
    "CM_GM": "毛利率",
    "CM_NPM": "销售净利率",
    "CM_PER": "期间费用率",
    "CM_ALR": "资产负债率",
    # 每股指标 (PSI)
    "PSI_BEPS": "每股收益(基本)",
    "PSI_DEPS": "每股收益(稀释)",
    "PSI_DEPS_LSC": "摊薄每股收益(最新股数)",
    "PSI_DNAPS_PSC": "摊薄每股净资产(期末股数)",
    "PSI_ANAPS_PSC": "调整每股净资产(期末股数)",
    "PSI_NAPS_LSC": "每股净资产(最新股数)",
    "PSI_OCFPS": "每股经营现金流",
    "PSI_NCFPS": "每股现金流量净额",
    "PSI_FCFFPS": "每股企业自由现金流",
    "PSI_FCFEPS": "每股股东自由现金流",
    "PSI_UPPS": "每股未分配利润",
    "PSI_CRPS": "每股资本公积金",
    "PSI_SRPS": "每股盈余公积金",
    "PSI_REPS": "每股留存收益",
    "PSI_ORPS": "每股营业收入",
    "PSI_TORPS": "每股营业总收入",
    "PSI_EBITPS": "每股息税前利润",
    # 盈利能力 (PCP)
    "PCP_ROE": "净资产收益率(平均)",
    "PCP_DROE": "摊薄净资产收益率",
    "PCP_AROE": "净资产收益率(平均)",
    "PCP_AROE_ENR": "净资产收益率(平均,扣非)",
    "PCP_DROE_ENR": "摊薄净资产收益率(扣非)",
    "PCP_EBITM": "息税前利润率",
    "PCP_ROA": "总资产报酬率",
    "PCP_ROTC": "总资本回报率",
    "PCP_ROIC": "投入资本回报率",
    "PCP_AROAAt_EI": "息前税后总资产报酬率(平均)",
    "PCP_GM": "毛利率",
    "PCP_NPM": "销售净利率",
    "PCP_CEPR": "成本费用利润率",
    "PCP_OPM": "营业利润率",
    "PCP_ANPMTA": "总资产净利率(平均)",
    "PCP_ANPMTA_IMI": "总资产净利率(平均,含少数股东)",
    # 成长能力 (GCP)
    "GCP_NPAS": "归母净利润(成长)",
    "GCP_TOR": "营业总收入(成长)",
    "GCP_NP": "净利润(成长)",
    "GCP_NRNP": "扣非净利润(成长)",
    "GCP_TORGR": "营业总收入增长率",
    "GCP_GRNPAPC": "归母净利润增长率",
    # 收益质量 (EQL)
    "EQL_NOCF_SR": "经营净现金/销售收入",
    "EQL_NOCF_TOR": "经营现金净流量/营业总收入",
    "EQL_CER": "成本费用率",
    "EQL_PER": "期间费用率",
    "EQL_CSR": "销售成本率",
    "EQL_NOCF_NPAPC": "经营净现金/归母净利润",
    "EQL_IT_TP": "所得税/利润总额",
    # 财务风险 (FR)
    "FR_CR": "流动比率",
    "FR_QR": "速动比率",
    "FR_CQR": "保守速动比率",
    "FR_ALR": "资产负债率",
    "FR_EM": "权益乘数",
    "FR_EM_IMINA": "权益乘数(含少数股权)",
    "FR_DER": "产权比率",
    "FR_CashR": "现金比率",
    # 营运能力 (OCP)
    "OCP_ART": "应收账款周转率",
    "OCP_ARTD": "应收账款周转天数",
    "OCP_IT": "存货周转率",
    "OCP_ITD": "存货周转天数",
    "OCP_TAT": "总资产周转率",
    "OCP_TATD": "总资产周转天数",
    "OCP_CAT": "流动资产周转率",
    "OCP_CATD": "流动资产周转天数",
    "OCP_APT": "应付账款周转率",
}
# 单次行业成分查询的返回上限，避免异常行业把响应撑大
MAX_INDUSTRY_STOCKS = 2000


def _day_text(value):
    text = str(value or "")
    if "T" in text or " " in text:
        text = text.split("T")[0].split(" ")[0]
    return text


def _market_breadth(rows):
    advancers = decliners = unchanged = sample_count = 0
    amount = 0.0
    for close, previous_close, traded_amount in rows:
        if close is None or previous_close is None:
            continue
        sample_count += 1
        amount += float(traded_amount or 0)
        if close > previous_close:
            advancers += 1
        elif close < previous_close:
            decliners += 1
        else:
            unchanged += 1
    return {
        "advancers": advancers,
        "decliners": decliners,
        "unchanged": unchanged,
        "sample_count": sample_count,
        "amount": amount,
    }


def _rank_industries(current_rows, previous_rows):
    previous_by_code = {row[0]: row for row in previous_rows}
    ranked = []
    for code, name, close, component_count in current_rows:
        previous = previous_by_code.get(code)
        if close is None or not previous or previous[2] in (None, 0):
            continue
        ranked.append({
            "industry_code": code,
            "name": name,
            "change_percent": round((float(close) / float(previous[2]) - 1) * 100, 2),
            "component_count": int(component_count or 0),
        })
    ranked.sort(key=lambda item: item["change_percent"], reverse=True)
    return ranked


def _financial_records(rows):
    records = []
    for row in rows:
        metrics = {
            field: value
            for field, value in zip(FINANCIAL_FIELDS, row[1:])
            if value is not None
        }
        records.append({"date": _day_text(row[0]), "metrics": metrics})
    records.sort(key=lambda item: item["date"])
    return records


def _get_dates(conn, table, date_column="date"):
    rows = conn.execute(
        f"SELECT DISTINCT toDate({date_column}) FROM {table} "
        f"ORDER BY toDate({date_column}) DESC LIMIT 2"
    )
    return [_day_text(row[0]) for row in rows or []]


class MarketOverviewView(APIView):
    """GET /api/stocks/analysis/market-overview —— 市场概览。

    返回主要指数快照与「两日收盘价齐全」股票的多空家数统计（advancers/
    decliners/unchanged/amount）。样本不足时以 note 说明，计数置 0。
    """

    def get(self, request):
        from db.db_pool import get_conn, put_conn

        conn = None
        try:
            conn = get_conn()
            stock_dates = _get_dates(conn, "default.stock_daily")
            indices = conn.execute(
                """
                SELECT code, argMax(name, date), max(date), argMax(close, date)
                FROM default.index_daily
                WHERE date >= today() - 30
                GROUP BY code
                ORDER BY code
                LIMIT 12
                """
            )
            index_items = [
                {"code": row[0], "name": row[1], "date": _day_text(row[2]), "close": row[3]}
                for row in indices or []
            ]
            breadth = _market_breadth([])
            note = "暂无完整的两日股票行情，涨跌统计不可用。"
            date = stock_dates[0] if stock_dates else ""

            if len(stock_dates) >= 2:
                current_date, previous_date = stock_dates[:2]
                rows = conn.execute(
                    """
                    SELECT
                        maxIf(close, day = %(current)s),
                        maxIf(close, day = %(previous)s),
                        maxIf(amount, day = %(current)s)
                    FROM
                    (
                        SELECT
                            code,
                            toDate(date) AS day,
                            argMax(close, _version) AS close,
                            argMax(amount, _version) AS amount
                        FROM default.stock_daily
                        WHERE toDate(date) IN (%(current)s, %(previous)s)
                        GROUP BY code, day
                    )
                    GROUP BY code
                    HAVING count() = 2
                    SETTINGS max_execution_time = 30
                    """,
                    {"current": current_date, "previous": previous_date},
                )
                breadth = _market_breadth(rows or [])
                note = "仅统计两日收盘价齐全的股票。" if breadth["sample_count"] else "两日数据中没有可比较的股票。"

            return Response({
                "date": date,
                "indices": index_items,
                **breadth,
                "note": note,
            })
        except Exception:
            logger.exception("查询市场概览失败")
            return Response({"error": "查询市场概览失败"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class IndustryRankingView(APIView):
    """GET /api/stocks/analysis/industries —— 申万行业涨跌幅排行（降序）。

    仅统计有相邻两个有效观察日的行业；被排除的行业数放在 skipped_count。
    """

    def get(self, request):
        from db.db_pool import get_conn, put_conn

        conn = None
        try:
            conn = get_conn()
            industry_rows = conn.execute(
                """
                SELECT third.industry_code, third.industry_name, third.component_count
                FROM default.sw_industry_data_v AS third
                INNER JOIN default.sw_industry_data_v AS second
                    ON third.parent_industry = second.industry_name
                WHERE second.parent_industry != ''
                ORDER BY third.industry_code
                """
            )
            rows = conn.execute(
                """
                SELECT IndustryCode, toDate(date), argMax(indexClose, _version)
                FROM default.sw_index
                GROUP BY IndustryCode, toDate(date)
                ORDER BY IndustryCode, toDate(date) DESC
                LIMIT 2 BY IndustryCode
                SETTINGS max_execution_time = 30
                """
            )
            values = {}
            for code, day, close in rows or []:
                values.setdefault(code, []).append((_day_text(day), close))

            names = {row[0]: (row[1], row[2]) for row in industry_rows or []}
            current_rows = []
            previous_rows = []
            dates = []
            for code, (name, component_count) in names.items():
                observations = sorted(values.get(code, []), key=lambda item: item[0], reverse=True)
                if len(observations) < 2:
                    continue
                current, previous = observations[:2]
                dates.append(current[0])
                current_rows.append((code, name, current[1], component_count))
                previous_rows.append((code, name, previous[1], component_count))
            ranked = _rank_industries(current_rows, previous_rows)
            skipped_count = max(len(names) - len(ranked), 0)
            date = max(dates) if dates else ""

            return Response({
                "date": date,
                "industries": ranked,
                "skipped_count": skipped_count,
                "note": "缺少相邻有效观察日的行业已排除。" if skipped_count else "",
            })
        except Exception:
            logger.exception("查询申万行业排行失败")
            return Response({"error": "查询申万行业排行失败"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class IndustryStocksView(APIView):
    """GET /api/stocks/analysis/industries/<industry_code>/stocks —— 行业成分股。

    industry_code 需匹配 6 位数字（可带 .SI），否则 400。
    """

    def get(self, request, industry_code):
        from db.db_pool import get_conn, put_conn

        if not re.fullmatch(r"\d{6}(?:\.SI)?", industry_code or ""):
            return Response({"error": "industry_code 格式无效"}, status=status.HTTP_400_BAD_REQUEST)

        # 正则放行了带 .SI 后缀的形式，但库中 industry_code 无后缀；此处统一去后缀，
        # 否则带 .SI 的请求会因直比对不上而静默返回空。
        normalized_code = _normalize_sw_code(industry_code)

        conn = None
        try:
            conn = get_conn()
            rows = conn.execute(
                """
                SELECT industry.industry_code, industry.industry_name,
                       stock.code, stock.stock_name
                FROM default.sw_industry_data_v AS industry
                LEFT JOIN default.sw_industry_stocks_v AS stock
                    ON stock.sw_third_level = industry.industry_name
                WHERE industry.industry_code = %(industry_code)s
                ORDER BY stock.code
                LIMIT %(limit)s
                """,
                {"industry_code": normalized_code, "limit": MAX_INDUSTRY_STOCKS},
            )
            if not rows:
                return Response({"industry_code": normalized_code, "industry_name": "", "stocks": []})
            first = rows[0]
            stocks = [
                {"code": row[2], "name": row[3]}
                for row in rows
                if row[2]
            ]
            return Response({"industry_code": first[0], "industry_name": first[1], "stocks": stocks})
        except Exception:
            logger.exception("查询行业成分股失败")
            return Response({"error": "查询行业成分股失败"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)


class StockFinancialsView(APIView):
    """GET /api/stocks/analysis/stocks/<code>/financials —— 个股财务指标。

    返回最近 80 期按日期升序的记录；code 需为 6 位数字。
    """

    def get(self, request, code):
        from db.db_pool import get_conn, put_conn

        if not re.fullmatch(r"\d{6}", code or ""):
            return Response({"error": "code 需要是 6 位股票代码"}, status=status.HTTP_400_BAD_REQUEST)

        fields = ", ".join(
            f"argMax({field}, _version) AS {field}"
            for field in FINANCIAL_FIELDS
        )
        conn = None
        try:
            conn = get_conn()
            rows = conn.execute(
                f"""
                SELECT date, {fields}
                FROM default.stock_fin
                WHERE code = %(code)s
                GROUP BY date
                ORDER BY date DESC
                LIMIT 80
                """,
                {"code": code},
            )
            return Response({"code": code, "records": _financial_records(rows or [])})
        except Exception:
            logger.exception("查询个股财务指标失败 code=%s", code)
            return Response({"error": "查询财务指标失败"}, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)
