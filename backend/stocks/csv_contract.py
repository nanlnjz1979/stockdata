"""Column contracts shared by CSV restore and archive code."""


RESTORE_SCHEMAS = {
    "stock_daily": ("(code, date, open, close, high, low, volume, amount, turnover)", "date"),
    "stock_daily_all": ("(code, date, open, close, high, low, volume, amount, turnover)", "date"),
    "sw_index": (
        "(IndustryCode,date,indexClose,volume,pctChange,turnoverRate,pe,pb,avgPrice,amountRatio,floatMv,avgFloatMv,dividendYield)",
        "date",
    ),
    "fq_factor": ("(code, date, hfq, qfq)", "date"),
    "stock_fin": (
        "(code, date, CM_NPAS, CM_TOR, CM_OC, CM_OC_REVENUE, CM_NP, CM_NRNP, CM_TSE_NA, CM_GW, CM_NOCF, CM_BEPS, CM_NAPS, CM_CFPS, CM_ROE, CM_ROA, CM_GM, CM_NPM, CM_PER, CM_ALR, PSI_BEPS, PSI_DEPS, PSI_DEPS_LSC, PSI_DNAPS_PSC, PSI_ANAPS_PSC, PSI_NAPS_LSC, PSI_OCFPS, PSI_NCFPS, PSI_FCFFPS, PSI_FCFEPS, PSI_UPPS, PSI_CRPS, PSI_SRPS, PSI_REPS, PSI_ORPS, PSI_TORPS, PSI_EBITPS, PCP_ROE, PCP_DROE, PCP_AROE, PCP_AROE_ENR, PCP_DROE_ENR, PCP_EBITM, PCP_ROA, PCP_ROTC, PCP_ROIC, PCP_AROAAt_EI, PCP_GM, PCP_NPM, PCP_CEPR, PCP_OPM, PCP_ANPMTA, PCP_ANPMTA_IMI, GCP_NPAS, GCP_TOR, GCP_NP, GCP_NRNP, GCP_TORGR, GCP_GRNPAPC, EQL_NOCF_SR, EQL_NOCF_TOR, EQL_CER, EQL_PER, EQL_CSR, EQL_NOCF_NPAPC, EQL_IT_TP, FR_CR, FR_QR, FR_CQR, FR_ALR, FR_EM, FR_EM_IMINA, FR_DER, FR_CashR, OCP_ART, OCP_ARTD, OCP_IT, OCP_ITD, OCP_TAT, OCP_TATD, OCP_CAT, OCP_CATD, OCP_APT, raw_total_assets, raw_total_liabilities, raw_equity_total, raw_equity_parent, total_shares, visible_date, pit_status, source_updated_at, source_publish_date)",
        "date",
    ),
    "stock_index": ("(code, name, index_code, index_name)", "code"),
    "etf_daily": (
        "(code, date, open, close, high, low, volume, amount, amplitude, pct_change)",
        "date",
    ),
    "index_daily": ("(code, name, date, open, close, high, low, volume)", "date"),
    "etf_fq_factor": ("(code, date, qfq, hfq)", "date"),
}


def get_restore_schema(table_name):
    try:
        return RESTORE_SCHEMAS[table_name]
    except KeyError as exc:
        raise ValueError(f"不支持的表名: {table_name}") from exc


def get_restore_columns(table_name):
    schema, _ = get_restore_schema(table_name)
    return tuple(column.strip() for column in schema.strip().strip("()").split(","))


def get_restore_required_columns(table_name):
    if table_name == "sw_index":
        return ("IndustryCode", "date")
    if table_name == "stock_index":
        return ("code", "index_code")
    return ("code", "date")
