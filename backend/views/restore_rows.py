"""恢复用 CSV 的规范化与解析工具。

从 views/restore_backup.py 抽出（该文件原本近 2000 行）。这些函数是纯数据
处理——把 akshare/CSV 里的原始字段归一化成 ClickHouse 表所需的类型，不涉及
HTTP 或连接管理，因此独立成模块便于单测与复用。

调用方仍在 views/restore_backup.py 内，通过显式导入引用。
"""

import csv
import logging
import os
import tempfile
from datetime import datetime

from django.conf import settings

from stocks.utils import join_path, normalize_path, safe_join

logger = logging.getLogger(__name__)


def _resolve_restore_dir(path):
    """将恢复目录限制在 backend/data 下，并返回安全路径。"""
    if not path:
        raise ValueError('缺少路径参数')

    base_dir = getattr(settings, 'BASE_DIR', os.getcwd())
    allowed_base = join_path(base_dir, 'data')

    if normalize_path(path).startswith('data/'):
        full_path = join_path(base_dir, path)
    else:
        full_path = join_path(allowed_base, path)

    full_path = safe_join(allowed_base, full_path.replace(allowed_base, '').lstrip('/'))
    return full_path


def _get_restore_schema(table_name):
    if table_name == 'stock_daily_all' or table_name == 'stock_daily':
        return "(code, date, open, close, high, low, volume, amount, turnover, outstanding_share)", "date"
    if table_name == 'sw_index':
        return "(IndustryCode,date,lyrPe,lyrPeQuantile,ttmPe,ttmPeQuantile,pb,pbQuantile,dvRatio,dvRatioQuantile,dvTtm,dvTtmQuantile,addLyrPe,addLyrPeQuantile,addTtmPe,addTtmPeQuantile,addPb,addPbQuantile,addDvRatio,addDvTtm,turnoverRate,turnoverRateF,addTurnoverRate,addTurnoverRateF,turnoverRateFQuantile,totalMv,close,addClose,middleLyrPe,middleLyrPeQuantile,middleTtmPe,middleTtmPeQuantile,middlePb,middlePbQuantile,belowNetAssetPercent,belowNetAssetCount,total,value5,value10,value20,value60,indexClose,amount,amountCongestion,amountCongestionQuantile)", "date"
    if table_name == 'fq_factor':
        return "(code, date, hfq, qfq)", "date"
    if table_name == 'stock_fin':
        return "(code, date, CM_NPAS, CM_TOR, CM_OC, CM_NP, CM_NRNP, CM_TSE_NA, CM_GW, CM_NOCF, CM_BEPS, CM_NAPS, CM_CFPS, CM_ROE, CM_ROA, CM_GM, CM_NPM, CM_PER, CM_ALR, PSI_BEPS, PSI_DEPS, PSI_DEPS_LSC, PSI_DNAPS_PSC, PSI_ANAPS_PSC, PSI_NAPS_LSC, PSI_OCFPS, PSI_NCFPS, PSI_FCFFPS, PSI_FCFEPS, PSI_UPPS, PSI_CRPS, PSI_SRPS, PSI_REPS, PSI_ORPS, PSI_TORPS, PSI_EBITPS, PCP_ROE, PCP_DROE, PCP_AROE, PCP_AROE_ENR, PCP_DROE_ENR, PCP_EBITM, PCP_ROA, PCP_ROTC, PCP_ROIC, PCP_AROAAt_EI, PCP_GM, PCP_NPM, PCP_CEPR, PCP_OPM, PCP_ANPMTA, PCP_ANPMTA_IMI, GCP_NPAS, GCP_TOR, GCP_NP, GCP_NRNP, GCP_TORGR, GCP_GRNPAPC, EQL_NOCF_SR, EQL_NOCF_TOR, EQL_CER, EQL_PER, EQL_CSR, EQL_NOCF_NPAPC, EQL_IT_TP, FR_CR, FR_QR, FR_CQR, FR_ALR, FR_EM, FR_EM_IMINA, FR_DER, FR_CashR, OCP_ART, OCP_ARTD, OCP_IT, OCP_ITD, OCP_TAT, OCP_TATD, OCP_CAT, OCP_CATD, OCP_APT)", "date"
    if table_name == 'stock_index':
        return "(code, name, index_code, index_name)", "code"
    raise ValueError(f'不支持的表名: {table_name}')


def _is_stock_restore_file(filename):
    code = os.path.splitext(filename)[0]
    return (
        (code.isdigit() and len(code) == 6) or
        (code.endswith('.SI') and code[:-3].isdigit() and len(code[:-3]) == 6)
    )


def _should_include_restore_csv(filename, table_name):
    if not filename.lower().endswith('.csv'):
        return False
    if filename.lower() == 'all.csv':
        return False

    if table_name in ('stock_daily', 'stock_daily_all', 'fq_factor', 'stock_fin', 'sw_index'):
        return _is_stock_restore_file(filename)

    if table_name == 'stock_index':
        return True

    return False


def _normalize_daily_row(row_dict, filename):
    """将不同格式的日线CSV统一映射到标准列。"""
    normalized = {
        'code': (row_dict.get('code') or row_dict.get('股票代码') or '').strip(),
        'date': (row_dict.get('date') or '').strip(),
        'open': (row_dict.get('open') or '').strip(),
        'close': (row_dict.get('close') or '').strip(),
        'high': (row_dict.get('high') or '').strip(),
        'low': (row_dict.get('low') or '').strip(),
        'volume': (row_dict.get('volume') or '').strip(),
        'amount': (row_dict.get('amount') or '').strip(),
        'turnover': (row_dict.get('turnover') or '').strip(),
        # 旧格式里没有 outstanding_share，回填 0，避免全量恢复被单个文件卡住
        'outstanding_share': (row_dict.get('outstanding_share') or '0').strip() or '0',
    }
    required_fields = ['code', 'date', 'open', 'close', 'high', 'low', 'volume', 'amount', 'turnover']
    missing_fields = [field for field in required_fields if normalized[field] == '']
    if missing_fields:
        raise ValueError(f'文件 {filename} 缺少必要列值: {", ".join(missing_fields)}')
    return normalized


def _coerce_sw_index_epoch_datetime_string(value, field_name, filename, row_dict):
    """兼容历史脏数据：某些 totalMv 会被错误写成 ISO 时间字符串。"""
    raw_value = (value or '').strip()
    if field_name != 'totalMv' or raw_value == '':
        return raw_value
    if 'T' not in raw_value or not raw_value.endswith('Z'):
        return raw_value

    try:
        numeric_value = datetime.fromisoformat(raw_value.replace('Z', '+00:00')).timestamp()
    except ValueError:
        return raw_value

    normalized_value = str(int(numeric_value)) if float(numeric_value).is_integer() else format(float(numeric_value), '.15g')
    logger.warning(
        "sw_index 文件 %s 的 %s 被错误保存为时间字符串，IndustryCode: %s，date: %s，原值: %s，已还原为 %s",
        filename,
        field_name,
        row_dict.get('IndustryCode') or row_dict.get('industryCode') or '',
        row_dict.get('date') or '',
        raw_value,
        normalized_value
    )
    return normalized_value


def _normalize_float_string(value, field_name, filename, row_dict, default='0'):
    """将浮点字段规范化；遇到脏值时回退默认值，避免整批恢复失败。"""
    raw_value = _coerce_sw_index_epoch_datetime_string(value, field_name, filename, row_dict)
    if raw_value == '':
        return default
    try:
        float(raw_value)
        return raw_value
    except (TypeError, ValueError):
        logger.warning(
            "sw_index 文件 %s 存在非法浮点值，字段: %s，IndustryCode: %s，date: %s，原值: %s，已回填为 %s",
            filename,
            field_name,
            row_dict.get('IndustryCode') or row_dict.get('industryCode') or '',
            row_dict.get('date') or '',
            raw_value,
            default
        )
        return default


def _normalize_int_string(value, field_name, filename, row_dict, default='0'):
    """将整数字段规范化；遇到脏值时回退默认值，避免整批恢复失败。"""
    raw_value = (value or '').strip()
    if raw_value == '':
        return default
    try:
        int(raw_value)
        return raw_value
    except (TypeError, ValueError):
        logger.warning(
            "sw_index 文件 %s 存在非法整数值，字段: %s，IndustryCode: %s，date: %s，原值: %s，已回填为 %s",
            filename,
            field_name,
            row_dict.get('IndustryCode') or row_dict.get('industryCode') or '',
            row_dict.get('date') or '',
            raw_value,
            default
        )
        return default


def _normalize_sw_index_row(row_dict, filename):
    """将不同格式的申万指数 CSV 统一映射到 ClickHouse 旧表结构。"""
    normalized = {
        'IndustryCode': (row_dict.get('IndustryCode') or row_dict.get('industryCode') or '').strip(),
        'date': (row_dict.get('date') or '').strip(),
        'lyrPe': _normalize_float_string(row_dict.get('lyrPe'), 'lyrPe', filename, row_dict),
        'lyrPeQuantile': _normalize_float_string(row_dict.get('lyrPeQuantile'), 'lyrPeQuantile', filename, row_dict),
        'ttmPe': _normalize_float_string(row_dict.get('ttmPe'), 'ttmPe', filename, row_dict),
        'ttmPeQuantile': _normalize_float_string(row_dict.get('ttmPeQuantile'), 'ttmPeQuantile', filename, row_dict),
        'pb': _normalize_float_string(row_dict.get('pb'), 'pb', filename, row_dict),
        'pbQuantile': _normalize_float_string(row_dict.get('pbQuantile'), 'pbQuantile', filename, row_dict),
        'dvRatio': _normalize_float_string(row_dict.get('dvRatio'), 'dvRatio', filename, row_dict),
        'dvRatioQuantile': _normalize_float_string(row_dict.get('dvRatioQuantile'), 'dvRatioQuantile', filename, row_dict),
        'dvTtm': _normalize_float_string(row_dict.get('dvTtm'), 'dvTtm', filename, row_dict),
        'dvTtmQuantile': _normalize_float_string(row_dict.get('dvTtmQuantile'), 'dvTtmQuantile', filename, row_dict),
        'addLyrPe': _normalize_float_string(row_dict.get('addLyrPe'), 'addLyrPe', filename, row_dict),
        'addLyrPeQuantile': _normalize_float_string(row_dict.get('addLyrPeQuantile'), 'addLyrPeQuantile', filename, row_dict),
        'addTtmPe': _normalize_float_string(row_dict.get('addTtmPe'), 'addTtmPe', filename, row_dict),
        'addTtmPeQuantile': _normalize_float_string(row_dict.get('addTtmPeQuantile'), 'addTtmPeQuantile', filename, row_dict),
        'addPb': _normalize_float_string(row_dict.get('addPb'), 'addPb', filename, row_dict),
        'addPbQuantile': _normalize_float_string(row_dict.get('addPbQuantile'), 'addPbQuantile', filename, row_dict),
        'addDvRatio': _normalize_float_string(row_dict.get('addDvRatio'), 'addDvRatio', filename, row_dict),
        'addDvTtm': _normalize_float_string(row_dict.get('addDvTtm'), 'addDvTtm', filename, row_dict),
        'turnoverRate': _normalize_float_string(row_dict.get('turnoverRate'), 'turnoverRate', filename, row_dict),
        'turnoverRateF': _normalize_float_string(row_dict.get('turnoverRateF'), 'turnoverRateF', filename, row_dict),
        'addTurnoverRate': _normalize_float_string(row_dict.get('addTurnoverRate'), 'addTurnoverRate', filename, row_dict),
        'addTurnoverRateF': _normalize_float_string(row_dict.get('addTurnoverRateF'), 'addTurnoverRateF', filename, row_dict),
        'turnoverRateFQuantile': _normalize_float_string(row_dict.get('turnoverRateFQuantile'), 'turnoverRateFQuantile', filename, row_dict),
        'totalMv': _normalize_float_string(row_dict.get('totalMv'), 'totalMv', filename, row_dict),
        'close': _normalize_float_string(row_dict.get('close'), 'close', filename, row_dict),
        'addClose': _normalize_float_string(row_dict.get('addClose'), 'addClose', filename, row_dict),
        'middleLyrPe': _normalize_float_string(row_dict.get('middleLyrPe'), 'middleLyrPe', filename, row_dict),
        'middleLyrPeQuantile': _normalize_float_string(row_dict.get('middleLyrPeQuantile'), 'middleLyrPeQuantile', filename, row_dict),
        'middleTtmPe': _normalize_float_string(row_dict.get('middleTtmPe'), 'middleTtmPe', filename, row_dict),
        'middleTtmPeQuantile': _normalize_float_string(row_dict.get('middleTtmPeQuantile'), 'middleTtmPeQuantile', filename, row_dict),
        'middlePb': _normalize_float_string(row_dict.get('middlePb'), 'middlePb', filename, row_dict),
        'middlePbQuantile': _normalize_float_string(row_dict.get('middlePbQuantile'), 'middlePbQuantile', filename, row_dict),
        'belowNetAssetPercent': _normalize_float_string(row_dict.get('belowNetAssetPercent'), 'belowNetAssetPercent', filename, row_dict),
        'belowNetAssetCount': _normalize_int_string(row_dict.get('belowNetAssetCount'), 'belowNetAssetCount', filename, row_dict),
        'total': _normalize_int_string(row_dict.get('total'), 'total', filename, row_dict),
        'value5': (row_dict.get('value5') or '0').strip() or '0',
        'value10': (row_dict.get('value10') or '0').strip() or '0',
        'value20': (row_dict.get('value20') or '0').strip() or '0',
        'value60': (row_dict.get('value60') or '0').strip() or '0',
        'indexClose': _normalize_float_string(row_dict.get('indexClose'), 'indexClose', filename, row_dict),
        'amount': (row_dict.get('amount') or '0').strip() or '0',
        'amountCongestion': (row_dict.get('amountCongestion') or '0').strip() or '0',
        'amountCongestionQuantile': _normalize_int_string(row_dict.get('amountCongestionQuantile'), 'amountCongestionQuantile', filename, row_dict),
    }
    required_fields = [
        'IndustryCode', 'date', 'lyrPe', 'lyrPeQuantile', 'ttmPe', 'ttmPeQuantile',
        'pb', 'pbQuantile', 'dvRatio', 'dvRatioQuantile', 'dvTtm', 'dvTtmQuantile',
        'addLyrPe', 'addLyrPeQuantile', 'addTtmPe', 'addTtmPeQuantile', 'addPb',
        'addPbQuantile', 'addDvRatio', 'addDvTtm', 'turnoverRate', 'turnoverRateF',
        'addTurnoverRate', 'addTurnoverRateF', 'turnoverRateFQuantile', 'totalMv',
        'close', 'addClose', 'middleLyrPe', 'middleLyrPeQuantile', 'middleTtmPe',
        'middleTtmPeQuantile', 'middlePb', 'middlePbQuantile', 'belowNetAssetPercent',
        'belowNetAssetCount', 'total'
    ]
    missing_fields = [field for field in required_fields if normalized[field] == '']
    if missing_fields:
        raise ValueError(f'文件 {filename} 缺少必要列值: {", ".join(missing_fields)}')
    return normalized


def _rewrite_csv_with_header(csv_file_path, target_header, row_normalizer, temp_prefix):
    """将 CSV 重写为统一表头的临时文件，便于后续按固定 schema 导入。"""
    source_dir = os.path.dirname(csv_file_path) or '/private/tmp'
    temp_file = tempfile.NamedTemporaryFile(
        mode='w',
        encoding='utf-8',
        newline='',
        suffix='.csv',
        prefix=temp_prefix,
        dir=source_dir,
        delete=False
    )
    temp_path = temp_file.name

    try:
        writer = csv.writer(temp_file)
        writer.writerow(target_header)

        with open(csv_file_path, 'r', encoding='utf-8-sig', newline='') as source_file:
            reader = csv.DictReader(source_file)
            if not reader.fieldnames:
                raise ValueError(f'CSV 文件为空，无法导入: {csv_file_path}')

            for row_dict in reader:
                if not row_dict or not any(str(cell).strip() for cell in row_dict.values()):
                    continue
                normalized_row = row_normalizer(row_dict, os.path.basename(csv_file_path))
                writer.writerow([normalized_row[column] for column in target_header])

        temp_file.close()
        return temp_path
    except Exception:
        temp_file.close()
        try:
            os.remove(temp_path)
        except OSError:
            pass
        raise
