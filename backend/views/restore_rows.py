"""恢复用 CSV 的规范化与解析工具。

从 views/restore_backup.py 抽出（该文件原本近 2000 行）。这些函数是纯数据
处理——把 akshare/CSV 里的原始字段归一化成 ClickHouse 表所需的类型，不涉及
HTTP 或连接管理，因此独立成模块便于单测与复用。

调用方仍在 views/restore_backup.py 内，通过显式导入引用。
"""

import csv
import os
import tempfile
from django.conf import settings

from stocks.utils import join_path, normalize_path, safe_join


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
    """返回 (列定义, 时间戳列名)。列定义决定 ClickHouse INSERT 的列顺序。

    未登记的表名抛 ValueError——它同时也是「该表是否可装载」的白名单来源。
    """
    if table_name == 'stock_daily_all' or table_name == 'stock_daily':
        return "(code, date, open, close, high, low, volume, amount, turnover)", "date"
    if table_name == 'sw_index':
        return "(IndustryCode,date,indexClose,volume,pctChange,turnoverRate,pe,pb,avgPrice,amountRatio,floatMv,avgFloatMv,dividendYield)", "date"
    if table_name == 'fq_factor':
        return "(code, date, hfq, qfq)", "date"
    if table_name == 'stock_fin':
        return "(code, date, CM_NPAS, CM_TOR, CM_OC, CM_NP, CM_NRNP, CM_TSE_NA, CM_GW, CM_NOCF, CM_BEPS, CM_NAPS, CM_CFPS, CM_ROE, CM_ROA, CM_GM, CM_NPM, CM_PER, CM_ALR, PSI_BEPS, PSI_DEPS, PSI_DEPS_LSC, PSI_DNAPS_PSC, PSI_ANAPS_PSC, PSI_NAPS_LSC, PSI_OCFPS, PSI_NCFPS, PSI_FCFFPS, PSI_FCFEPS, PSI_UPPS, PSI_CRPS, PSI_SRPS, PSI_REPS, PSI_ORPS, PSI_TORPS, PSI_EBITPS, PCP_ROE, PCP_DROE, PCP_AROE, PCP_AROE_ENR, PCP_DROE_ENR, PCP_EBITM, PCP_ROA, PCP_ROTC, PCP_ROIC, PCP_AROAAt_EI, PCP_GM, PCP_NPM, PCP_CEPR, PCP_OPM, PCP_ANPMTA, PCP_ANPMTA_IMI, GCP_NPAS, GCP_TOR, GCP_NP, GCP_NRNP, GCP_TORGR, GCP_GRNPAPC, EQL_NOCF_SR, EQL_NOCF_TOR, EQL_CER, EQL_PER, EQL_CSR, EQL_NOCF_NPAPC, EQL_IT_TP, FR_CR, FR_QR, FR_CQR, FR_ALR, FR_EM, FR_EM_IMINA, FR_DER, FR_CashR, OCP_ART, OCP_ARTD, OCP_IT, OCP_ITD, OCP_TAT, OCP_TATD, OCP_CAT, OCP_CATD, OCP_APT)", "date"
    if table_name == 'stock_index':
        return "(code, name, index_code, index_name)", "code"
    raise ValueError(f'不支持的表名: {table_name}')


def _get_restore_columns(table_name):
    """返回某表的列名列表，与 `_get_restore_schema` 同源。

    列清单只应有一处真值源：这里从 schema 字符串解析出列表，供需要「列名序列」
    的调用方（如合并 all.csv 时写表头/比对表头）复用，避免两处硬编码各自漂移。
    """
    schema, _ = _get_restore_schema(table_name)
    return [column.strip() for column in schema.strip().strip('()').split(',')]


def _is_stock_restore_file(filename):
    """判断文件名是否为「6 位代码」形式的恢复文件（股票或 .SI 指数）。"""
    code = os.path.splitext(filename)[0]
    return (
        (code.isdigit() and len(code) == 6) or
        (code.endswith('.SI') and code[:-3].isdigit() and len(code[:-3]) == 6)
    )


def _should_include_restore_csv(filename, table_name):
    """按表名筛选参与全量合并的 CSV；排除 all.csv 与非法文件名。"""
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
    }
    required_fields = ['code', 'date', 'open', 'close', 'high', 'low', 'volume', 'amount', 'turnover']
    missing_fields = [field for field in required_fields if normalized[field] == '']
    if missing_fields:
        raise ValueError(f'文件 {filename} 缺少必要列值: {", ".join(missing_fields)}')
    return normalized


def _get_restore_required_columns(table_name):
    """返回一张表里「没有它这行就没意义」的键列。

    合并时按 schema 投影会静默丢掉多余列、缺失列补空，这本身是对的（不同来源的
    导出列不完全一致）。但如果一份 CSV 连键列都对不上——比如表头是 `a`——投影
    会产出一整片空值，最后在 ClickHouse 那边报「Cannot parse input」，看不出是哪份
    文件、哪个字段的问题。所以先按键列做一次体检，把错误留在 Python 侧、带上文件名。
    """
    if table_name == 'sw_index':
        return ('IndustryCode', 'date')
    if table_name == 'stock_index':
        return ('code', 'index_code')
    # 其余（stock_daily / stock_fin / fq_factor）都是 (code, date) 业务键
    return ('code', 'date')


def _project_row(row_dict, target_header, filename, required_columns):
    """把一行按目标表头投影：多余的列丢弃，缺失的列补空串。

    这是所有可装载表共用的规范化口径。之所以不直接原样拼接，是因为 CSV 的来源
    不止一处：akshare 抓的、从 ClickHouse 导出的（会带 `_version` 这类表内列）、
    手工整理的。列集合一旦和 schema 不完全一致，按位置解析的 INSERT 就会整体失败。

    缺少键列时抛 ValueError——说明这份文件根本不是该表的数据。
    """
    missing = [column for column in required_columns if column not in row_dict]
    if missing:
        raise ValueError(
            f'文件 {filename} 的表头与 {", ".join(required_columns)} 不匹配，'
            f'缺少列: {", ".join(missing)}；该文件可能不是这张表的数据'
        )
    return [(row_dict.get(column) or '').strip() for column in target_header]


def _rewrite_csv_with_header(csv_file_path, target_header, row_normalizer, temp_prefix):
    """将 CSV 重写为统一表头的临时文件，便于后续按固定 schema 导入。

    临时文件放在源文件同目录（而非系统临时目录），失败时删除；返回其绝对路径。
    """
    source_dir = os.path.dirname(csv_file_path) or tempfile.gettempdir()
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
