"""全局配置相关的通用工具函数。

包含日期/股票代码归一化、交易日判断与行情 CSV 落盘等无状态辅助函数。
"""
import logging
from datetime import datetime, date, timedelta
from typing import Optional, Any, Union
# 导入全局路径工具
from stocks.utils import normalize_path, join_path

logger = logging.getLogger(__name__)


def norm_date(d: any) -> Optional[str]:
    """
    归一化日期格式

    注意：仅做字符串层面的去横线处理，并不校验合法性，非法输入会原样返回。
    
    Args:
        d: 日期对象、字符串或其他可转换为日期的对象
        
    Returns:
        格式化后的日期字符串（YYYYMMDD格式），如果无法转换则返回None
    """
    if not d:
        return None
    if isinstance(d, datetime):
        return d.strftime("%Y%m%d")
    s = str(d)
    try:
        if '-' in s:
            s = s.replace('-', '')
        return s
    except Exception:
        return None


def _num(x: Any) -> Optional[float]:
    """
    安全地将输入转换为浮点数
    
    Args:
        x: 待转换的值
        
    Returns:
        转换后的浮点数，如果无法转换或为空则返回None
    """
    try:
        return float(x) if x not in (None, '') else None
    except Exception:
        return None


def _int(x: Any) -> Optional[int]:
    """
    安全地将输入转换为整数
    
    Args:
        x: 待转换的值
        
    Returns:
        转换后的整数，如果无法转换或为空则返回None
    """
    try:
        return int(x) if x not in (None, '') else None
    except Exception:
        return None


def make_symbol(c: str, m: str = '') -> str:
    """
    根据市场代码构建股票符号
    
    Args:
        c: 股票代码
        m: 市场代码（SH/SZ/BJ等）
        
    Returns:
        格式化后的股票符号
    """
    m = (m or '').upper()
    if m == 'SH':
        return 'sh' + c
    elif m == 'SZ':
        return 'sz' + c
    elif m == 'BJ':
        return 'bj' + c
    else:
        # 根据股票代码前缀自动推断市场
        code = str(c).strip()
        if len(code) == 6:
            # 6 位代码按前缀推断：60x/688 沪市（含科创板）、900 沪B、110/113 沪市可转债、
            # 00x/30x 深市、200 深B、127/128 深市可转债、83x/87x/920 北交所
            if code.startswith(('600', '601', '603', '605', '688', '900', '110', '113')):
                return 'sh' + code
            elif code.startswith(('000', '001', '002', '003', '004', '300', '301','302', '200', '127', '128')):
                return 'sz' + code
            elif code.startswith(('830', '831', '832', '833', '834', '835', '836', '837', '838', '839',
                                  '870', '871', '872', '873', '874', '875', '876', '877', '878','920')):
                return 'bj' + code
            # 未识别前缀：原样返回纯数字会丢掉市场信息，下游按 symbol 取数会失败。
            # 这里显式记录便于排查；不改变返回值，避免影响既有调用方。
            logger.warning("make_symbol: 未识别的 6 位代码前缀，按原样返回: %s", code)
        return code



def standardize_stock_code(code: str) -> str:
    """
    标准化股票代码，移除市场前缀（如sh、sz、bj）
    
    Args:
        code: 股票代码，可以是带市场前缀的格式（如sh600000）或纯数字格式（如600000）
        
    Returns:
        标准化后的股票代码（仅数字部分）
    """
    if not code:
        return code
    
    code_str = str(code).strip().lower()
    # 移除常见的市场前缀
    if code_str.startswith(('sh', 'sz', 'bj')):
        # 确保前缀后是数字
        suffix = code_str[2:]
        if suffix.isdigit():
            return suffix
    # 如果已经是纯数字，直接返回
    elif code_str.isdigit():
        return code_str
    
    # 返回原始代码（如果无法标准化）
    return code_str

def is_all_holiday(start: Union[str, date], end: Union[str, date]) -> bool:
    """判断区间内（含首尾）是否全部为非交易日。

    数据源为已发布的交易日历（ClickHouse 快照），不再使用硬编码的阳历假日表。
    原先那份表只有 0101/0404/0501/1001-1003，漏掉了春节、端午、中秋等农历节日，
    且 0404 对 2026 年是错的（官方清明休市为 4/6）；漏判会让休市区间被当成
    有交易日，从而生成无意义的空跑任务。

    Args:
        start: 开始日期，支持 'YYYYMMDD' 字符串或 date 对象
        end: 结束日期，支持 'YYYYMMDD' 字符串或 date 对象

    Returns:
        区间内每一天都是非交易日时返回 True；否则返回 False。

        交易日历不可用或日期超出其覆盖范围时返回 False（保守取值）。调用方
        用它来决定是否跳过任务生成，误判为 True 会静默漏掉数据，误判为 False
        只是多跑一次空任务，因此不确定时一律按「有交易日」处理。
    """
    if isinstance(start, str):
        start = datetime.strptime(start, "%Y%m%d").date()
    if isinstance(end, str):
        end = datetime.strptime(end, "%Y%m%d").date()

    if start > end:
        return False

    try:
        from stocks.trading_calendar import get_published_calendar

        calendar = get_published_calendar()
    except Exception as exc:
        # 日历不可用时不能猜，交给调用方照常生成任务
        logger.warning("交易日历不可用，is_all_holiday 按「有交易日」处理: %s", exc)
        return False

    current = start
    while current <= end:
        if current not in calendar:
            logger.warning(
                "日期 %s 超出交易日历覆盖范围，is_all_holiday 按「有交易日」处理", current
            )
            return False
        if calendar[current]:
            return False
        current += timedelta(days=1)
    return True


def save_to_csv(code, df, file_name:str=None):
    """
    保存股票数据到CSV文件
    
    Args:
        code: 股票代码
        df: 包含股票数据的DataFrame
        file_name: 目标目录路径；为 None 时默认落到 <本模块>/../data/daily
        
    Returns:
        保存的行数，如果失败返回0
    """
    import os
    import csv
    import pandas as pd
    import logging
    
    logger = logging.getLogger(__name__)
    
    if df is None or getattr(df, 'empty', True):
        return 0
    try:
        # 创建CSV保存目录
        if file_name is None:
            csv_dir = join_path(os.path.dirname(__file__), '..', 'data', 'daily')
        else:
            csv_dir = normalize_path(file_name)
            
        os.makedirs(csv_dir, exist_ok=True)
        
        # 重命名列名，与数据库保持一致
        cols = {
            'date': 'date',
            '日期': 'date',
            '开盘': 'open',
            '收盘': 'close',
            '最高': 'high',
            '最低': 'low',
            '成交量': 'volume',
            '成交额': 'amount',
            '换手率': 'turnover',
            '流通股本': 'outstanding_share'
        }
        df = df.rename(columns=cols)
        
        # 添加股票代码列（如果不存在）
        if 'code' not in df.columns:
            df['code'] = code

        # 统一补齐 outstanding_share 列，缺失时按 0 处理
        if 'outstanding_share' not in df.columns:
            df['outstanding_share'] = 0
        
        # 确保日期格式正确
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d %H:%M:%S')  # 格式化为ISO 8601格式
        
        # 转换数值类型，确保正确的数值格式
        numeric_columns = ['open', 'close', 'high', 'low', 'amount', 'turnover', 'outstanding_share']
        for col in numeric_columns:
            if col in df.columns:
                # 尝试将列转换为数值类型
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        # 特别处理volume列为LONG型（int64）
        if 'volume' in df.columns:
            df['volume'] = pd.to_numeric(df['volume'], errors='coerce').fillna(0).astype('int64')
        
        # outstanding_share 缺失或无法转换时统一补 0
        df['outstanding_share'] = pd.to_numeric(df['outstanding_share'], errors='coerce').fillna(0)
        
        # 按统一标准字段输出，避免主备数据源列结构不一致
        db_columns = ['code', 'date', 'open', 'close', 'high', 'low', 'volume', 'amount', 'turnover', 'outstanding_share']

        # 补齐缺失字段，保证最终CSV字段固定
        for col in db_columns:
            if col not in df.columns:
                df[col] = 0 if col == 'outstanding_share' else ''

        # 只保留标准字段，并按固定顺序输出
        df = df[db_columns]
        
        # 构建文件名
        csv_file = join_path(csv_dir, f'{code}.csv')
        
        # 保存到CSV文件，使用QUOTE_ALL确保所有字段都用双引号包围
        # float_format=None让pandas自动选择合适的数值格式，可能包括科学计数法
        # encoding=utf-8-sig 带 BOM，便于 Excel 直接正确识别中文列名
        df.to_csv(csv_file, index=False, encoding='utf-8-sig', quoting=csv.QUOTE_ALL, float_format=None)
        
        return len(df)
    except Exception as e:
        logger.exception("保存到CSV文件失败: code=%s, error=%s", code, e)
        return 0
