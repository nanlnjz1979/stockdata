"""股票日线 CSV 读取（进程内按代码缓存）。

从 `data/daily/<code>.csv` 读个股日线，按股票代码缓存 DataFrame，并用文件 mtime
判断缓存是否过期——文件更新后自动重读，避免长时间运行读到旧数据。

注意：`GetData` 的 `adjust` 参数目前不参与筛选（复权已在上游处理，原字段已从库中移除）。
"""

import pandas as pd
import os
import logging
import threading
from collections import OrderedDict
from typing import Dict, Optional
from django.conf import settings
from global_config.utils import standardize_stock_code

logger = logging.getLogger(__name__)

class StockData:
    """
    股票数据读取类，用于从CSV文件中读取股票数据
    全局类设计，可以直接通过StockData.GetData调用
    """
    # 类级别的数据目录属性（本文件在 stocks/data/，故需上跳两级到 backend/）
    _data_dir = os.path.join(os.path.dirname(__file__), '../../data/daily')
    # 类级别的股票数据缓存字典，键为股票代码，值为对应的DataFrame
    _stock_dfs: Dict[str, pd.DataFrame] = OrderedDict()
    # 缓存对应的文件修改时间，避免进程长时间运行后读到过期 CSV
    _stock_mtimes: Dict[str, float] = {}
    # DataFrame 条目上限；具体大小由 LRU 淘汰保证。
    _cache_max_entries = int(getattr(
        settings, 'STOCKDATA_STOCK_CACHE_MAX_ENTRIES', 512,
    ))
    # DataFrame 估算字节上限，避免条目数很小时仍占满进程内存。
    _cache_max_bytes = int(getattr(
        settings, 'STOCKDATA_STOCK_CACHE_MAX_BYTES', 256 * 1024 * 1024,
    ))
    _stock_sizes: Dict[str, int] = {}
    _stock_cache_bytes = 0
    # 多个请求可能同时读取/淘汰缓存；锁只保护内存结构，不覆盖 CSV I/O。
    _cache_lock = threading.RLock()

    @classmethod
    def _drop_cached_stock(cls, code: str) -> None:
        """删除单个缓存项，并同步维护字节统计。"""
        with cls._cache_lock:
            cls._stock_dfs.pop(code, None)
            cls._stock_mtimes.pop(code, None)
            cls._stock_cache_bytes = max(
                0, cls._stock_cache_bytes - cls._stock_sizes.pop(code, 0)
            )

    @staticmethod
    def _frame_nbytes(frame: pd.DataFrame) -> int:
        """估算 DataFrame 的 Python 对象内存，供缓存预算使用。"""
        return int(frame.memory_usage(index=True, deep=True).sum())
    
    @classmethod
    def set_data_dir(cls, data_dir: str) -> None:
        """
        设置数据目录路径
        
        Args:
            data_dir: CSV文件存储目录路径
        """
        with cls._cache_lock:
            if cls._data_dir != data_dir:
                cls._stock_dfs.clear()
                cls._stock_mtimes.clear()
                cls._stock_sizes.clear()
                cls._stock_cache_bytes = 0
            cls._data_dir = data_dir
    
    @classmethod
    def GetData(cls, code: str, s_time: str, e_time: str, adjust: str) -> pd.DataFrame:
        """
        获取指定股票代码在指定时间范围内的数据
        可以直接通过类名调用：StockData.GetData(...)
        
        Args:
            code: 股票代码（支持带市场前缀如sh、sz、bj或纯数字格式）
            s_time: 开始时间，格式为'YYYY-MM-DD'
            e_time: 结束时间，格式为'YYYY-MM-DD'
            adjust: 复权类型，可以是'前复权'、'后复权'或'不复权'
            
        Returns:
            pd.DataFrame: 包含筛选后股票数据的DataFrame对象
        """
        # 标准化股票代码，移除市场前缀
        std_code = standardize_stock_code(code)
        with cls._cache_lock:
            data_dir = cls._data_dir
        csv_file = os.path.join(data_dir, f"{std_code}.csv")
        if not os.path.exists(csv_file):
            cls._drop_cached_stock(std_code)
            return pd.DataFrame()

        try:
            current_mtime = os.path.getmtime(csv_file)
        except OSError:
            return pd.DataFrame()

        df = None
        with cls._cache_lock:
            cached_df = cls._stock_dfs.get(std_code)
            if cached_df is not None and cls._stock_mtimes.get(std_code) == current_mtime:
                # OrderedDict 的末尾表示最近使用，命中时刷新淘汰顺序。
                cls._stock_dfs.move_to_end(std_code)
                df = cached_df.copy()

        # 文件更新或未命中时重新读取
        if df is None:
            dtype_map = {
                'code': str,
                'open': float,
                'close': float,
                'high': float,
                'low': float,
                'volume': int,
                'amount': float,
                'turnover': float
            }
            
            loaded_df = pd.read_csv(
                csv_file,
                dtype=dtype_map,
                parse_dates=['date'],
                keep_default_na=False
            )
            
            cached_df = loaded_df.set_index('date')
            frame_bytes = cls._frame_nbytes(cached_df)

            with cls._cache_lock:
                # 文件更新时先移除旧版本，避免重复计入字节预算。
                cls._drop_cached_stock(std_code)
                if frame_bytes <= cls._cache_max_bytes:
                    cls._stock_dfs[std_code] = cached_df
                    cls._stock_mtimes[std_code] = current_mtime
                    cls._stock_sizes[std_code] = frame_bytes
                    cls._stock_cache_bytes += frame_bytes
                    while (
                        len(cls._stock_dfs) > cls._cache_max_entries
                        or cls._stock_cache_bytes > cls._cache_max_bytes
                    ):
                        evicted_code, _ = cls._stock_dfs.popitem(last=False)
                        cls._stock_mtimes.pop(evicted_code, None)
                        cls._stock_cache_bytes = max(
                            0,
                            cls._stock_cache_bytes - cls._stock_sizes.pop(evicted_code, 0),
                        )
            # 单个文件超过总预算时仍正常返回，但不驻留进程缓存。
            df = cached_df.copy()
        
        # 打印df的前5行
        #print(df.head())
        # 由于已经设置了date为索引，使用索引进行筛选
        # 根据s_time和e_time筛选时间范围内的数据
        start_datetime = pd.to_datetime(s_time)
        end_datetime = pd.to_datetime(e_time)
        
        # 确保DataFrame不为空且有索引
        if not df.empty and isinstance(df.index, pd.DatetimeIndex):
            # 确保索引已排序
            if not df.index.is_monotonic_increasing:
                df = df.sort_index()
            
            # 处理时区问题：确保索引和查询时间的时区一致性
            # 移除索引的时区信息（如果有时区）
            if df.index.tz is not None:
                df = df.tz_localize(None)
            
            # 使用索引切片进行时间范围筛选
            try:
                df = df.loc[start_datetime:end_datetime]
            except Exception as e:
                # 如果索引切片失败，回退到条件筛选
                logger.debug("索引切片失败: %s，尝试条件筛选", e)
                # 获取索引为日期的DataFrame副本
                df_copy = df.reset_index()
                # 确保date列的时区一致性
                if pd.api.types.is_datetime64tz_dtype(df_copy['date']):
                    df_copy['date'] = df_copy['date'].dt.tz_localize(None)
                # 使用条件筛选
                mask = (df_copy['date'] >= start_datetime) & (df_copy['date'] <= end_datetime)
                df = df_copy[mask].set_index('date')
        else:
            # 如果索引不是DatetimeIndex或DataFrame为空，返回空DataFrame
            df = pd.DataFrame()
        logger.debug("时间范围筛选后 DataFrame 行数: %d", len(df))
        # 移除adjust_type相关筛选，因为数据库已移除该字段
        
        # 确保返回的DataFrame中包含date列（将索引转换为列）
        if not df.empty and df.index.name == 'date':
            df = df.reset_index()
        
        return df
    
    # 保留初始化方法以保持向后兼容
    def __init__(self, data_dir: Optional[str] = None):
        """
        初始化StockData类（向后兼容）
        
        Args:
            data_dir: CSV文件存储目录路径，如果不提供则使用默认路径
        """
        if data_dir:
            self.__class__.set_data_dir(data_dir)
