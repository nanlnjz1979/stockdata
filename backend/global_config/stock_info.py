"""股票基础信息管理。

提供 StockInfo 的类方法式 API：数据来自 akshare，经 FileConfig 缓存（key 为
'all_stocks'），并落 ClickHouse 的 stock_info 表（见 save_stocks_to_db）。
"""
import logging
from datetime import date, datetime
from typing import List, Dict, Any, Optional, Union
from db.db_pool import get_conn, put_conn
from stocks.security_codes import is_a_share_code
from stocks.dates import to_date


def _normalize_listing_date(value) -> date:
    """把上市日统一成 ``datetime.date``。

    clickhouse-driver 往 Date 列写数据时要的是 date 对象，传 'YYYY-MM-DD' 字符串
    会在序列化时报 ``'str' object has no attribute 'year'``，整批 INSERT 直接失败
    （2026-10-21 实际踩到：4958 条数据一条也没写进去）。空值落成 1970-01-01——
    列没有默认值，省略会变成同一天，至少不会让整批失败。
    """
    if value in (None, ""):
        return date(1970, 1, 1)
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return to_date(value) or date(1970, 1, 1)


def _filter_a_share_stocks(stocks) -> tuple[List[Dict[str, Any]], int]:
    """只保留明确的 A 股记录，并返回拒绝数量。

    ``stock_info`` 既是任务主目录，也是后续代码范围校验的来源。若这里保留债券、
    B 股或指数，生成器只检查“是否在目录里”时仍会把非法代码入队。因此缓存读取、
    数据源刷新和写库三个位置都调用同一判定。
    """
    accepted: List[Dict[str, Any]] = []
    rejected = 0
    for stock in (stocks or []):
        if not isinstance(stock, dict):
            rejected += 1
            continue
        code = str(stock.get('code') or '').strip()
        if not is_a_share_code(code, stock.get('market')):
            rejected += 1
            continue
        normalized = dict(stock)
        normalized['code'] = code
        accepted.append(normalized)
    return accepted, rejected


class StockInfo:
    """
    股票信息管理类（无需实例化）
    提供股票基础信息的查询、更新等功能
    使用类方法实现，可直接通过类名调用
    """
    # 类变量，用于存储股票总数，默认为0
    _total_stock_count = 0
    # code→company_name 索引缓存，避免 get_company_name_by_code 每次线性全表扫描。
    # get_all_stocks 从数据源刷新（回填 DataConfig 缓存）时置 None 失效，下次访问重建。
    _code_name_index: Optional[Dict[str, Optional[str]]] = None
    # 类级别的logger
    logger = logging.getLogger(__name__)
    
    @classmethod
    def get_stock_count(cls) -> int:
        """
        获取股票总数，实现懒加载逻辑
        当总数为0时，调用get_all_stocks获取实际总数
        
        Returns:
            int: 股票总数
        """
        try:
            # 如果总数为0，则调用get_all_stocks获取总数
            # 注意：0 被当作「未加载」哨兵，股票真为空时会反复触发全量拉取
            if cls._total_stock_count == 0:
                cls.logger.info("股票总数为0，开始获取实际总数")
                all_stocks = cls.get_all_stocks()
                cls._total_stock_count = len(all_stocks)
                cls.logger.info(f"成功获取股票总数: {cls._total_stock_count}")
            
            return cls._total_stock_count
        except Exception as e:
            cls.logger.error(f"获取股票总数失败: {str(e)}")
            return 0
    
    @classmethod
    def get_all_stocks(cls, raise_on_error: bool = False) -> List[Dict[str, Any]]:
        """
        获取所有股票基础信息，使用缓存机制提高性能

        副作用：回填 FileConfig 缓存并写入 stock_info 表；异常时记录日志并返回空列表。
        raise_on_error=True 时改为向上抛出异常，供需要区分「取数失败」与「合法空结果」
        的调用方使用（如 get_stocks_by_market → 视图层 5xx），默认 False 保持旧行为。

        Returns:
            List[Dict[str, Any]]: 包含所有股票信息的列表
        """
        from global_config.file_config import DataConfig
        from global_config.data_fetch import DataFetchFactory

        try:
            # 尝试从缓存中获取股票信息
            list_stocks = DataConfig.get("all_stocks")
            if list_stocks is not None:
                filtered, rejected = _filter_a_share_stocks(list_stocks)
                if rejected:
                    # 旧缓存可能已含债券；读时失败关闭并立即回写清理后的目录。
                    DataConfig.set("all_stocks", filtered)
                    cls.logger.warning(
                        "股票缓存中拒绝 %d 条非 A 股记录，已回写清理后的 %d 条",
                        rejected, len(filtered),
                    )
                cls.logger.info(f"从缓存中获取股票信息，共{len(filtered)}条记录")
                return filtered

            # 如果缓存不存在，通过DataFetchFactory获取股票信息
            cls.logger.info("缓存中没有股票信息，开始从数据源获取")
            fetcher = DataFetchFactory.get_fetcher("akshare")
            list_stocks = fetcher.fetch_all_stock_basic_info()
            list_stocks, rejected = _filter_a_share_stocks(list_stocks)
            if rejected:
                cls.logger.warning("股票数据源返回 %d 条非 A 股记录，已拒绝", rejected)

            cls._total_stock_count = len(list_stocks)

            # 将获取的信息存入缓存
            if list_stocks:
                DataConfig.set("all_stocks", list_stocks)
                # 数据源已刷新：旧的 code→name 索引作废，下次访问重建
                cls._code_name_index = None
                cls.logger.info(f"成功获取并缓存股票信息，共{len(list_stocks)}条记录")
            else:
                cls.logger.warning("未获取到股票信息")
            cls.save_stocks_to_db(list_stocks)
            return list_stocks
        except Exception as e:
            cls.logger.error(f"获取所有股票信息失败: {str(e)}")
            if raise_on_error:
                raise
            return []
    
    
    
    
    
    @classmethod
    def _get_code_name_index(cls) -> Dict[str, Optional[str]]:
        """
        构建并复用 code→company_name 索引，避免每次按代码线性扫描全表。

        Returns:
            Dict[str, Optional[str]]: 股票代码到公司名称的映射（取首个匹配项）
        """
        if cls._code_name_index is None:
            index: Dict[str, Optional[str]] = {}
            for stock in cls.get_all_stocks():
                code = stock.get('code')
                # 保留首个匹配，与原线性扫描「命中即返回」的语义一致
                if code is not None and code not in index:
                    index[code] = stock.get('company_name')
            cls._code_name_index = index
        return cls._code_name_index

    @classmethod
    def get_company_name_by_code(cls, code: str) -> Optional[str]:
        """
        根据股票代码获取对应的公司名称

        Args:
            code: 股票代码

        Returns:
            Optional[str]: 公司名称，如果股票不存在则返回None
        """
        try:
            cls.logger.info(f"开始获取股票代码{code}对应的公司名称")

            # 走 code→name 索引（首次构建，之后 O(1) 命中）
            company_name = cls._get_code_name_index().get(code)
            if company_name is None:
                cls.logger.warning(f"未找到股票代码{code}对应的信息")
            else:
                cls.logger.info(f"成功获取股票代码{code}的公司名称: {company_name}")
            return company_name
        except Exception as e:
            cls.logger.error(f"获取股票代码{code}的公司名称失败: {str(e)}")
            return None
    
    
    @classmethod
    def is_stock_exist(cls, code: str) -> bool:
        """
        检查股票是否存在
        
        Args:
            code: 股票代码
            
        Returns:
            bool: 股票是否存在
        """
        company_name = cls.get_company_name_by_code(code)
        return company_name is not None
    
    @classmethod
    def get_stocks_by_market(cls, market: str) -> Union[List[Dict[str, Any]], Dict[str, str]]:
        """
        根据市场代码获取对应市场的股票信息列表

        Args:
            market: 市场代码，如'SH'（上海）、'SZ'（深圳）、'BJ'（北京）

        Returns:
            List[Dict[str, Any]]: 指定市场的股票信息列表；取数失败时返回
            {'error': ...} 哨兵（视图层据此返回 5xx），合法但无数据时仍是空列表。
        """
        try:
            cls.logger.info(f"开始获取市场{market}的股票信息列表")

            # 验证市场代码格式
            if not market or not isinstance(market, str):
                cls.logger.warning(f"无效的市场代码: {market}，应为非空字符串")
                return []

            # 转换为大写，确保格式统一
            market = market.upper()

            # 验证市场代码的有效性
            valid_markets = ['SH', 'SZ', 'BJ']
            if market not in valid_markets:
                cls.logger.warning(f"不支持的市场代码: {market}，支持的市场: {valid_markets}")
                return []

            # 从缓存获取所有股票信息；raise_on_error 让取数异常冒泡到此处，
            # 以便区分「数据源失败」与「该市场合法但无股票」两种空结果。
            all_stocks = cls.get_all_stocks(raise_on_error=True)

            # 按 market 字段过滤（stock_info 记录带 market 字段，取值 SH/SZ/BJ）。
            # 注意不能用 code.startswith(market)：code 是纯数字（如 600000），会恒为空。
            filtered_stocks = [
                stock for stock in all_stocks
                if str(stock.get('market', '')).upper() == market
            ]

            cls.logger.info(f"成功获取市场{market}的股票信息，共{len(filtered_stocks)}条记录")
            return filtered_stocks

        except Exception as e:
            cls.logger.error(f"获取市场{market}的股票信息失败: {str(e)}")
            # 哨兵：视图层（basic.py）识别到 error 后返回 500，不再伪装成 200 空列表
            return {'error': f"获取市场{market}的股票信息失败: {e}"}
    
    @classmethod
    def refresh_all(cls) -> int:
        """强制从数据源拉取股票基础信息并写库，返回条数。

        与 get_all_stocks 的区别：后者命中 FileConfig 缓存就直接返回，永远走不到
        写库那一步——stock_info 表因此长期为空，而 QWeSDK 的选股器读的正是
        stock_info_v。调度任务与命令行需要绕过缓存。
        """
        from global_config.file_config import DataConfig
        from global_config.data_fetch import DataFetchFactory

        fetcher = DataFetchFactory.get_fetcher("akshare")
        stocks, rejected = _filter_a_share_stocks(
            fetcher.fetch_all_stock_basic_info() or []
        )
        if rejected:
            cls.logger.warning("股票数据源返回 %d 条非 A 股记录，已拒绝", rejected)
        if not stocks:
            raise RuntimeError("数据源未返回有效 A 股基础信息")
        DataConfig.set("all_stocks", stocks)
        cls._code_name_index = None
        cls._total_stock_count = len(stocks)
        if not cls.save_stocks_to_db(stocks):
            raise RuntimeError("股票基础信息写库失败")
        return len(stocks)

    @classmethod
    def save_stocks_to_db(cls, stocks: List[Dict[str, Any]]) -> bool:
        """
        将股票数据保存到ClickHouse数据库的stock_info表中
        
        Args:
            stocks: 股票数据列表，每条数据包含code, name, company_name, market, listing_date字段
            
        Returns:
            bool: 保存是否成功
        """
        if not stocks or not isinstance(stocks, list):
            cls.logger.warning("无效的股票数据，必须是非空列表")
            return False

        # 先置 None：get_conn 自身失败时，except 里不会误用未定义的 conn
        conn = None
        try:
            cls.logger.info(f"开始保存{len(stocks)}条股票数据到数据库")
            
            # 获取数据库连接
            conn = get_conn()
            
            # listing_date 必须显式写入：列没有默认值，省略会落成 1970-01-01，
            # 下游按上市日筛选（新股/次新）时全部失真。
            insert_query = """
                INSERT INTO stock_info (code, name, company_name, market, listing_date)
                VALUES
            """

            # 准备数据
            data = []

            for stock in stocks:
                # 提取所需字段，确保字段存在
                code = str(stock.get('code') or '').strip()
                name = stock.get('name', '')
                company_name = stock.get('company_name', '')
                market = stock.get('market', '')
                listing_date = _normalize_listing_date(stock.get('listing_date'))

                # 跳过缺少必要字段的数据
                if not code or not name:
                    cls.logger.warning(f"跳过无效股票数据，缺少必要字段: {stock}")
                    continue
                if not is_a_share_code(code, market):
                    cls.logger.warning("拒绝非 A 股代码写入 stock_info: %s", code)
                    continue

                data.append((code, name, company_name, market, listing_date))
            
            if not data:
                cls.logger.warning("没有有效数据可保存")
                put_conn(conn)
                return False
            
            # 执行INSERT语句
            conn.execute(insert_query, data)
            cls.logger.info(f"成功保存{len(data)}条股票数据到数据库")
            
            # 归还数据库连接
            put_conn(conn)
            return True
            
        except Exception as e:
            cls.logger.error(f"保存股票数据到数据库失败: {str(e)}")
            # 归还连接（conn 可能因 get_conn 失败仍为 None）
            if conn is not None:
                try:
                    put_conn(conn)
                except Exception:
                    cls.logger.warning("归还数据库连接失败", exc_info=True)
            return False
