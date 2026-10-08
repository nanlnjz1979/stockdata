"""数据完整性检查（个股维度）。

原文件约 1390 行、含四个互不依赖的视图类，已按数据源拆分：

- CSVStdCheck                     -> views/integrity_csv_check.py（读 CSV）
- StockFormatStandardizationView  -> views/integrity_standardize.py（查 ClickHouse）

本模块保留 `DataIntegrityCheckView`（完整性统计 + 单股检查）。为保持既有导入
路径可用，下面把拆出去的两个类转出。

`FullIntegrityCheckView` 已移除（2026-10-05）：它只比 DataIntegrityCheckView 多
查一次日期连续性，而该能力已并入批量巡检（`stocks/tasks/IntegrityScanTask.py`）
与 `DataIntegrityCheckView` 本身，且前端从无调用方。
"""

import logging
import re

from django.utils import timezone
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from db import get_conn, put_conn
from global_config.stock_info import StockInfo

from views.integrity_csv_check import CSVStdCheck
from views.integrity_standardize import StockFormatStandardizationView

logger = logging.getLogger(__name__)

# 数据缺失判定的统一阈值：相邻交易日间隔超过该天数才视为异常。
MAX_DATE_GAP_DAYS = 3


def _find_missing_dates(sorted_dates):
    """在已排序的交易日序列中，找出缺失的交易日。

    只把「交易日历判定为开市、但数据里没有」的日期计为缺失。周末与非交易日
    不进入结果；日历未知（DataFetchError）时不据工作日推断，直接跳过。

    Args:
        sorted_dates: 升序排列的 date 对象列表

    Returns:
        list[str]: 缺失交易日的 'YYYY-MM-DD' 字符串列表
    """
    from datetime import timedelta
    from global_config.data_fetch import is_trading_day, DataFetchError

    missing_dates = []
    for i in range(len(sorted_dates) - 1):
        current_date = sorted_dates[i]
        next_date = sorted_dates[i + 1]
        if (next_date - current_date).days <= MAX_DATE_GAP_DAYS:
            continue
        cursor = current_date + timedelta(days=1)
        while cursor < next_date:
            try:
                if is_trading_day(cursor):
                    missing_dates.append(cursor.strftime('%Y-%m-%d'))
            except DataFetchError:
                # 日历未知时不推断行情缺失。
                pass
            cursor += timedelta(days=1)
    return missing_dates


def _normalize_dates(rows):
    """把查询返回的日期列统一成 date 对象，忽略无法解析的值。"""
    from datetime import datetime

    dates = []
    for row in rows:
        value = row[0]
        if isinstance(value, str):
            try:
                value = datetime.strptime(value.split()[0], '%Y-%m-%d').date()
            except ValueError:
                continue
        elif hasattr(value, 'date'):
            value = value.date()
        dates.append(value)
    return dates


class DataIntegrityCheckView(APIView):
    """个股维度的数据完整性检查。

    GET  /api/stocks/integrity/check   完整性统计 + 分页的代码列表（?page=&page_size=&list=）
    POST /api/stocks/integrity/check   单股票检查（请求体 {"stock_code": "..."}）
    """

    # 代码列表默认页大小与上限：避免一次回 ~4800 个代码把响应撑大
    DEFAULT_PAGE_SIZE = 500
    MAX_PAGE_SIZE = 2000

    def get(self, request):
        """完整性统计 + 分页的股票代码列表。

        原先一次性返回全部 `stocks_with_data`（约 4800 个代码）与 `missing_stocks`，
        响应偏重。现改为：始终返回统计数字（total/missing/complete 及各计数），
        代码列表按 `page`/`page_size` 分页返回，用 `list` 选择要哪一份
        （`with_data` / `missing` / `both`，默认 `both`）。
        """
        conn = None
        try:
            # 从数据库连接池获取连接
            conn = get_conn()

            if not conn:
                return Response({
                    'error': '无法获取数据库连接'
                }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)

            # 1. 查询股票代码总数（只计算个数，不获取具体代码）
            total_stocks = StockInfo.get_stock_count()  # 股票代码个数保存在total_stocks

            # 2. 查询有日数据的股票代码列表（从数据库中获取实际有数据的股票）
            # 直接使用execute方法，不需要cursor
            stocks_with_data_result = conn.execute("SELECT DISTINCT code FROM stock_daily")
            stocks_with_data = [row[0] for row in stocks_with_data_result]  # 从数据库中获取有数据的股票代码
            stocks_with_data_count = len(stocks_with_data)  # 有数据的股票数量

            # 3. 计算缺失的股票数量和完整性百分比
            missing_count = total_stocks - stocks_with_data_count
            integrity_percentage = round((stocks_with_data_count / total_stocks * 100) if total_stocks > 0 else 0, 2)

            # 4. 计算"缺失股票"的具体代码：基础股票列表里有、但日线表里没有的代码。
            with_data_set = set(stocks_with_data)
            all_codes = [stock.get('code', '') for stock in StockInfo.get_all_stocks()]
            missing_codes = [code for code in all_codes if code and code not in with_data_set]

            # 5. 分页参数
            try:
                page = max(1, int(request.GET.get('page', 1)))
            except (TypeError, ValueError):
                page = 1
            try:
                page_size = int(request.GET.get('page_size', self.DEFAULT_PAGE_SIZE))
            except (TypeError, ValueError):
                page_size = self.DEFAULT_PAGE_SIZE
            page_size = max(1, min(page_size, self.MAX_PAGE_SIZE))
            which = (request.GET.get('list') or 'both').strip()

            offset = (page - 1) * page_size
            payload = {
                'total': total_stocks,
                'missing': missing_count,
                'complete': f"{integrity_percentage}%",
                'stocks_with_data_count': stocks_with_data_count,
                'missing_stocks_count': len(missing_codes),
                'page': page,
                'page_size': page_size,
            }
            if which in ('with_data', 'both'):
                payload['stocks_with_data'] = stocks_with_data[offset:offset + page_size]
                payload['stocks_with_data_has_more'] = offset + page_size < stocks_with_data_count
            if which in ('missing', 'both'):
                payload['missing_stocks'] = missing_codes[offset:offset + page_size]
                payload['missing_stocks_has_more'] = offset + page_size < len(missing_codes)

            return Response(payload)

        except Exception as e:
            return Response({
                'error': f'完整性检查失败: {str(e)}'
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            # 确保连接被正确归还到连接池
            if conn:
                put_conn(conn)

    def post(self, request):
        """对单个股票进行完整性检查 - 从ClickHouse数据库获取数据，使用数据库连接池"""
        # 1. 参数验证
        stock_code = self._validate_stock_code(request)
        if stock_code is None:
            return Response({'error': 'stock_code is required'}, status=status.HTTP_400_BAD_REQUEST)
        
        conn = None
        try:
            # 2. 获取数据库连接
            conn = get_conn()
            if not conn:
                return Response({
                    'error': '无法获取数据库连接'
                }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
            
            # 3. 查询股票基本信息
            stock_info = StockInfo.get_company_name_by_code(stock_code)
            if not stock_info:
                return Response({'error': f'Stock {stock_code} not found'}, status=status.HTTP_404_NOT_FOUND)
            
            stock_name = stock_info
            
            # 4. 获取记录总数
            record_count = self._get_record_count(conn, stock_code)
            
            # 5. 分析完整性问题
            issues, details = self._analyze_integrity_issues(conn, stock_code, record_count)
            
            # 6. 确定状态
            status_value = self._determine_status(issues, record_count)
            
            # 7. 返回结果
            return self._build_response(stock_code, stock_name, record_count, issues, status_value, details)
        
        except Exception as e:
            return Response({
                'error': f'完整性检查失败: {str(e)}'
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            # 确保连接被正确归还到连接池
            if conn:
                put_conn(conn)

    def _validate_stock_code(self, request):
        """验证请求中的股票代码参数。

        原先只做非空检查，而该值直接来自请求体并被拼进 SQL，形如
        {"stock_code": "x' OR '1'='1"} 即可注入。现按实际代码格式白名单校验：
        6 位数字，或申万指数代码（6 位数字 + .SI）。
        """
        raw = request.data.get('stock_code')
        if raw is None:
            return None
        code = str(raw).strip()
        if not code:
            return None
        if re.fullmatch(r'\d{6}', code) or re.fullmatch(r'\d{6}\.SI', code):
            return code
        return None

    def _get_record_count(self, conn, stock_code):
        """获取股票的日数据记录总数"""
        # 使用参数化查询，避免拼接；clickhouse-driver 不支持 %s 占位符
        result = conn.execute(
            "SELECT COUNT(*) FROM stock_daily WHERE code = %(code)s",
            {"code": stock_code},
        )
        return result[0][0]
    
    def _analyze_integrity_issues(self, conn, stock_code, record_count):
        """分析数据完整性问题，返回问题列表和详细问题记录"""
        issues = []
        details = {
            'old_data_dates': [],
            'date_gaps': [],
        }

        # 检查是否有数据缺失
        if record_count == 0:
            issues.append('没有找到日数据记录')
        else:
            # 检查数据更新时间
            update_issues = self._check_data_update_time(conn, stock_code)
            issues.extend(update_issues)
            details['old_data_dates'] = update_issues

            # 检查交易日连续性，缺失的日期放入 details.date_gaps，供前端弹窗展示
            missing_dates = self._check_date_continuity(conn, stock_code)
            details['date_gaps'] = missing_dates
            if missing_dates:
                preview = missing_dates[:5]
                suffix = '...' if len(missing_dates) > 5 else ''
                issues.append(f'缺失交易日数据: {preview}{suffix}')

        return issues, details
    
    
    def _check_data_update_time(self, conn, stock_code):
        """检查数据更新时间是否及时"""
        issues = []
        
        # 获取最新交易日期
        result = conn.execute(
            "SELECT MAX(date) FROM stock_daily WHERE code = %(code)s",
            {"code": stock_code},
        )
        latest_date = result[0][0]
        
        if latest_date:
            # 计算与当前日期的天数差
            from datetime import date
            try:
                # 尝试解析日期，处理可能的格式变化
                latest_date_obj = latest_date.date()
                days_since_latest = (date.today() - latest_date_obj).days
                
                if days_since_latest > 10:  # 如果超过10天没有更新
                    issues.append(f'数据更新不及时，最近数据日期为{latest_date}')
            except ValueError as e:
                # 如果日期格式不正确，记录为问题
                logger.warning(f"日期格式异常值: {latest_date}")
                logger.warning(f"日期解析异常: {str(e)}")
                issues.append(f'日期格式错误: {latest_date}')
        
        return issues
    
    def _check_date_continuity(self, conn, stock_code):
        """检查股票日数据的日期连续性，返回缺失的日期列表"""
        # 获取该股票的所有交易日期，按日期排序
        result = conn.execute(
            "SELECT DISTINCT CAST(date AS DATE) as date FROM stock_daily "
            "WHERE code = %(code)s ORDER BY date",
            {"code": stock_code},
        )
        dates = _normalize_dates(result)

        if len(dates) <= 1:
            return []  # 如果只有0或1条记录，无法检测连续性

        return _find_missing_dates(dates)
    
    def _determine_status(self, issues, record_count):
        """根据问题列表和记录数量确定股票状态"""
        if len(issues) == 0:
            return 'complete'
        elif record_count > 0:
            return 'partial'
        else:
            return 'missing'
    
    def _build_response(self, stock_code, stock_name, record_count, issues, status_value, details=None):
        """构建API响应数据"""
        response_data = {
            'stock_code': stock_code,
            'stock_name': stock_name,
            'total_records': record_count,
            'issues': issues,
            'status': status_value,
            'timestamp': timezone.now().isoformat()
        }
        
        # 如果有详细信息，添加到响应中
        if details and status_value == 'partial':
            response_data['details'] = details

        return Response(response_data)

