"""数据完整性检查（个股维度）。

原文件约 1390 行、含四个互不依赖的视图类，已按数据源拆分：

- CSVStdCheck                     -> views/integrity_csv_check.py（读 CSV）
- StockFormatStandardizationView  -> views/integrity_standardize.py（查 ClickHouse）

本模块保留两个直接查 ClickHouse 的检查视图。为保持既有导入路径可用，
下面把拆出去的两个类转出。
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
class DataIntegrityCheckView(APIView):
    def get(self, request):
        """获取数据完整性的统计信息 - 从ClickHouse数据库中获取数据，使用数据库连接池"""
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
            missing_stocks = total_stocks - stocks_with_data_count
            integrity_percentage = round((stocks_with_data_count / total_stocks * 100) if total_stocks > 0 else 0, 2)
            
            # 只返回指定的四个字段，注意stocks_with_data字段返回的是数量而不是列表
            return Response({
                'total': total_stocks,
                'missing': missing_stocks,
                'complete': f"{integrity_percentage}%",
                'stocks_with_data': stocks_with_data
            })
        
        except Exception as e:
            return Response({
                'error': f'完整性检查失败: {str(e)}'
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            # 确保连接被正确归还到连接池
            if conn:
                put_conn(conn)
    from global_config.stock_info import StockInfo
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
            'old_data_dates': []
        }
        
        # 检查是否有数据缺失
        if record_count == 0:
            issues.append('没有找到日数据记录')
        else:
            # 检查数据更新时间
            update_issues = self._check_data_update_time(conn, stock_code)
            issues.extend(update_issues)
            details['old_data_dates'] = update_issues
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
                print(f"异常值: {latest_date}")
                print(f"异常信息: {str(e)}")
                issues.append(f'日期格式错误: {latest_date}')
        
        return issues
    
    def _check_date_continuity(self, conn, stock_code):
        """检查股票日数据的日期连续性，返回缺失的日期列表"""
        missing_dates = []
        
        # 导入交易日检查函数
        from global_config.data_fetch import is_trading_day, DataFetchError
        
        # 获取该股票的所有交易日期，按日期排序
        result = conn.execute(
            "SELECT DISTINCT CAST(date AS DATE) as date FROM stock_daily "
            "WHERE code = %(code)s ORDER BY date",
            {"code": stock_code},
        )
        dates = [row[0] for row in result]
        
        if len(dates) <= 1:
            return missing_dates  # 如果只有0或1条记录，无法检测连续性
        
        # 检查相邻日期之间是否有缺失
        from datetime import timedelta, datetime
        for i in range(len(dates) - 1):
            # 确保日期格式一致
            current_date = dates[i]
            next_date = dates[i + 1]
            
            # 处理可能的字符串日期格式
            if isinstance(current_date, str):
                current_date = datetime.strptime(current_date, '%Y-%m-%d %H:%M:%S').date()
            else:
                try:
                    current_date = current_date.date()
                except:
                    continue
            
            if isinstance(next_date, str):
                next_date = datetime.strptime(next_date, '%Y-%m-%d %H:%M:%S').date()
            else:
                try:
                    next_date = next_date.date()
                except:
                    continue
            
            # 计算两个日期之间的天数差
            days_diff = (next_date - current_date).days
            
            # 如果差值大于1天，说明可能有缺失
            # 简化处理：如果差值超过3天（考虑周末和可能的节假日），则认为有缺失
            if days_diff > 2:
                # 计算缺失的日期范围
                missing_start = current_date + timedelta(days=1)
                missing_end = next_date - timedelta(days=1)
                
                # 生成缺失的日期字符串列表
                current_missing = missing_start
                while current_missing <= missing_end:
                    # 首先检查是否为周末
                    if current_missing.weekday() < 5:  # 0=周一, 4=周五, 5=周六, 6=周日
                        try:
                            # 如果不是周末，使用data_fetch.py中的is_trading_day函数判断是否为交易日
                            if is_trading_day(current_missing):
                                missing_dates.append(current_missing.strftime('%Y-%m-%d'))
                        except DataFetchError as e:
                            # 日历未知时不能据工作日推断开市。
                            print(f"检查交易日失败: {str(e)}")
                    # 周末日期直接跳过，不添加到缺失列表中
                    current_missing += timedelta(days=1)
        
        return missing_dates
    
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


class FullIntegrityCheckView(APIView):
    """
    股票数据完整性检查视图
    每次调用处理单个股票代码
    使用ClickHouse数据库连接池进行数据查询
    """
    from global_config.stock_info import StockInfo
    def post(self, request):
        # 1. 参数验证
        stock_code = self._validate_stock_code(request)
        if not stock_code:
            return self._error_response('股票代码不能为空', status.HTTP_400_BAD_REQUEST)
        
        conn = None
        try:
            # 2. 获取数据库连接
            conn = get_conn()
            if conn is None:
                return self._error_response('无法获取数据库连接', status.HTTP_503_SERVICE_UNAVAILABLE)
            
            # 3. 查询股票基本信息
            stock_name = StockInfo.get_company_name_by_code(stock_code)
            if not stock_name:
                return self._error_response('未找到股票信息', status.HTTP_404_NOT_FOUND)
            
            # 4. 获取日数据记录数
            daily_count = self._get_daily_count(conn, stock_code)
            
            # 5. 检查日期连续性
            missing_dates = self._check_date_continuity(conn, stock_code)
            
            # 6. 检查数据更新时间
            update_issues, last_update = self._get_last_update_date(conn, stock_code, daily_count)
            
            # 7. 合并所有问题
            issues = []
            details = {
                'date_gaps': missing_dates,
                'old_data_dates': update_issues
            }
            
            if missing_dates:
                issues.append(f'缺失交易日数据: {missing_dates[:5]}...' if len(missing_dates) > 5 else f'缺失交易日数据: {missing_dates}')
            
            issues.extend(update_issues)
            
            # 8. 确定状态
            status_value = self._determine_status(issues, daily_count)
            
            # 9. 构建响应
            return self._build_response(stock_code, stock_name, daily_count, issues, status_value, last_update, details)
            
        except Exception as e:
            print(f"完整性检查异常: {str(e)}")
            return self._error_response(f"服务器内部错误: {str(e)}", status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            if conn:
                put_conn(conn)
    
    def _validate_stock_code(self, request):
        """验证请求中的股票代码参数"""
        return request.data.get('stock_code')
    
    def _error_response(self, message, status_code):
        """构建统一的错误响应"""
        return Response({'error': message}, status=status_code)
    
    def _get_daily_count(self, conn, stock_code):
        """获取股票的日数据记录总数"""
        # 使用参数化查询，避免拼接；clickhouse-driver 不支持 %s 占位符
        result = conn.execute(
            "SELECT COUNT(*) FROM stock_daily WHERE code = %(code)s",
            {"code": stock_code},
        )
        return result[0][0]
    
    
    def _check_date_continuity(self, conn, stock_code):
        """检查股票日数据的日期连续性，返回缺失的日期列表"""
        missing_dates = []
        
        # 导入交易日检查函数
        from global_config.data_fetch import is_trading_day, DataFetchError
        
        # 获取该股票的所有交易日期，按日期排序
        # 直接使用ClickHouse客户端的execute方法，不需要cursor
        result = conn.execute(
            "SELECT DISTINCT date FROM stock_daily WHERE code = %(code)s ORDER BY date",
            {"code": stock_code},
        )
        dates = [row[0] for row in result]
        
        if len(dates) <= 1:
            return missing_dates  # 如果只有0或1条记录，无法检测连续性
        
        # 检查相邻日期之间是否有缺失
        from datetime import timedelta, datetime
        for i in range(len(dates) - 1):
            current_date = dates[i]
            next_date = dates[i + 1]
            
            # 处理可能的字符串日期格式
            if isinstance(current_date, str):
                current_date = datetime.strptime(current_date, '%Y-%m-%d %H:%M:%S').date()
            else:
                try:
                    current_date = current_date.date()
                except:
                    continue
            
            if isinstance(next_date, str):
                next_date = datetime.strptime(next_date, '%Y-%m-%d %H:%M:%S').date()
            else:
                try:
                    next_date = next_date.date()
                except:
                    continue
            
            # 计算两个日期之间的天数差
            days_diff = (next_date - current_date).days
            
            # 如果差值大于1天，说明可能有缺失
            # 注意：这里需要考虑周末和节假日
            # 简化处理：如果差值超过3天（考虑周末和可能的节假日），则认为有缺失
            if days_diff > 3:
                # 计算缺失的日期范围
                missing_start = current_date + timedelta(days=1)
                missing_end = next_date - timedelta(days=1)
                
                # 生成缺失的日期字符串列表
                current_missing = missing_start
                while current_missing <= missing_end:
                    # 首先检查是否为周末
                    if current_missing.weekday() < 5:  # 0=周一, 4=周五, 5=周六, 6=周日
                        try:
                            # 如果不是周末，使用data_fetch.py中的is_trading_day函数判断是否为交易日
                            if is_trading_day(current_missing):
                                missing_dates.append(current_missing.strftime('%Y-%m-%d'))
                        except DataFetchError as e:
                            # 日历未知时不能据工作日推断开市。
                            print(f"检查交易日失败: {str(e)}")
                    # 周末日期直接跳过，不添加到缺失列表中
                    current_missing += timedelta(days=1)
        
        return missing_dates
    
    def _get_last_update_date(self, conn, stock_code, daily_count):
        """获取最后更新日期并检查更新时间"""
        issues = []
        
        # 获取最新交易日期
        # 直接使用ClickHouse客户端的execute方法，不需要cursor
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
                print(f"异常值: {latest_date}")
                print(f"异常信息: {str(e)}")
                issues.append(f'日期格式错误: {latest_date}')
        else:
            issues.append('没有找到交易日期数据')
        
        return issues, latest_date
    
    def _determine_status(self, issues, daily_count):
        """根据问题列表和记录数量确定股票状态"""
        if len(issues) == 0:
            return 'complete'
        elif daily_count > 0:
            return 'partial'
        else:
            return 'missing'
    
    def _build_response(self, stock_code, stock_name, daily_count, issues, status_value, last_update, details=None):
        """构建响应数据"""
        response_data = {
            'stock_code': stock_code,
            'stock_name': stock_name,
            'total_records': daily_count,
            'issues': issues,
            'status': status_value,
            'last_update': last_update,
            'timestamp': timezone.now().isoformat()
        }
        
        # 如果有详细信息，添加到响应中
        if details and status_value == 'partial':
            response_data['details'] = details
        
        return response_data



    
    
    


