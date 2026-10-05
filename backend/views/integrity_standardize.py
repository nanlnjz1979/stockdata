"""股票数据格式标准化检查（/api/stocks/integrity/format/standardization）。

从 views/integrity_views.py 抽出。与 integrity_csv_check 的区别是数据源：
本视图直接查 ClickHouse 的 stock_daily 表，按个股逐项检查。
"""

import logging
from datetime import datetime, timedelta

from django.utils import timezone
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from db import get_conn, put_conn
from global_config.data_fetch import is_trading_day, DataFetchError

logger = logging.getLogger(__name__)


class StockFormatStandardizationView(APIView):
    """
    股票数据格式标准化检查视图
    实现两个步骤的检测流程：
    1. 第一步：通过stock_daily表获得要检测股票的列表（复用stocks/integrity/check接口的GET方法）
    2. 第二步：对每个股票进行四个方面的检测
        a. 数据准确性检查
        b. 数据逻辑性检查
        c. 数据格式标准化检查
        d. 停牌日检测
    使用QuestDB数据库直接查询实际数据
    """
    
    def post(self, request):
        """执行单股票的数据格式标准化检查"""
        # 1. 参数验证
        stock_code = request.data.get('stock_code')
        if not stock_code:
            return Response({'error': 'stock_code is required'}, status=status.HTTP_400_BAD_REQUEST)
        
        conn = None
        try:
            # 2. 获取数据库连接
            conn = get_conn()
            if not conn:
                return Response({
                    'error': '无法获取数据库连接'
                }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
            
            # ClickHouse客户端直接使用execute方法，不需要cursor
            # 3. 查询股票基本信息
            result = conn.execute("SELECT name FROM stock_basic WHERE code = %s", [stock_code])
            if not result:
                return Response({'error': f'Stock {stock_code} not found'}, status=status.HTTP_404_NOT_FOUND)
            
            stock_name = result[0][0]
            
            # 4. 获取记录总数
            result = conn.execute("SELECT COUNT(*) FROM stock_daily WHERE code = %s", [stock_code])
            record_count = result[0][0] if result else 0
            
            # 5. 执行四个方面的检测
            check_results = {
                'stock_code': stock_code,
                'stock_name': stock_name,
                'total_records': record_count,
                'accuracy_check': self._check_data_accuracy(conn, stock_code),
                'logical_check': self._check_data_logical(conn, stock_code),
                'format_check': self._check_data_format(conn, stock_code),
                'suspension_check': self._check_suspension_days(conn, stock_code),
                'timestamp': timezone.now().isoformat()
            }
            
            # 6. 整体状态判断
            all_passed = (
                check_results['accuracy_check']['status'] == 'pass' and
                check_results['logical_check']['status'] == 'pass' and
                check_results['format_check']['status'] == 'pass'
            )
            check_results['overall_status'] = 'pass' if all_passed else 'fail'
            
            return Response(check_results)
        
        except Exception as e:
            return Response({
                'error': f'数据格式标准化检查失败: {str(e)}'
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        finally:
            # 确保连接被正确归还到连接池
            if conn:
                put_conn(conn)
    
    def _check_data_accuracy(self, conn, stock_code):
        """
        数据准确性检查
        检查数据是否在合理范围内，没有异常值
        """
        issues = []
        details = {}
        
        try:
            # 检查价格是否为负数或零
            result = conn.execute("""
                SELECT COUNT(*) FROM stock_daily 
                WHERE code = %s AND (open <= 0 OR close <= 0 OR 
                                    high <= 0 OR low <= 0)
            """, [stock_code])
            invalid_price_count = result[0][0] if result else 0
            if invalid_price_count > 0:
                issues.append(f'存在{invalid_price_count}条价格异常记录')
                details['invalid_price_count'] = invalid_price_count
            
            # 检查交易量和成交额是否为负数
            result = conn.execute("""
                SELECT COUNT(*) FROM stock_daily 
                WHERE code = %s AND (volume < 0 OR amount < 0)
            """, [stock_code])
            invalid_trade_count = result[0][0] if result else 0
            if invalid_trade_count > 0:
                issues.append(f'存在{invalid_trade_count}条交易量/成交额异常记录')
                details['invalid_trade_count'] = invalid_trade_count
            
            # 检查价格范围合理性（最高价应大于等于最低价）
            result = conn.execute("""
                SELECT COUNT(*) FROM stock_daily 
                WHERE code = %s AND high < low
            """, [stock_code])
            invalid_range_count = result[0][0] if result else 0
            if invalid_range_count > 0:
                issues.append(f'存在{invalid_range_count}条价格范围异常记录')
                details['invalid_range_count'] = invalid_range_count
            
        except Exception as e:
            issues.append(f'准确性检查失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }
    
    def _check_data_logical(self, conn, stock_code):
        """
        数据逻辑性检查
        检查数据之间的逻辑关系是否合理
        """
        issues = []
        details = {}
        
        try:
            # 检查开盘价是否在当日最高和最低价之间
            result = conn.execute("""
                SELECT COUNT(*) FROM stock_daily 
                WHERE code = %s AND (open < low OR open > high)
            """, [stock_code])
            open_price_issue_count = result[0][0] if result else 0
            if open_price_issue_count > 0:
                issues.append(f'存在{open_price_issue_count}条开盘价异常记录')
                details['open_price_issue_count'] = open_price_issue_count
            
            # 检查收盘价是否在当日最高和最低价之间
            result = conn.execute("""
                SELECT COUNT(*) FROM stock_daily 
                WHERE code = %s AND (close < low OR close > high)
            """, [stock_code])
            close_price_issue_count = result[0][0] if result else 0
            if close_price_issue_count > 0:
                issues.append(f'存在{close_price_issue_count}条收盘价异常记录')
                details['close_price_issue_count'] = close_price_issue_count
            
            # 检查涨跌幅是否合理（超过20%可能是异常）
            #
            #result = conn.execute("""
            #    SELECT COUNT(*) FROM stock_daily 
            #    WHERE code = %s AND abs((close_price - prev_close) / prev_close * 100) > 20
            #    AND prev_close > 0
            #""", [stock_code])
            #huge_fluctuation_count = result[0][0] if result else 0
            #if huge_fluctuation_count > 0:
            #    issues.append(f'存在{huge_fluctuation_count}条涨跌幅异常记录')
            #    details['huge_fluctuation_count'] = huge_fluctuation_count
            
        except Exception as e:
            issues.append(f'逻辑性检查失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }
    
    def _check_data_format(self, conn, stock_code):
        """
        数据格式标准化检查
        检查数据字段的格式是否符合标准
        """
        issues = []
        details = {}
        
        try:
            # 检查必填字段是否有空值
            result = conn.execute("""
                SELECT COUNT(*) FROM stock_daily 
                WHERE code = %s AND (date IS NULL OR open IS NULL OR 
                                    close IS NULL OR high IS NULL OR 
                                    low IS NULL)
            """, [stock_code])
            missing_required_count = result[0][0] if result else 0
            if missing_required_count > 0:
                issues.append(f'存在{missing_required_count}条必填字段缺失记录')
                details['missing_required_count'] = missing_required_count
            
            # 检查数据类型一致性（通过查询有问题的记录）
            # 在QuestDB中，我们可以通过一些基本检查来验证字段格式
            result = conn.execute("""
                SELECT COUNT(*) FROM stock_daily 
                WHERE code = %s AND 
                (CAST(volume AS BIGINT) IS NULL OR 
                 CAST(amount AS DOUBLE) IS NULL OR
                 CAST(open AS DOUBLE) IS NULL)
            """, [stock_code])
            format_issue_count = result[0][0] if result else 0
            if format_issue_count > 0:
                issues.append(f'存在{format_issue_count}条数据格式异常记录')
                details['format_issue_count'] = format_issue_count
            
            # 检查adjust_type字段值的合法性
            # 移除adjust_type字段值合法性检查，因为数据库已不再有该字段
            
        except Exception as e:
            issues.append(f'格式检查失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }
    
    def _check_suspension_days(self, conn, stock_code):
        """
        停牌日检测
        识别股票可能的停牌日期
        """
        issues = []
        details = {
            "suspension_days": [],
            "suspicious_days": []
        }
        
        try:
            # 获取该股票的交易日期范围
            result = conn.execute("""
                SELECT MIN(date), MAX(date) FROM stock_daily WHERE code = %s
            """, [stock_code])
            date_range = result[0] if result else None
            
            if not date_range or not date_range[0] or not date_range[1]:
                issues.append('无法获取交易日期范围')
                return {
                    "status": "fail",
                    "issues": issues,
                    "details": details
                }
            
            # 解析日期范围
            start_date = date_range[0]
            end_date = date_range[1]
            
            # 转换为datetime对象
            if isinstance(start_date, str):
                start_date = datetime.strptime(start_date.split()[0], '%Y-%m-%d').date()
            else:
                start_date = start_date.date() if hasattr(start_date, 'date') else start_date
            
            if isinstance(end_date, str):
                end_date = datetime.strptime(end_date.split()[0], '%Y-%m-%d').date()
            else:
                end_date = end_date.date() if hasattr(end_date, 'date') else end_date
            
            # 获取交易日列表（从现有数据中）
            result = conn.execute("""
                SELECT DISTINCT CAST(date AS DATE) as date  FROM stock_daily WHERE code = %s
                ORDER BY date
            """, [stock_code])
            trading_days = [row[0].date() if hasattr(row[0], 'date') else row[0] for row in (result or [])]
            
            # 检测可能的停牌日（交易日列表中的间隔日期）
            current_date = start_date
            while current_date <= end_date:
                # 检查是否为交易日
                try:
                    # 使用 is_trading_day 函数判断是否为交易日
                    if current_date.weekday() <= 5:
                        if is_trading_day(current_date):
                            # 检查是否在交易日列表中
                            if current_date not in trading_days:
                                # 是交易日又没有在交易日列表中，可能是停牌日
                                # 检查前后是否有交易日（确认是中间缺失）
                                has_prev = any(d < current_date for d in trading_days)
                                has_next = any(d > current_date for d in trading_days)
                            
                                if has_prev and has_next:
                                    date_str = current_date.strftime('%Y-%m-%d')
                                    details["suspension_days"].append(date_str)
                
                except DataFetchError as e:
                    # 日历未知时不推断停牌或行情缺失。
                    print(f"检查交易日失败: {str(e)}")
                
                current_date += timedelta(days=1)
            
            # 检测可疑数据（有交易记录但成交量为0）
            result = conn.execute("""
                SELECT CAST(date AS DATE), volume FROM stock_daily 
                WHERE code = %s AND volume = 0
            """, [stock_code])
            zero_volume_records = result or []
            
            for record in zero_volume_records:
                details["suspicious_days"].append({
                    "date": record[0].strftime('%Y-%m-%d') if hasattr(record[0], 'strftime') else str(record[0]),
                    "reason": "成交量为0但有价格数据"
                })
            
            # 记录检查结果
            if details["suspension_days"]:
                issues.append(f'检测到{len(details["suspension_days"])}个可能的停牌日')
            
            if details["suspicious_days"]:
                issues.append(f'检测到{len(details["suspicious_days"])}个可疑的交易数据记录')
            
        except Exception as e:
            issues.append(f'停牌日检测失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "warn",
            "issues": issues,
            "details": details
        }
