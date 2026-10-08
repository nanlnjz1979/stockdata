"""股票数据格式标准化检查（/api/stocks/integrity/format/standardization）。

从 views/integrity_views.py 抽出。与 integrity_csv_check 的区别是数据源：
本视图直接查 ClickHouse 的 stock_daily 表，按个股逐项检查。

四项检查的阈值、措辞与状态判定统一由 `stocks/integrity_rules.py` 提供，本模块
只负责「从 ClickHouse 取数并算好计数」。CSV 视图走同一套规则，避免两边结论打架。
"""

import logging

from django.utils import timezone
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from db import get_conn, put_conn
from global_config.stock_info import StockInfo
from stocks import integrity_rules as rules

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
    数据源为 ClickHouse 的 stock_daily 表（QuestDB 已废弃）。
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
            # 原实现查的是不存在的 stock_basic 表；基础信息统一由 StockInfo 提供。
            stock_name = StockInfo.get_company_name_by_code(stock_code)
            if not stock_name:
                return Response({'error': f'Stock {stock_code} not found'}, status=status.HTTP_404_NOT_FOUND)

            # 4. 获取记录总数
            result = conn.execute(
                "SELECT COUNT(*) FROM stock_daily WHERE code = %(code)s",
                {"code": stock_code},
            )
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
        try:
            # 价格非正 / 越界 / 量额为负 —— 阈值取自共享规则模块
            result = conn.execute("""
                SELECT
                  countIf(open <= %(pmin)s OR close <= %(pmin)s OR high <= %(pmin)s OR low <= %(pmin)s) AS bad_price,
                  countIf(open > %(pmax)s OR close > %(pmax)s OR high > %(pmax)s OR low > %(pmax)s) AS out_of_range,
                  countIf(volume < 0 OR amount < 0) AS neg_volume
                FROM stock_daily WHERE code = %(code)s
            """, {"code": stock_code, "pmin": rules.PRICE_MIN, "pmax": rules.PRICE_MAX})
            bad_price, out_of_range, neg_volume = [int(x) for x in result[0]] if result else (0, 0, 0)
            return rules.accuracy_result(
                bad_price_count=bad_price,
                out_of_range_count=out_of_range,
                negative_volume_count=neg_volume,
            )
        except Exception as e:
            return rules._result([f'准确性检查失败: {str(e)}'], {})

    def _check_data_logical(self, conn, stock_code):
        """
        数据逻辑性检查
        检查数据之间的逻辑关系是否合理
        """
        try:
            # 开/收盘价是否落在 [low, high] 内
            result = conn.execute("""
                SELECT countIf(open < low OR open > high OR close < low OR close > high)
                FROM stock_daily WHERE code = %(code)s
            """, {"code": stock_code})
            price_range_count = int(result[0][0]) if result else 0
            return rules.logical_result(price_range_count=price_range_count)
        except Exception as e:
            return rules._result([f'逻辑性检查失败: {str(e)}'], {})

    def _check_data_format(self, conn, stock_code):
        """
        数据格式标准化检查
        检查数据字段的格式是否符合标准
        """
        try:
            # 必填字段缺失 + 数字字段无法转换（ClickHouse 中即 NULL/转换异常）
            result = conn.execute("""
                SELECT
                  countIf(date IS NULL OR open IS NULL OR close IS NULL OR high IS NULL OR low IS NULL) AS missing,
                  countIf(CAST(volume AS BIGINT) IS NULL OR CAST(amount AS DOUBLE) IS NULL OR CAST(open AS DOUBLE) IS NULL) AS non_numeric
                FROM stock_daily WHERE code = %(code)s
            """, {"code": stock_code})
            missing, non_numeric = [int(x) for x in result[0]] if result else (0, 0)
            return rules.format_result(missing_count=missing, non_numeric_count=non_numeric)
        except Exception as e:
            return rules._result([f'格式检查失败: {str(e)}'], {})
    
    def _check_suspension_days(self, conn, stock_code):
        """
        停牌日检测
        识别股票可能的停牌日期。交易日判定走权威日历（与 CSV 版共用
        `rules.find_suspension_days`）。
        """
        try:
            # 权威交易日历；不可用时为 None（helper 会降级为工作日近似）
            calendar = None
            try:
                from stocks.trading_calendar import get_published_calendar
                calendar = get_published_calendar() or None
            except Exception as exc:
                logger.warning("[格式标准化] 交易日历不可用，停牌判定降级为工作日近似: %s", exc)

            # 交易日列表（FINAL：取逻辑行）
            result = conn.execute("""
                SELECT DISTINCT CAST(date AS DATE) as date FROM stock_daily FINAL
                WHERE code = %(code)s ORDER BY date
            """, {"code": stock_code})
            trading_days = rules.normalize_days(result)

            if len(trading_days) < 2:
                return rules.suspension_result()

            suspension_days = rules.find_suspension_days(trading_days, calendar)

            # 可疑数据（有交易记录但成交量为0）
            result = conn.execute("""
                SELECT CAST(date AS DATE), volume FROM stock_daily FINAL
                WHERE code = %(code)s AND volume = 0
            """, {"code": stock_code})
            suspicious_days = []
            for record in (result or []):
                suspicious_days.append({
                    "date": record[0].strftime('%Y-%m-%d') if hasattr(record[0], 'strftime') else str(record[0]),
                    "reason": "成交量为0但有价格数据",
                })

        except Exception as e:
            return rules._result([f'停牌日检测失败: {str(e)}'], {})

        return rules.suspension_result(
            suspension_days=suspension_days,
            suspicious_days=suspicious_days,
        )
