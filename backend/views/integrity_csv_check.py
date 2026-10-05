"""CSV 数据格式标准化检查（/api/stocks/integrity/csv_check）。

从 views/integrity_views.py 抽出（该文件原本约 1390 行，四个视图类互不依赖）。
本视图读 CSV 文件做四项检查：准确性、逻辑性、格式、停牌日。
"""

import os
import re
import logging
from datetime import datetime, timedelta

import pandas as pd
from django.conf import settings
from django.utils import timezone
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from global_config.stock_info import StockInfo
from stocks.utils import join_path

logger = logging.getLogger(__name__)


class CSVStdCheck(APIView):
    """
    股票数据格式标准化检查视图
    实现两个步骤的检测流程：
    1. 第一步：通过GET方法获取所有基础股票数据的结合
    2. 第二步：通过POST方法检测指定股票代码的CSV文件数据完整性和正确性
    使用QuestDB数据库直接查询实际数据
    """
    
    def get(self, request):
        """获取所有基础股票数据的结合，用于CSV异常值检测的第一步"""

        try:
            # 否则获取所有股票的基本信息，使用StockInfo.get_all_stocks()函数
            stocks = StockInfo.get_all_stocks()
            
            # 构建响应数据
            pending_stocks = [stock.get('code', '') for stock in stocks]  # get_all_stocks()返回字典列表格式
            
            
            return Response({
                # 添加新字段以支持前端需求
                'pending_stocks': pending_stocks,
                'total': len(pending_stocks),
                'message': '获取待检测股票列表成功'
            })
        
        except Exception as e:
            return Response({
                'error': f'获取待检测股票列表失败: {str(e)}',
                'pending_stocks': [],
                'total': 0
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
    
    def _enhanced_stock_data_checks(self, df):
        """
        增强型股票数据校验
        基于CSV文件格式的股票数据进行全面校验
        
        根据用户提供的CSV数据格式：
        "code","date","open","close","high","low","volume", "amount", "turnover","outstanding_share"
        
        添加的校验规则：
        1. 交易日期连续性检查
        2. 成交额和成交量一致性检查
        3. 换手率合理性检查
        4. 流通股本稳定性检查
        5. 价格数据连续性检查（无异常跳变）
        6. 数据重复检查
        7. 涨跌幅限制检查（A股±10%）
        8. 价格逻辑关系检查（high >= open/close >= low）
        
        重要说明：所有数据对比检查不再按adjust_type分组，因为数据库已移除该字段
        """
        issues = []
        details = {}
        
        try:
            # 1. 数据重复检查
            if 'date' in df.columns:
                duplicate_dates = df[df.duplicated('date', keep=False)]
                if not duplicate_dates.empty:
                    duplicate_count = len(duplicate_dates)
                    issues.append(f'检测到{duplicate_count}条重复的交易日记录')
                    details['duplicate_dates_count'] = duplicate_count
            
            # 处理其他检查，不按adjust_type分组
            self._process_adjust_type_group(df, issues, details)
                
        except Exception as e:
            issues.append(f'增强型校验失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }
        
    def _process_adjust_type_group(self, df, issues, details):
        """
        处理数据校验，不再按adjust_type分组
        
        参数：
        - df: 数据DataFrame
        - issues: 全局issues列表
        - details: 全局details字典
        """
        try:
            # 1. 交易日期连续性检查（除停牌日外）
            if 'date' in df.columns and len(df) > 1:
                df_copy = df.copy()
                df_copy['date'] = pd.to_datetime(df_copy['date'])
                df_copy = df_copy.sort_values('date')
                
                # 计算日期差值
                date_diffs = df_copy['date'].diff().dt.days
                large_gaps = date_diffs[date_diffs > 5]  # 超过5天的间隔视为异常
                
                if not large_gaps.empty:
                    gap_count = len(large_gaps)
                    issues.append(f'检测到{gap_count}个交易日期异常间隔（超过5天）')
                    details['large_date_gaps_count'] = gap_count
            
            # 2. 成交额和成交量一致性检查
            if all(col in df.columns for col in ['volume', 'amount', 'close']):
                # 尝试转换为数值类型
                try:
                    df_numeric = df.copy()
                    df_numeric['volume'] = pd.to_numeric(df_numeric['volume'])
                    df_numeric['amount'] = pd.to_numeric(df_numeric['amount'])
                    df_numeric['close'] = pd.to_numeric(df_numeric['close'])
                    
                    # 计算理论成交额（成交量 * 收盘价）
                    df_numeric['theoretical_amount'] = df_numeric['volume'] * df_numeric['close']
                    
                    # 过滤掉成交量为0的行
                    valid_data = df_numeric[df_numeric['volume'] > 0]
                    
                    if len(valid_data) > 0:
                        # 计算偏差率
                        valid_data['deviation_rate'] = abs(valid_data['amount'] - valid_data['theoretical_amount']) / valid_data['amount']
                        
                        # 检查偏差是否过大（超过20%）
                        large_deviation = valid_data[valid_data['deviation_rate'] > 0.2]
                        if not large_deviation.empty:
                            deviation_count = len(large_deviation)
                            issues.append(f'检测到{deviation_count}条成交额与成交量不一致的异常记录')
                        details['成交额成交量不一致_count'] = deviation_count
                except Exception as e:
                    issues.append(f'成交额一致性检查失败: {str(e)}')
            
            # 3. 换手率合理性检查
            if 'turnover' in df.columns:
                try:
                    df_numeric = df.copy()
                    df_numeric['turnover'] = pd.to_numeric(df_numeric['turnover'])
                    
                    # 检查换手率是否在合理范围内（0-100%）
                    invalid_turnover = df_numeric[(df_numeric['turnover'] < 0) | (df_numeric['turnover'] > 1)]
                    invalid_count = len(invalid_turnover)
                    
                    if invalid_count > 0:
                        issues.append(f'检测到{invalid_count}条换手率异常记录（应在0-100%范围内）')
                        details['invalid_turnover_count'] = invalid_count
                    
                    # 检查异常高的换手率
                    high_turnover = df_numeric[df_numeric['turnover'] > 0.5]  # 超过50%视为异常高
                    high_count = len(high_turnover)
                    if high_count > 0:
                        # 获取异常高换手率的具体日期
                        # 检查date列是否为字符串类型，如果是则转换为datetime
                        if pd.api.types.is_string_dtype(high_turnover['date']):
                            # 处理ISO格式的日期字符串 (如 "1991-04-03T00:00:00.000000Z")
                            high_turnover_dates = []
                            for date_str in high_turnover['date']:
                                # 提取日期部分（T之前的部分）
                                if isinstance(date_str, str) and 'T' in date_str:
                                    date_part = date_str.split('T')[0]
                                    high_turnover_dates.append(date_part)
                                else:
                                    # 尝试转换为datetime然后格式化
                                    try:
                                        date_obj = pd.to_datetime(date_str)
                                        high_turnover_dates.append(date_obj.strftime('%Y-%m-%d'))
                                    except:
                                        high_turnover_dates.append(str(date_str))
                        else:
                            # 如果已经是datetime类型，直接格式化
                            high_turnover_dates = high_turnover['date'].dt.strftime('%Y-%m-%d').tolist()
                        # 限制显示的日期数量，避免消息过长
                        display_dates = high_turnover_dates[:5]  # 只显示前5个日期
                        dates_str = ', '.join(display_dates)
                        if len(high_turnover_dates) > 5:
                            dates_str += f'... 等{high_count}天'
                        else:
                            dates_str += f'，共{high_count}天'
                        
                        issues.append(f'检测到{high_count}条换手率异常高的记录（>50%），日期：{dates_str}')
                        details['high_turnover_count'] = high_count
                        details['high_turnover_dates'] = high_turnover_dates  # 保存所有日期到details
                except Exception as e:
                    issues.append(f'换手率检查失败: {str(e)}')
            
            # 4. 流通股本稳定性检查
            if 'outstanding_share' in df.columns:
                try:
                    df_numeric = df.copy()
                    df_numeric['outstanding_share'] = pd.to_numeric(df_numeric['outstanding_share'])
                    
                    # 检查流通股本不应为负值
                    neg_outstanding = df_numeric['outstanding_share'] < 0
                    neg_outstanding_count = neg_outstanding.sum()
                    if neg_outstanding_count > 0:
                        issues.append(f'检测到{neg_outstanding_count}条流通股本为负值的异常记录')
                        details['negative_outstanding_count'] = neg_outstanding_count
                    
                    # 检查流通股本异常波动
                    if len(df_numeric) > 1:
                        outstanding_std = df_numeric['outstanding_share'].std()
                        outstanding_mean = df_numeric['outstanding_share'].mean()
                        
                        if outstanding_mean > 0:
                            cv = outstanding_std / outstanding_mean  # 变异系数
                            if cv > 0.5:  # 变异系数超过50%视为异常波动
                                issues.append('流通股本存在异常波动')
                                details['流通股本变异系数'] = round(cv, 4)
                except Exception as e:
                    issues.append(f'流通股本检查失败: {str(e)}')
            
            # 5. 涨跌幅限制检查（A股±10%）
            if 'close' in df.columns and 'date' in df.columns:
                try:
                    df_numeric = df.copy()
                    df_numeric['close'] = pd.to_numeric(df_numeric['close'])
                    df_numeric = df_numeric.sort_values('date')
                    
                    # 计算涨跌幅
                    df_numeric['pct_change'] = df_numeric['close'].pct_change() * 100
                    
                    # 检查是否超过A股限制（±10%，允许1%的误差范围）
                    abnormal_changes = df_numeric[abs(df_numeric['pct_change']) > 11]  # 允许1%误差
                    if not abnormal_changes.empty:
                        abnormal_count = len(abnormal_changes)
                        
                        # 获取异常涨跌幅的具体日期
                        # 检查date列是否为字符串类型，如果是则转换处理
                        if pd.api.types.is_string_dtype(abnormal_changes['date']):
                            # 处理ISO格式的日期字符串 (如 "1991-04-03T00:00:00.000000Z")
                            abnormal_dates = []
                            for date_str in abnormal_changes['date']:
                                # 提取日期部分（T之前的部分）
                                if isinstance(date_str, str) and 'T' in date_str:
                                    date_part = date_str.split('T')[0]
                                    abnormal_dates.append(date_part)
                                else:
                                    # 尝试转换为datetime然后格式化
                                    try:
                                        date_obj = pd.to_datetime(date_str)
                                        abnormal_dates.append(date_obj.strftime('%Y-%m-%d'))
                                    except:
                                        abnormal_dates.append(str(date_str))
                        else:
                            # 如果已经是datetime类型，直接格式化
                            abnormal_dates = abnormal_changes['date'].dt.strftime('%Y-%m-%d').tolist()
                        
                        # 限制显示的日期数量，避免消息过长
                        display_dates = abnormal_dates[:5]  # 只显示前5个日期
                        dates_str = ', '.join(display_dates)
                        if len(abnormal_dates) > 5:
                            dates_str += f'... 等{abnormal_count}天'
                        else:
                            dates_str += f'，共{abnormal_count}天'
                        
                        issues.append(f'检测到{abnormal_count}条涨跌幅异常记录（超过±11%），日期：{dates_str}')
                        details['abnormal_pct_change_count'] = abnormal_count
                        details['abnormal_pct_change_dates'] = abnormal_dates  # 保存所有异常日期
                except Exception as e:
                    issues.append(f'涨跌幅检查失败: {str(e)}')
            
            # 7. 价格逻辑关系检查
            price_columns = ['open', 'close', 'high', 'low']
            if all(col in df.columns for col in price_columns):
                try:
                    df_numeric = df.copy()
                    for col in price_columns:
                        df_numeric[col] = pd.to_numeric(df_numeric[col], errors='coerce')
                    
                    # 检查high >= open/close >= low
                    high_violations = ((df_numeric['high'] < df_numeric['open']) | 
                                      (df_numeric['high'] < df_numeric['close']))
                    low_violations = ((df_numeric['low'] > df_numeric['open']) | 
                                     (df_numeric['low'] > df_numeric['close']))
                    
                    violations = high_violations | low_violations
                    violation_count = violations.sum()
                    
                    if violation_count > 0:
                        issues.append(f'检测到{violation_count}条价格逻辑关系异常记录（high应>=open/close>=low）')
                        details['price_logic_violations_count'] = violation_count
                except Exception as e:
                    issues.append(f'价格逻辑检查失败: {str(e)}')
            
            # 8. 价格数据连续性检查（无异常跳变）
            if 'close' in df.columns and len(df) > 1:
                try:
                    df_numeric = df.copy()
                    df_numeric['close'] = pd.to_numeric(df_numeric['close'])
                    df_numeric = df_numeric.sort_values('date')
                    
                    # 计算价格变化率（绝对值）
                    df_numeric['price_change_pct'] = df_numeric['close'].pct_change().abs()
                    
                    # 检测异常跳变（超过30%且不是第一天）
                    abnormal_jumps = df_numeric[(df_numeric['price_change_pct'] > 0.3) & 
                                              (df_numeric['price_change_pct'].notna())]
                    
                    if not abnormal_jumps.empty:
                        jump_count = len(abnormal_jumps)
                        issues.append(f'检测到{jump_count}个价格异常跳变点（超过30%的变化）')
                        details['price_abnormal_jumps_count'] = jump_count
                except Exception as e:
                    issues.append(f'价格连续性检查失败: {str(e)}')
            
        except Exception as e:
            issues.append(f'增强型校验失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }
        
    def post(self, request):
        """检测指定股票代码的CSV文件数据完整性和正确性，用于CSV异常值检测的第二步"""
        # 获取股票代码参数
        stock_code = request.data.get('stock_code')
        # 验证参数
        if not stock_code:
            return Response({
                'error': '股票代码不能为空',
                'pending_stocks': []
            }, status=status.HTTP_400_BAD_REQUEST)
        
        try:
            # 2. 获取股票基本信息
            stock_info = StockInfo.get_company_name_by_code(stock_code)
            if not stock_info:
                return Response({'error': f'Stock {stock_code} not found'}, status=status.HTTP_404_NOT_FOUND)
            
            stock_name = stock_info
            
            # 3. 构建CSV文件路径
            import os
            import pandas as pd
            csv_file_path = join_path('data', 'daily', f'{stock_code}.csv')
            
            # 检查CSV文件是否存在
            if not os.path.exists(csv_file_path):
                # 尝试使用绝对路径
                base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
                csv_file_path = join_path(base_dir, 'data', 'daily', f'{stock_code}.csv')
                
                if not os.path.exists(csv_file_path):
                    return Response({
                        'error': f'CSV file for stock {stock_code} not found in data/daily directory'
                    }, status=status.HTTP_404_NOT_FOUND)
            
            # 4. 读取CSV文件到DataFrame
            df = pd.read_csv(csv_file_path, 
                             keep_default_na=False,  # 禁用默认的 NaN 转换
                             na_values=[],           # 不将任何额外值视为 NaN
                            )
            
            # 5. 获取记录总数
            record_count = len(df)
            
            # 6. 执行四个方面的检测并返回结果（严格按照要求的格式）
            # 7. 执行增强型校验

            return Response({
                'stock_code': stock_code,
                'stock_name': stock_name,
                'total_records': record_count,
                'file_path': csv_file_path,
                'accuracy_check': self._check_data_accuracy_df(df),
                'logical_check': self._check_data_logical_df(df),
                'format_check': self._check_data_format_df(df),
                'suspension_check': self._check_suspension_days_df(df),
                'enhanced_check': self._enhanced_stock_data_checks(df),  # 添加增强型校验结果
                'timestamp': timezone.now().isoformat()
            })
            
        except Exception as e:
            return Response({
                'error': f'Error during CSV file check: {str(e)}'
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
    
    def _check_data_accuracy_df(self, df):
        """
        数据准确性检查（基于DataFrame）
        检查股票数据的准确性，包括价格范围合理性等
        """
        issues = []
        details = {}
        
        try:
            # 检查价格是否在合理范围内（例如0-10000元）
            price_columns = ['open', 'close', 'high', 'low']
            for col in price_columns:
                if col in df.columns:
                    # 检查价格是否为负数
                    neg_count = (df[col] < 0).sum()
                    if neg_count > 0:
                        issues.append(f'{col}列存在{neg_count}条负数记录')
                        details[f'{col}_negative_count'] = neg_count
                    
                    # 检查价格是否过高（超过10000元）
                    high_count = (df[col] > 10000).sum()
                    if high_count > 0:
                        issues.append(f'{col}列存在{high_count}条异常高价记录')
                        details[f'{col}_high_count'] = high_count
            
            # 检查成交量是否为负数
            if 'volume' in df.columns:
                neg_volume_count = (df['volume'] < 0).sum()
                if neg_volume_count > 0:
                    issues.append(f'存在{neg_volume_count}条成交量为负的记录')
                    details['negative_volume_count'] = neg_volume_count
            
        except Exception as e:
            issues.append(f'准确性检查失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }

    def _check_data_logical_df(self, df):
        """
        数据逻辑性检查（基于DataFrame）
        检查开盘价/收盘价是否在高低价范围内等逻辑关系
        """
        issues = []
        details = {}
        
        try:
            # 检查开盘价/收盘价是否在高低价范围内
            if all(col in df.columns for col in ['open', 'close', 'high', 'low']):
                invalid_price_range = ((df['open'] > df['high']) | 
                                      (df['open'] < df['low']) | 
                                      (df['close'] > df['high']) | 
                                      (df['close'] < df['low']))
                price_range_count = invalid_price_range.sum()
                if price_range_count > 0:
                    issues.append(f'存在{price_range_count}条价格范围异常记录')
                    details['price_range_count'] = price_range_count
            
            # 检查涨跌幅合理性（单日涨跌幅超过20%可能异常）
            if 'close' in df.columns and 'prev_close' in df.columns:
                # 计算涨跌幅并检查是否超过20%
                valid_prev_close = df['prev_close'] > 0
                pct_change = abs((df['close'] - df['prev_close']) / df['prev_close'])
                huge_fluctuation = (pct_change > 0.2) & valid_prev_close
                huge_fluctuation_count = huge_fluctuation.sum()
                if huge_fluctuation_count > 0:
                    issues.append(f'存在{huge_fluctuation_count}条涨跌幅异常记录')
                    details['huge_fluctuation_count'] = huge_fluctuation_count
            
        except Exception as e:
            issues.append(f'逻辑性检查失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }
    
    def _check_data_format_df(self, df):
        """
        数据格式标准化检查（基于DataFrame）
        检查数据字段的格式是否符合标准
        """
        issues = []
        details = {}
        
        try:
            # 检查必填字段是否有空值
            required_columns = ['date', 'open', 'close', 'high', 'low']
            for col in required_columns:
                if col in df.columns:
                    missing_count = df[col].isnull().sum()
                    if missing_count > 0:
                        issues.append(f'{col}列存在{missing_count}条空值记录')
                        details[f'{col}_missing_count'] = missing_count
            
            # 检查数据类型一致性
            numeric_columns = ['open', 'close', 'high', 'low', 'volume', 'amount']
            for col in numeric_columns:
                if col in df.columns:
                    # 检查是否可以转换为数字
                    try:
                        # 创建一个副本并进行转换测试
                        test_df = df.copy()
                        pd.to_numeric(test_df[col], errors='coerce')
                        non_numeric_count = test_df[col].isnull().sum()
                        if non_numeric_count > 0:
                            issues.append(f'{col}列存在{non_numeric_count}条非数字格式记录')
                            details[f'{col}_non_numeric_count'] = non_numeric_count
                    except Exception:
                        issues.append(f'{col}列数据类型转换失败')
            
            # 检查date列是否为日期格式
            if 'date' in df.columns:
                try:
                    pd.to_datetime(df['date'], errors='coerce')
                    invalid_date_count = df['date'].isnull().sum()
                    if invalid_date_count > 0:
                        issues.append(f'date列存在{invalid_date_count}条无效日期记录')
                        details['invalid_date_count'] = invalid_date_count
                except Exception:
                    issues.append('date列日期格式异常')
            
            # 移除adjust_type字段检查，因为数据库已不再有该字段
            
        except Exception as e:
            issues.append(f'格式检查失败: {str(e)}')
        
        return {
            "status": "pass" if len(issues) == 0 else "fail",
            "issues": issues,
            "details": details
        }
    
    def _check_suspension_days_df(self, df):
        """
        停牌日检测（基于DataFrame）
        识别股票可能的停牌日期
        """
        issues = []
        details = {
            "suspension_days": [],
            "suspicious_days": []
        }
        
        try:
            from datetime import timedelta
            
            # 检查是否有足够的数据进行分析
            if len(df) < 2:
                issues.append('数据量不足，无法进行停牌日检测')
                return {
                    "status": "warn",
                    "issues": issues,
                    "details": details
                }
            
            # 确保date是datetime类型
            if 'date' in df.columns:
                df_copy = df.copy()
                df_copy['date'] = pd.to_datetime(df_copy['date'])
                
                # 获取日期范围
                start_date = df_copy['date'].min().date()
                end_date = df_copy['date'].max().date()
                
                # 获取数据中的交易日期列表
                trading_days = set(df_copy['date'].dt.date.tolist())
                
                # 检测可能的停牌日
                current_date = start_date
                while current_date <= end_date:
                    # 检查是否为工作日（周一到周五）
                    if current_date.weekday() < 5:
                        # 如果是工作日但不在交易日期列表中，且前后都有交易日，则可能是停牌日
                        if current_date not in trading_days:
                            # 检查前后是否有交易日
                            has_prev = any(d < current_date for d in trading_days)
                            has_next = any(d > current_date for d in trading_days)
                            
                            if has_prev and has_next:
                                date_str = current_date.strftime('%Y-%m-%d')
                                details["suspension_days"].append(date_str)
                    
                    current_date += timedelta(days=1)
                
                # 检测可疑数据（成交量为0但有价格数据）
                if all(col in df.columns for col in ['volume', 'date']):
                    zero_volume_rows = df[df['volume'] == 0]
                    for _, row in zero_volume_rows.iterrows():
                        details["suspicious_days"].append({
                            "date": str(row['date']).split()[0],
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
