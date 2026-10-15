"""恢复/装载接口（CSV 合并 -> 打包 all.csv -> 导入 ClickHouse）。

路由：``/api/restore/...``（见 stocks/urls.py）。装载链路的状态保存在进程
内 ``_merge_jobs``（重启即丢失），同一时刻只允许一个装载任务在跑。
"""

from django.http import JsonResponse
from rest_framework.views import APIView
import os
import json
import csv
import threading
import uuid
from datetime import datetime
import logging
from django.conf import settings

# 导入全局路径处理工具
from stocks.utils import normalize_path, join_path, safe_join

# 恢复用 CSV 的行规范化工具已抽到独立模块；此处转出以保持既有导入路径可用。
from views.restore_rows import (
    _get_restore_schema,
    _get_restore_columns,
    _normalize_daily_row,
    _resolve_restore_dir,
    _rewrite_csv_with_header,
    _should_include_restore_csv,
)

# CSV -> ClickHouse 的导入逻辑同样已抽离。
from views.restore_import import (
    import_csv_to_database,
    import_csv_to_database_partitioned,
)

# 配置日志记录器
logger = logging.getLogger(__name__)

# 批量合并任务只保存在当前进程内，避免网页请求长时间占用连接。
_merge_jobs = {}
_merge_jobs_lock = threading.RLock()
_active_merge_job_id = None

# 进程内任务表保留上限：超出后清理最旧的已完成任务，避免长期运行内存无限增长。
MAX_MERGE_JOBS = 50

# 从FileConfig类读取配置

# 获取股票代码文件列表API - 类视图实现
class GetRestoreStockFiles(APIView):
    """
    遍历指定路径下的文件，返回股票代码列表
    URL: /api/restore/get_stock_files/
    方法: POST
    请求体: {"path": "data/daily"}
    """
    def post(self, request):
        try:
            # 解析请求体
            data = json.loads(request.body)
            path = data.get('path')
            
            if not path:
                return JsonResponse({
                    'success': False,
                    'message': '请提供文件路径'
                }, status=400)
            
            # 构建完整路径
            base_dir = getattr(settings, 'BASE_DIR', os.getcwd())
            allowed_base = join_path(base_dir, 'data')
            
            # 规范化路径
            if normalize_path(path).startswith('data/'):
                full_path = join_path(base_dir, path)
            else:
                full_path = join_path(allowed_base, path)
            
            # 安全检查
            full_path = safe_join(allowed_base, full_path.replace(allowed_base, '').lstrip('/'))
            
            # 检查路径是否存在
            if not os.path.exists(full_path):
                return JsonResponse({
                    'success': False,
                    'message': f'路径不存在: {path}'
                }, status=404)
            
            # 检查路径是否是目录
            if not os.path.isdir(full_path):
                return JsonResponse({
                    'success': False,
                    'message': f'提供的路径不是目录: {path}'
                }, status=400)
            
            # 获取股票代码列表
            stock_codes = []
            
            for filename in os.listdir(full_path):
                code = os.path.splitext(filename)[0]
                
                # 简单验证：股票代码通常是6位数字
                if (code.isdigit() and len(code) == 6) or (code.endswith('.SI') and code[:-3].isdigit() and len(code[:-3]) == 6):
                    stock_codes.append(code)
            
            logger.info(f"在路径 {path} 下找到 {len(stock_codes)} 个股票代码文件")
            
            return JsonResponse({
                'success': True,
                'message': f'成功获取 {len(stock_codes)} 个股票代码',
                'stock_codes': stock_codes,
                'total_count': len(stock_codes)
            })
            
        except json.JSONDecodeError:
            return JsonResponse({
                'success': False,
                'message': '无效的JSON请求体'
            }, status=400)
        except Exception:
            logger.exception("获取股票文件列表时发生异常")
            return JsonResponse({
                'success': False,
                'message': '获取股票代码失败'
            }, status=500)




def _merge_stock_csvs_to_all(full_path, table_name='stock_daily', output_filename='all.csv'):
    """将目录下全部股票 CSV 合并成一个 all.csv。"""
    csv_files = []
    for filename in sorted(os.listdir(full_path)):
        if _should_include_restore_csv(filename, table_name):
            csv_files.append(filename)

    if not csv_files:
        raise ValueError(f'目录下未找到可用于 {table_name} 全量恢复的 CSV 文件')

    output_path = join_path(full_path, output_filename)
    total_rows = 0
    header = None
    normalized_file_count = 0

    if table_name in ('stock_daily', 'stock_daily_all'):
        # 列清单与 _get_restore_schema 同源，避免两处硬编码各自漂移
        target_header = _get_restore_columns(table_name)
    else:
        target_header = None

    with open(output_path, 'w', encoding='utf-8', newline='') as outfile:
        writer = csv.writer(outfile)
        for filename in csv_files:
            csv_path = join_path(full_path, filename)
            with open(csv_path, 'r', encoding='utf-8-sig', newline='') as infile:
                if target_header:
                    reader = csv.DictReader(infile)
                    file_header = reader.fieldnames
                else:
                    reader = csv.reader(infile)
                    file_header = next(reader, None)

                if not file_header:
                    logger.warning("跳过空CSV文件: %s", csv_path)
                    continue

                if table_name in ('stock_daily', 'stock_daily_all'):
                    if header is None:
                        header = target_header
                        writer.writerow(header)
                    if list(file_header) != target_header:
                        normalized_file_count += 1

                    for row_dict in reader:
                        if not row_dict or not any(str(cell).strip() for cell in row_dict.values()):
                            continue
                        normalized_row = _normalize_daily_row(row_dict, filename)
                        writer.writerow([normalized_row[column] for column in target_header])
                        total_rows += 1
                else:
                    if header is None:
                        header = file_header
                        writer.writerow(header)
                    elif file_header != header:
                        raise ValueError(f'文件表头不一致，无法全量恢复: {filename}')

                    for row in reader:
                        if not row or not any(str(cell).strip() for cell in row):
                            continue
                        writer.writerow(row)
                        total_rows += 1

    if header is None:
        raise ValueError('目录中的CSV文件均为空，无法生成 all.csv')

    return output_path, len(csv_files), total_rows, normalized_file_count


def _remove_merged_temp(path):
    """导入成功后删除合并出的临时 all.csv；失败时保留，便于排查。"""
    if not path:
        return
    try:
        if os.path.exists(path):
            os.remove(path)
            logger.info("[装载] 已删除临时文件 %s", path)
    except OSError:
        logger.warning("[装载] 删除临时文件失败 %s", path, exc_info=True)


# 处理单个股票代码API - 类视图实现
class RestoreStockData(APIView):
    """
    处理单个股票代码的API
    URL: /api/restore/process
    方法: POST
    请求体: {"code": "000001", "path": "data/daily","table_name":"stock_daily"}
    """
    def post(self, request):
        try:
            data = json.loads(request.body)
            stock_code = data.get('code')
            stock_path = data.get('path')
            table_name = data.get('table_name')
            
            if not table_name:
                return JsonResponse({
                    'success': False,
                    'message': '缺少表名参数'
                }, status=400)

            if table_name not in LOADABLE_TABLES:
                return JsonResponse({
                    'success': False,
                    'message': f'不支持的表名: {table_name}'
                }, status=400)

            if not stock_code or not stock_code.isdigit() or len(stock_code) != 6:
                return JsonResponse({
                    'success': False,
                    'message': '无效的股票代码格式'
                }, status=400)
            
            if not stock_path:
                return JsonResponse({
                    'success': False,
                    'message': '缺少路径参数'
                }, status=400)
            
            logger.info(f"接收到股票代码 {stock_code} 的处理请求，路径: {stock_path}，表名: {table_name}")
            
            full_path = _resolve_restore_dir(stock_path)
            
            csv_file_path = join_path(full_path, f"{stock_code}.csv")
            
            if not os.path.exists(csv_file_path):
                return JsonResponse({
                    'success': False,
                    'message': f'文件不存在: {csv_file_path}'
                }, status=404)
            
            stock_schema, timestamp_col = _get_restore_schema(table_name)

            # 单文件导入通道按列位置解析、只跳过首行：列数或顺序与 schema 不符会
            # 直接解析失败。存量 daily CSV 可能仍带已废弃的 outstanding_share 列，
            # 故日线表先按目标表头规范化重写一份临时文件（与全量合并链路同一口径，
            # 多余列被丢弃、缺失列补空），导入后再删除；其余表沿用原始文件。
            import_path = csv_file_path
            temp_path = None
            if table_name in ('stock_daily', 'stock_daily_all'):
                temp_path = _rewrite_csv_with_header(
                    csv_file_path,
                    _get_restore_columns(table_name),
                    _normalize_daily_row,
                    'restore_single_',
                )
                import_path = temp_path

            try:
                success, message, data = import_csv_to_database(
                    csv_file_path=import_path,
                    table_name=table_name,
                    schema=stock_schema,
                    timestamp_col=timestamp_col,
                    partition_by="DAY",
                    delimiter=",",
                    force_header=True,
                    atomic=True
                )
            finally:
                if temp_path:
                    try:
                        os.remove(temp_path)
                    except OSError:
                        logger.warning("删除临时规范化CSV失败: %s", temp_path)
            
            if success:
                logger.info(f"股票 {stock_code} 导入成功")
                return JsonResponse({
                    'success': True,
                    'message': f'股票代码 {stock_code} 导入成功',
                    'stock_code': stock_code,
                    'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    'import_result': data
                })
            else:
                logger.error(f"股票 {stock_code} 导入失败: {message}")
                return JsonResponse({
                    'success': False,
                    'message': message
                }, status=500)
                
        except json.JSONDecodeError:
            return JsonResponse({
                'success': False,
                'message': '无效的JSON请求体'
            }, status=400)
        except Exception:
            logger.exception("处理股票代码时发生异常")
            return JsonResponse({
                'success': False,
                'message': '处理失败'
            }, status=500)


class RestoreStockAllData(APIView):
    """
    全量恢复股票数据：先合并目录下的股票CSV为 all.csv，再一次性导入数据库。
    URL: /api/restore/process_all/
    方法: POST
    请求体: {"path": "data/daily","table_name":"stock_daily"}
    """
    def post(self, request):
        try:
            data = json.loads(request.body)
            stock_path = data.get('path')
            table_name = data.get('table_name')

            if not table_name:
                return JsonResponse({
                    'success': False,
                    'message': '缺少表名参数'
                }, status=400)

            if table_name not in LOADABLE_TABLES:
                return JsonResponse({
                    'success': False,
                    'message': f'不支持的表名: {table_name}'
                }, status=400)

            full_path = _resolve_restore_dir(stock_path)
            if not os.path.exists(full_path) or not os.path.isdir(full_path):
                return JsonResponse({
                    'success': False,
                    'message': f'提供的路径不是目录: {stock_path}'
                }, status=400)

            logger.info("开始全量恢复股票数据，路径: %s，表名: %s", stock_path, table_name)
            merged_csv_path, merged_file_count, merged_row_count, normalized_file_count = _merge_stock_csvs_to_all(full_path, table_name=table_name)
            stock_schema, timestamp_col = _get_restore_schema(table_name)

            if table_name == 'fq_factor':
                success, message, import_data = import_csv_to_database_partitioned(
                    csv_file_path=merged_csv_path,
                    table_name=table_name,
                    schema=stock_schema,
                    timestamp_col=timestamp_col,
                    partition_column='code',
                    batch_partition_limit=500
                )
            else:
                success, message, import_data = import_csv_to_database(
                    csv_file_path=merged_csv_path,
                    table_name=table_name,
                    schema=stock_schema,
                    timestamp_col=timestamp_col,
                    partition_by="DAY",
                    delimiter=",",
                    force_header=True,
                    atomic=True
                )

            if not success:
                logger.error("全量恢复导入失败: %s", message)
                return JsonResponse({
                    'success': False,
                    'message': message,
                    'merged_file': os.path.basename(merged_csv_path),
                    'merged_file_count': merged_file_count,
                    'merged_row_count': merged_row_count,
                    'normalized_file_count': normalized_file_count
                }, status=500)

            logger.info("全量恢复成功，合并文件: %s，文件数: %s，数据行数: %s", merged_csv_path, merged_file_count, merged_row_count)
            _remove_merged_temp(merged_csv_path)
            return JsonResponse({
                'success': True,
                'message': f'全量恢复成功，已合并 {merged_file_count} 个文件并导入 {table_name}',
                'merged_file': os.path.basename(merged_csv_path),
                'merged_file_count': merged_file_count,
                'merged_row_count': merged_row_count,
                'normalized_file_count': normalized_file_count,
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'import_result': import_data
            })

        except ValueError as e:
            logger.error("全量恢复参数或数据校验失败: %s", str(e))
            return JsonResponse({
                'success': False,
                'message': str(e)
            }, status=400)
        except json.JSONDecodeError:
            return JsonResponse({
                'success': False,
                'message': '无效的JSON请求体'
            }, status=400)
        except Exception:
            logger.exception("全量恢复股票数据时发生异常")
            return JsonResponse({
                'success': False,
                'message': '处理失败'
            }, status=500)


class MergeStockItem(APIView):
    """
    合并单个股票代码的CSV文件，从追加目录合并到主目录
    URL: /api/restore/mergeItem/
    方法: POST
    请求体: {
        "main_path": "data/daily",
        "append_path": "data/daily_append",
        "stock_code": "000001"
    }
    """
    def post(self, request):
        try:
            data = json.loads(request.body)
            main_path = data.get('main_path')
            append_path = data.get('append_path')
            stock_code = data.get('stock_code')
            
            if not all([main_path, append_path, stock_code]):
                return JsonResponse({
                    'success': False,
                    'message': '请提供完整的参数：main_path, append_path, stock_code'
                }, status=400)
            
            if not stock_code.isdigit() or len(stock_code) != 6:
                return JsonResponse({
                    'success': False,
                    'message': '股票代码必须是6位数字'
                }, status=400)
            
            try:
                # 复用 _resolve_merge_directory：与合并链路其余入口同一套目录校验，
                # 不再内联一份等价实现
                main_full_path = _resolve_merge_directory(main_path)
                append_full_path = _resolve_merge_directory(append_path)
            except ValueError as e:
                return JsonResponse({
                    'success': False,
                    'message': str(e)
                }, status=400)
            
            main_csv_path = join_path(main_full_path, f"{stock_code}.csv")
            append_csv_path = join_path(append_full_path, f"{stock_code}.csv")
            
            if not os.path.exists(append_csv_path):
                return JsonResponse({
                    'success': False,
                    'message': f'追加目录中未找到股票{stock_code}的CSV文件'
                }, status=404)
            
            main_data = []
            main_file_exists = os.path.exists(main_csv_path)
            
            if main_file_exists:
                try:
                    # utf-8-sig：save_to_csv 落盘带 BOM，按 utf-8 读会让首行残留 ﻿，
                    # 与追加文件比对表头时误报不一致
                    with open(main_csv_path, 'r', encoding='utf-8-sig') as f:
                        main_data = f.readlines()
                except Exception:
                    logger.exception("读取主目录CSV文件失败")
                    return JsonResponse({
                        'success': False,
                        'message': '读取主目录CSV文件失败'
                    }, status=500)

            append_data = []
            try:
                with open(append_csv_path, 'r', encoding='utf-8-sig') as f:
                    append_data = f.readlines()
            except Exception:
                logger.exception("读取追加目录CSV文件失败")
                return JsonResponse({
                    'success': False,
                    'message': '读取追加目录CSV文件失败'
                }, status=500)
            
            if len(main_data) == 0:
                merged_data = append_data.copy()
                new_lines_count = len(append_data) - 1 if len(append_data) > 1 else 0
            else:
                if len(append_data) > 0:
                    if main_data[0].strip() != append_data[0].strip():
                        logger.warning(f"股票{stock_code}的两个CSV文件表头不一致")
                
                merged_data = main_data.copy()
                
                if len(append_data) > 1:
                    main_data_set = set(main_data[1:]) if len(main_data) > 1 else set()
                    new_lines_count = 0
                    for line in append_data[1:]:
                        if line not in main_data_set:
                            merged_data.append(line)
                            new_lines_count += 1
                else:
                    new_lines_count = 0
            
            if len(merged_data) > 1:
                header = merged_data[0]
                data_lines = merged_data[1:]
                
                header_parts = header.strip().split(',')
                date_idx = -1
                for i, col in enumerate(header_parts):
                    if 'date' in col.lower():
                        date_idx = i
                
                if date_idx >= 0:
                    def sort_key(line):
                        parts = line.strip().split(',')
                        if len(parts) > date_idx:
                            date_key = parts[date_idx] if date_idx < len(parts) else ''
                            return (date_key,)
                        return ('',)
                    
                    data_lines.sort(key=sort_key)
                    merged_data = [header] + data_lines
            
            try:
                backup_created = False
                if main_file_exists:
                    backup_path = join_path(main_full_path, f"{stock_code}_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
                    with open(backup_path, 'w', encoding='utf-8') as f:
                        f.writelines(main_data)
                    backup_created = True
                
                with open(main_csv_path, 'w', encoding='utf-8') as f:
                    f.writelines(merged_data)
                
                if backup_created:
                    try:
                        if os.path.exists(backup_path):
                            os.remove(backup_path)
                            backup_created = False
                    except Exception as e:
                        logger.warning(f"删除备份文件失败: {str(e)}")
            except Exception:
                logger.exception("保存合并后的CSV文件失败")
                return JsonResponse({
                    'success': False,
                    'message': '保存合并后的CSV文件失败'
                }, status=500)
            
            if main_file_exists:
                logger.info(f"成功合并股票{stock_code}的数据：主目录({len(main_data)}行) + 追加目录({len(append_data)-1}行) - 重复行 = 合并后({len(merged_data)}行)，新增{new_lines_count}行")
            else:
                logger.info(f"成功创建股票{stock_code}的CSV文件：从追加目录复制{len(append_data)}行数据")
            
            response_message = f'股票{stock_code}数据合并成功，过滤了{(len(append_data)-1)-new_lines_count}行重复数据' if main_file_exists else f'股票{stock_code}数据文件创建成功，从追加目录复制了所有数据'
            
            return JsonResponse({
                'success': True,
                'message': response_message,
                'stock_code': stock_code,
                'main_file_lines': len(main_data),
                'append_file_lines': len(append_data),
                'merged_file_lines': len(merged_data),
                'new_lines_added': new_lines_count,
                'duplicate_lines_filtered': (len(append_data)-1)-new_lines_count if len(append_data) > 1 else 0,
                'backup_created': backup_created,
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            })
        
        except json.JSONDecodeError:
            return JsonResponse({
                'success': False,
                'message': '无效的JSON请求体'
            }, status=400)
        except ValueError as e:
            logger.error(f"参数验证错误: {str(e)}")
            return JsonResponse({
                'success': False,
                'message': str(e)
            }, status=400)
        except Exception:
            logger.exception(f"处理股票{stock_code}数据时发生异常")
            return JsonResponse({
                'success': False,
                'message': '处理失败'
            }, status=500)


def _resolve_merge_directory(path):
    """把路径解析为绝对路径并限制在 BASE_DIR 之下；绝对路径或非法目录抛 ValueError。"""
    if not path or path.startswith('/') or path.startswith('\\'):
        raise ValueError(f'不允许使用绝对路径: {path}')

    allowed_base = str(settings.BASE_DIR)
    normalized_path = normalize_path(path)
    full_path = join_path(allowed_base, normalized_path)
    full_path = safe_join(allowed_base, full_path.replace(allowed_base, '').lstrip('/'))
    if not os.path.exists(full_path) or not os.path.isdir(full_path):
        raise ValueError(f'无效的路径: {path}')
    return full_path


def _get_merge_codes(append_path):
    """列出追加目录里待合并的六位股票代码。"""
    append_full_path = _resolve_merge_directory(append_path)
    codes = []
    for filename in os.listdir(append_full_path):
        code = os.path.splitext(filename)[0]
        if code.isdigit() and len(code) == 6:
            codes.append(code)
    return sorted(codes)






class MergeStockMergeStatus(APIView):
    """GET /api/restore/pipeline/status —— 查询后台装载任务的进度（?job_id=）。"""
    def get(self, request):
        job_id = request.GET.get('job_id')
        if not job_id:
            return JsonResponse({'success': False, 'message': '缺少job_id参数'}, status=400)
        with _merge_jobs_lock:
            job = _merge_jobs.get(job_id)
            if not job:
                return JsonResponse({'success': False, 'message': '任务不存在或服务已重启'}, status=404)
            return JsonResponse({'success': True, 'job': dict(job)})


def _run_daily_load_pipeline(job_id, main_path, append_path, table_name):
    """后台执行「合并追加目录 -> 生成 all.csv -> 导入 ClickHouse」全链路。

    现状是三步各自的手工接口：先 mergeItem 合并 daily_append 到 daily，
    再 process_all 生成 all.csv，最后才导入。增量数据会一直堆在 append 目录，
    且大文件导入只有手工触发才会发生。这里把它们串成一个可轮询的后台任务。
    """
    def _update(**fields):
        with _merge_jobs_lock:
            job = _merge_jobs.get(job_id)
            if job:
                job.update(fields)

    def _stage(name, **fields):
        logger.info("[日线装载] job=%s stage=%s", job_id, name)
        _update(stage=name, **fields)

    try:
        merged_rows = 0

        # 阶段1：把 daily_append 的新增行合并进 data/daily
        # 复权因子等按 code 整体覆盖写出的数据集没有 append 目录，调用方会把
        # main_path 和 append_path 指向同一目录；此时合并是自比自、恒为 0 新增行，
        # 直接跳过，避免对几千个文件做无意义的读-比对-回写。
        same_dir = os.path.realpath(_resolve_merge_directory(main_path)) == \
            os.path.realpath(_resolve_merge_directory(append_path))
        if same_dir:
            logger.info("[日线装载] job=%s 主目录与追加目录相同，跳过合并阶段", job_id)
            _stage('merging', percent=60, skipped_merge=True)
        else:
            _stage('merging', percent=5)
            # 日线与其他股票数据集都按六位股票代码逐文件合并。
            merge_view, code_param, code_label = MergeStockItem, 'stock_code', '股票'
            merge_codes = _get_merge_codes(append_path)
            total = len(merge_codes)
            failed = []
            for index, merge_code in enumerate(merge_codes):
                try:
                    request = type('MergeRequest', (), {
                        'body': json.dumps({
                            'main_path': main_path,
                            'append_path': append_path,
                            code_param: merge_code
                        }).encode('utf-8')
                    })()
                    response = merge_view().post(request)
                    result = json.loads(response.content.decode('utf-8'))
                    if response.status_code < 400 and result.get('success') is True:
                        merged_rows += int(result.get('new_lines_added') or 0)
                    else:
                        failed.append({'stock_code': merge_code, 'message': result.get('message', '未知错误')})
                except Exception as exc:
                    logger.exception("[日线装载] 合并%s%s失败", code_label, merge_code)
                    failed.append({'stock_code': merge_code, 'message': '合并失败'})

                with _merge_jobs_lock:
                    job = _merge_jobs.get(job_id)
                    if not job:
                        return
                    job['completed'] = index + 1
                    job['current_code'] = merge_code
                    # 合并阶段占前 60%
                    job['percent'] = round((index + 1) * 60 / total, 2) if total else 60

            _update(
                success_count=total - len(failed),
                failed_count=len(failed),
                failed_codes=failed,
                total_new_lines=merged_rows,
                current_code=None,
            )

        # 阶段2：把 data/daily 全量合并成 all.csv
        _stage('packing', percent=65)
        main_full_path = _resolve_merge_directory(main_path)
        merged_csv_path, file_count, row_count, _ = _merge_stock_csvs_to_all(
            main_full_path, table_name=table_name
        )
        _update(merged_file=os.path.basename(merged_csv_path), merged_file_count=file_count,
                merged_row_count=row_count)

        # 阶段3：一次性导入 ClickHouse（单文件批量写入，避免大量小 part）
        _stage('importing', percent=80)
        stock_schema, timestamp_col = _get_restore_schema(table_name)
        if table_name == 'fq_factor':
            success, message, _import_data = import_csv_to_database_partitioned(
                csv_file_path=merged_csv_path,
                table_name=table_name,
                schema=stock_schema,
                timestamp_col=timestamp_col,
                partition_column='code',
                batch_partition_limit=500,
            )
        else:
            success, message, _import_data = import_csv_to_database(
                csv_file_path=merged_csv_path,
                table_name=table_name,
                schema=stock_schema,
                timestamp_col=timestamp_col,
                partition_by="DAY",
                delimiter=",",
                force_header=True,
                atomic=True,
            )

        if not success:
            logger.error("[日线装载] 导入失败 job=%s: %s", job_id, message)
            _update(status='failed', error=message, percent=100,
                    ended_at=datetime.now().isoformat(timespec='seconds'))
            return

        _remove_merged_temp(merged_csv_path)
        _update(status='completed', percent=100, import_message=message,
                ended_at=datetime.now().isoformat(timespec='seconds'))
        logger.info("[日线装载] 完成 job=%s 合并%d行 导入%s", job_id, merged_rows, table_name)
    except Exception as exc:
        logger.exception("[日线装载] 执行异常 job=%s", job_id)
        _update(status='failed', error='装载执行失败', percent=100,
                ended_at=datetime.now().isoformat(timespec='seconds'))


# 允许通过装载链路写入的表。新增表必须同时具备 _get_restore_schema 映射，
# 否则导入阶段会因缺少列定义而失败。
# 注：sw_index 于 2026-10-07 重新纳入——表已重建为 14 列（akshare 源），本地按
# 指数落盘（sw_index_download/<code>.csv 完整 + sw_index_append/<code>.csv 增量），
# 申万代码为 6 位数字，可直接复用 MergeStockItem 合并、_merge_stock_csvs_to_all 打包。
LOADABLE_TABLES = (
    'stock_daily', 'stock_daily_all', 'fq_factor',
    'stock_fin', 'stock_index', 'sw_index',
)


class PipelineBusy(RuntimeError):
    """已有装载任务在排队或运行。"""


def _prune_merge_jobs_locked():
    """在持锁状态下清理最旧的已完成任务，把 _merge_jobs 控制在 MAX_MERGE_JOBS 内。

    dict 按插入顺序迭代，因此从头删即最旧优先。排队/运行中的任务与当前 active
    任务一律保留，否则后台线程的进度更新会写丢。
    """
    if len(_merge_jobs) <= MAX_MERGE_JOBS:
        return
    for job_id in list(_merge_jobs.keys()):
        if len(_merge_jobs) <= MAX_MERGE_JOBS:
            break
        if job_id == _active_merge_job_id:
            continue
        if _merge_jobs[job_id].get('status') in ('queued', 'running'):
            continue
        _merge_jobs.pop(job_id, None)


def _register_load_job(main_path, append_path, table_name):
    """校验参数并登记一个装载任务，返回 job 字典（不启动执行）。

    已有任务在跑时抛 PipelineBusy，避免两批导入互相争用连接与临时文件。
    """
    global _active_merge_job_id

    if table_name not in LOADABLE_TABLES:
        raise ValueError(f'不支持的表名: {table_name}')

    _resolve_merge_directory(main_path)
    _resolve_merge_directory(append_path)

    with _merge_jobs_lock:
        if _active_merge_job_id:
            active_job = _merge_jobs.get(_active_merge_job_id)
            if active_job and active_job['status'] in ('queued', 'running'):
                raise PipelineBusy('已有装载任务正在执行')
            _active_merge_job_id = None

        job_id = uuid.uuid4().hex
        job = {
            'job_id': job_id,
            'status': 'queued',
            'stage': 'queued',
            'total': 0,
            'completed': 0,
            'success_count': 0,
            'failed_count': 0,
            'percent': 0,
            'current_code': None,
            'total_new_lines': 0,
            'total_duplicate_lines': 0,
            'failed_codes': [],
            'started_at': datetime.now().isoformat(timespec='seconds'),
            'ended_at': None,
            'main_path': main_path,
            'append_path': append_path,
            'table_name': table_name,
        }
        _merge_jobs[job_id] = job
        _active_merge_job_id = job_id
        _prune_merge_jobs_locked()
    return job


def start_load_pipeline(main_path, append_path, table_name):
    """启动「合并 -> 打包 -> 导入」后台任务，返回 job 字典。

    下载类接口在抓取完成后调用本函数，把数据真正写进 ClickHouse；
    HTTP 接口 RunDailyLoadPipeline 也复用它。已有任务在跑时抛 PipelineBusy。
    """
    job = _register_load_job(main_path, append_path, table_name)

    threading.Thread(
        target=_run_daily_load_pipeline,
        args=(job['job_id'], main_path, append_path, table_name),
        daemon=True,
        name=f'daily-load-{job["job_id"][:8]}'
    ).start()

    return job


def run_load_pipeline_sync(main_path, append_path, table_name):
    """同步跑完「合并 -> 打包 -> 导入」链路，返回完成后的 job 字典。

    供采集器（如申万 akshare）等后台任务调用：它需要在本线程内拿到装载结果，
    再决定是否清理增量目录。已有任务在跑时抛 PipelineBusy。
    """
    job = _register_load_job(main_path, append_path, table_name)
    _run_daily_load_pipeline(job['job_id'], main_path, append_path, table_name)
    with _merge_jobs_lock:
        return dict(_merge_jobs.get(job['job_id'], job))



def trigger_load_after_download(response_data, main_path, append_path, table_name):
    """下载类接口的收尾：把刚写出的 CSV 送进装载链路。

    复权因子、财务数据、指数成份原先只写 CSV 就返回，必须人工再去点一次
    装载才会进 ClickHouse，链路是断的。这里在抓取完成后自动接上，并把
    job_id 回填到响应里，前端可据此轮询进度。

    装载失败不应让整个下载请求变成失败——数据已经在 CSV 里，可以稍后手工
    重试，因此这里只记录状态，不改动 success 字段。
    """
    try:
        job = start_load_pipeline(main_path, append_path, table_name)
        response_data['load_job_id'] = job['job_id']
        response_data['load_table'] = table_name
        response_data['load_message'] = f'已自动启动装载（{table_name}）'
    except PipelineBusy:
        response_data['load_message'] = '已有装载任务在执行，本次未自动装载，请稍后重试'
    except Exception:
        logger.exception("自动装载启动失败 table=%s", table_name)
        response_data['load_message'] = '自动装载启动失败'
    return response_data


class RunDailyLoadPipeline(APIView):
    """启动「合并 -> 打包 -> 导入」全链路后台任务。

    URL: /api/restore/run_pipeline/
    方法: POST
    请求体: {"main_path": "data/daily", "append_path": "data/daily_append",
             "table_name": "stock_daily"}
    """
    def post(self, request):
        try:
            data = json.loads(request.body)
            main_path = data.get('main_path') or 'data/daily'
            append_path = data.get('append_path') or 'data/daily_append'
            table_name = data.get('table_name') or 'stock_daily'

            job = start_load_pipeline(main_path, append_path, table_name)
            return JsonResponse({
                'success': True,
                'message': f'已启动装载链路（{table_name}）',
                'job': job
            }, status=202)
        except PipelineBusy:
            with _merge_jobs_lock:
                active_job = _merge_jobs.get(_active_merge_job_id)
            return JsonResponse({'success': True, 'message': '已有装载任务正在执行',
                                 'job': active_job}, status=202)
        except json.JSONDecodeError:
            return JsonResponse({'success': False, 'message': '无效的JSON请求体'}, status=400)
        except ValueError as exc:
            return JsonResponse({'success': False, 'message': str(exc)}, status=400)
        except Exception:
            logger.exception("启动装载任务时发生异常")
            return JsonResponse({'success': False, 'message': '处理失败'}, status=500)
