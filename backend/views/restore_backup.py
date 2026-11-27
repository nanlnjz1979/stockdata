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
from django.utils import timezone

from views.manual_job import ManualJobView

# 导入全局路径处理工具
from stocks.utils import normalize_path, join_path, safe_join

# 恢复用 CSV 的行规范化工具已抽到独立模块；此处转出以保持既有导入路径可用。
from views.restore_rows import (
    STOCK_CODE_TABLES,
    _get_restore_schema,
    _get_restore_columns,
    _get_restore_required_columns,
    _normalize_daily_row,
    _project_row,
    _resolve_restore_dir,
    _rewrite_csv_with_header,
    _should_include_restore_csv,
)
from stocks.security_codes import is_a_share_code

# CSV -> ClickHouse 的导入逻辑同样已抽离。
from views.restore_import import (
    import_csv_to_database,
    import_csv_to_database_partitioned,
)
from stocks.archive_service import (
    clear_snapshotted_pending,
    commit_merged_files,
    prepare_archive_dataset,
)
from stocks.csv_archive import DATASET_REGISTRY, snapshot_pending_directory
from stocks.csv_archive_clickhouse import load_delta_dataset, load_shadow_dataset

# 配置日志记录器
logger = logging.getLogger(__name__)

# 批量合并任务只保存在当前进程内，避免网页请求长时间占用连接。
_merge_jobs = {}
_merge_jobs_lock = threading.RLock()
_active_merge_job_id = None
# 排队等待装载的 job_id（FIFO）。装载单并发，但请求不能丢：见 _register_load_job
_load_queue = []
# 一批连续装载中至少有一个成功时，队列排空后自动发布一次。失败批次不能发布。
_load_batch_succeeded = False
_auto_publish_lock = threading.Lock()
_auto_publish_running = False
_auto_publish_rerun_requested = False

# 进程内任务表保留上限：超出后清理最旧的已完成任务，避免长期运行内存无限增长。
MAX_MERGE_JOBS = 50
# 待执行装载任务上限。队列满时拒绝新请求并保留 CSV，避免排队对象无限增长。
MAX_PENDING_LOAD_JOBS = int(getattr(
    settings, 'STOCKDATA_MAX_PENDING_LOAD_JOBS', 32,
))
LOAD_MODE_DELTA = 'merge_load_delta'
LOAD_MODE_FULL = 'merge_load_full'
LOAD_MODES = (LOAD_MODE_DELTA, LOAD_MODE_FULL)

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
    """将目录下全部股票 CSV 合并成一个 all.csv。

    合并统一走「按 schema 投影」：列顺序以 `_get_restore_schema` 为唯一真值，
    多余的列（如从 ClickHouse 导出时带出的 `_version`）丢弃，缺失的列补空。
    这样不管 CSV 来自 akshare 抓取、数据库导出还是手工整理，产出的 all.csv 都与
    INSERT 的列清单严格对齐。
    """
    csv_files = []
    for filename in sorted(os.listdir(full_path)):
        if _should_include_restore_csv(filename, table_name):
            csv_files.append(filename)

    if not csv_files:
        raise ValueError(f'目录下未找到可用于 {table_name} 全量恢复的 CSV 文件')

    output_path = join_path(full_path, output_filename)
    total_rows = 0
    normalized_file_count = 0

    # 所有可装载表都按 schema 投影，而不是只对日线做：
    # 财务/复权/申万的 CSV 来源不止一处，从 ClickHouse 导出的那份会多带 _version，
    # 83 列对 82 列 schema 就会被按位置解析的 INSERT 整份拒掉（报 Cannot parse input）。
    target_header = _get_restore_columns(table_name)
    required_columns = _get_restore_required_columns(table_name)
    # 日线另有一套字段映射：存量 CSV 可能用「股票代码」列名、还可能带已废弃的
    # outstanding_share，这些由 _normalize_daily_row 负责，其余表走通用投影。
    normalize_daily = table_name in ('stock_daily', 'stock_daily_all')
    writer_header_written = False

    with open(output_path, 'w', encoding='utf-8', newline='') as outfile:
        writer = csv.writer(outfile)
        for filename in csv_files:
            csv_path = join_path(full_path, filename)
            with open(csv_path, 'r', encoding='utf-8-sig', newline='') as infile:
                reader = csv.DictReader(infile)
                file_header = reader.fieldnames

                if not file_header:
                    logger.warning("跳过空CSV文件: %s", csv_path)
                    continue

                if not writer_header_written:
                    writer.writerow(target_header)
                    writer_header_written = True
                if list(file_header) != target_header:
                    normalized_file_count += 1

                for row_dict in reader:
                    if not row_dict or not any(str(cell).strip() for cell in row_dict.values()):
                        continue
                    if normalize_daily:
                        normalized_row = _normalize_daily_row(row_dict, filename)
                        writer.writerow([normalized_row[column] for column in target_header])
                    else:
                        writer.writerow(_project_row(row_dict, target_header, filename, required_columns))
                    total_rows += 1

    if not writer_header_written:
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

            if table_name in STOCK_CODE_TABLES and not is_a_share_code(stock_code):
                return JsonResponse({
                    'success': False,
                    'message': f'非 A 股代码，拒绝装载到 {table_name}: {stock_code}'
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


# 全量装载（合并目录 → 导入）的进度状态。合并几千个 CSV 可能跑几分钟，
# 接口提交后立刻返回，前端按 stage 显示到哪一步。
_restore_all_state = {
    'running': False,
    'stage': 'idle',        # idle | merging | importing | done | failed
    'message': '',
    'started_at': None,
    'finished_at': None,
    'result': '',
}
_restore_all_lock = threading.Lock()


def _set_restore_all_state(**updates):
    with _restore_all_lock:
        _restore_all_state.update(updates)


def _restore_all_running():
    """本进程内全量装载是否在跑，供 ManualJobView 判定孤儿记录。"""
    with _restore_all_lock:
        return bool(_restore_all_state['running'])


def restore_all_data_job(path='data/daily', table_name='stock_daily'):
    """合并目录下的 CSV 并整表导入；返回 ``done: ...`` / ``failed: ...``。

    由 ``RestoreStockAllData``（ManualJobView）提交到调度线程池执行，所以这里
    是同步函数：跑完才返回，结果字符串会写进 TaskRun.result 供前端展示。
    """
    started_at = datetime.now()
    _set_restore_all_state(
        running=True, stage='merging', message=f'正在合并 {path} 下的 CSV',
        started_at=started_at.isoformat(timespec='seconds'),
        finished_at=None, result='',
    )
    try:
        full_path = _resolve_restore_dir(path)
        if not os.path.isdir(full_path):
            raise ValueError(f'提供的路径不是目录: {path}')

        logger.info("开始全量恢复，路径: %s，表名: %s", path, table_name)
        (merged_csv_path, file_count, row_count,
         normalized_count) = _merge_stock_csvs_to_all(full_path, table_name=table_name)

        _set_restore_all_state(
            stage='importing', message=f'正在导入 {table_name}（{row_count} 行）'
        )
        schema, timestamp_col = _get_restore_schema(table_name)
        if table_name == 'fq_factor':
            success, message, _import_data = import_csv_to_database_partitioned(
                csv_file_path=merged_csv_path,
                table_name=table_name,
                schema=schema,
                timestamp_col=timestamp_col,
                partition_column='code',
                batch_partition_limit=500,
            )
        else:
            success, message, _import_data = import_csv_to_database(
                csv_file_path=merged_csv_path,
                table_name=table_name,
                schema=schema,
                timestamp_col=timestamp_col,
                partition_by="DAY",
                delimiter=",",
                force_header=True,
                atomic=True,
            )

        if not success:
            logger.error("全量恢复导入失败: %s", message)
            _set_restore_all_state(
                running=False, stage='failed', message=message,
                finished_at=datetime.now().isoformat(timespec='seconds'), result=message,
            )
            return f'failed: {message}'

        _remove_merged_temp(merged_csv_path)
        elapsed = (datetime.now() - started_at).total_seconds()
        summary = (
            f'已合并 {file_count} 个文件、{row_count} 行导入 {table_name}'
            + (f'（标准化 {normalized_count} 个异构文件）' if normalized_count else '')
            + f'，耗时 {elapsed:.1f} 秒'
        )
        logger.info("全量恢复成功：%s", summary)
        _set_restore_all_state(
            running=False, stage='done', message=summary,
            finished_at=datetime.now().isoformat(timespec='seconds'), result=summary,
        )
        return f'done: {summary}'
    except Exception as exc:
        logger.exception("全量恢复失败")
        _set_restore_all_state(
            running=False, stage='failed', message=str(exc),
            finished_at=datetime.now().isoformat(timespec='seconds'), result=str(exc),
        )
        return f'failed: {exc}'


class RestoreStockAllData(ManualJobView):
    """
    全量恢复股票数据：先合并目录下的股票CSV为 all.csv，再一次性导入数据库。
    URL: /api/restore/process_all/
    方法: POST（提交后返回 task_id，进度与结果查 GET 同一路径）
    请求体: {"path": "data/daily","table_name":"stock_daily"}

    合并 + 导入动辄几分钟，原先同步执行会把浏览器请求卡到超时。现在走
    ``ManualJobView``：提交即返回，前端按 task_id 轮询；进度在 ``progress``
    字段里（stage: merging / importing / done）。
    """

    job_func = 'views.restore_backup:restore_all_data_job'
    job_name = '恢复页全量装载'
    running_check = staticmethod(_restore_all_running)

    def validation_error(self, request):
        try:
            data = json.loads(request.body or b'{}')
        except json.JSONDecodeError:
            return '无效的JSON请求体'
        table_name = data.get('table_name')
        if not table_name:
            return '缺少表名参数'
        if table_name not in LOADABLE_TABLES:
            return f'不支持的表名: {table_name}'
        full_path = _resolve_restore_dir(data.get('path'))
        if not os.path.isdir(full_path):
            return f'提供的路径不是目录: {data.get("path")}'
        return None

    def job_arguments(self, request):
        data = json.loads(request.body or b'{}')
        return [data.get('path') or 'data/daily', data.get('table_name')], {}

    def extra_payload(self, request):
        with _restore_all_lock:
            progress = dict(_restore_all_state)
        return {'progress': progress}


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
            
            # date_idx 在两个分支里各自计算，先给默认值，避免空主文件时未定义
            date_idx = -1
            if len(main_data) == 0:
                merged_data = append_data.copy()
                new_lines_count = len(append_data) - 1 if len(append_data) > 1 else 0
            else:
                if len(append_data) > 0:
                    if main_data[0].strip() != append_data[0].strip():
                        logger.warning(f"股票{stock_code}的两个CSV文件表头不一致")

                # 按主键（date）合并，不按整行文本比对：浮点格式 1.0 / 1.000、
                # 列序调整都会让同一交易日被判成「新增」，重复行进库后只能靠
                # ReplacingMergeTree 后台合并去重。追加目录是更新的数据，
                # 同一 date 以追加行为准（覆盖），再按日期排序输出。
                header = main_data[0]
                header_parts = [part.strip() for part in header.strip().split(',')]
                date_idx = -1
                for i, col in enumerate(header_parts):
                    if 'date' in col.lower():
                        date_idx = i
                        break

                if date_idx < 0:
                    # 没有日期列时退回整行比对，至少保证不重复追加
                    merged_data = main_data.copy()
                    main_data_set = set(main_data[1:]) if len(main_data) > 1 else set()
                    new_lines_count = 0
                    for line in append_data[1:]:
                        if line not in main_data_set:
                            merged_data.append(line)
                            new_lines_count += 1
                else:
                    def _date_key(line):
                        parts = line.strip().split(',')
                        return parts[date_idx].strip() if len(parts) > date_idx else ''

                    rows_by_date = {}
                    for line in main_data[1:]:
                        rows_by_date[_date_key(line)] = line

                    new_lines_count = 0
                    for line in append_data[1:]:
                        key = _date_key(line)
                        if not key:
                            continue
                        if key not in rows_by_date:
                            new_lines_count += 1
                        # 已存在则覆盖：追加目录是本次新抓到的，以它为准
                        rows_by_date[key] = line

                    merged_data = [header] + [rows_by_date[k] for k in sorted(rows_by_date)]

            if len(merged_data) > 1 and date_idx < 0:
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
            if job:
                return JsonResponse({'success': True, 'job': dict(job)})

        try:
            from stocks.models import LoadJob
            persisted = LoadJob.objects.filter(job_id=job_id).first()
        except Exception as exc:
            logger.warning("[装载] 查询持久化 job=%s 失败: %s", job_id, exc)
            persisted = None
        if not persisted:
            return JsonResponse({
                'success': False,
                'message': '任务不存在',
            }, status=404)
        return JsonResponse({
            'success': True,
            'job': _serialize_load_job(_persisted_load_job_snapshot(persisted)),
        })


def _load_merged_archive(spec, manifest, job_dir, table_name, mode, progress_callback=None):
    """Load a prepared merge through the explicit delta or shadow path.

    The compatibility pipeline accepts ``table_name=stock_daily_all`` while the
    registry contract is shared with ``stock_daily``.  The importer wrapper
    keeps that target-table distinction at this boundary instead of duplicating
    the CSV contract.
    """
    if mode not in LOAD_MODES:
        raise ValueError(f'不支持的装载模式: {mode}')

    from db.db_pool import get_conn, put_conn

    importer = import_csv_to_database
    if table_name == 'fq_factor':
        def importer(**kwargs):
            kwargs.pop('partition_by', None)
            kwargs.pop('delimiter', None)
            kwargs.pop('force_header', None)
            kwargs.pop('atomic', None)
            return import_csv_to_database_partitioned(
                partition_column='code',
                batch_partition_limit=500,
                **kwargs,
            )
    elif table_name != spec.table_name:
        def importer(**kwargs):
            kwargs['table_name'] = table_name
            return import_csv_to_database(**kwargs)

    connection = get_conn()
    try:
        load_manifest = {
            'job_id': f'compat-{table_name}',
            'datasets': {spec.dataset_id: manifest['datasets'][spec.dataset_id]},
        }
        schema, _timestamp_col = _get_restore_schema(table_name)
        if mode == LOAD_MODE_FULL:
            return load_shadow_dataset(
                spec, load_manifest, job_dir, connection, importer, schema,
                progress_callback=progress_callback,
            )
        return load_delta_dataset(
            spec, load_manifest, job_dir, connection, importer, schema,
            progress_callback=progress_callback,
        )
    finally:
        put_conn(connection)


LOAD_PROGRESS_RANGES = {
    'snapshot_file': ('merging', 5, 15),
    'merge_file': ('merging', 15, 55),
    'pack_start': ('packing', 55, 55),
    'pack_file': ('packing', 55, 70),
    'delta_start': ('importing', 70, 70),
    'load_batch': ('importing', 70, 90),
    'import_start': ('importing', 70, 70),
    'import_done': ('importing', 92, 92),
    'commit_file': ('committing_files', 92, 99),
    'completed': ('completed', 100, 100),
}


def _load_progress_step(event, item_index=0, item_total=0, previous_percent=0):
    """把文件级回调映射到单调递增的整体装载百分比。"""
    stage, start, end = LOAD_PROGRESS_RANGES.get(event, ('', 0, 0))
    total = max(0, int(item_total or 0))
    done = max(0, int(item_index or 0))
    if total > 0 and end > start:
        ratio = min(done, total) / total
        percent = start + int((end - start) * ratio + 0.5)
    else:
        percent = end if event in {
            'pack_start', 'delta_start', 'import_start', 'import_done', 'completed',
        } else start
    percent = min(100, max(int(previous_percent or 0), max(0, percent)))
    return stage, percent, done, total


def _run_daily_load_pipeline(job_id, main_path, append_path, table_name, mode=None):
    """后台执行「合并追加目录 -> 生成 all.csv -> 导入 ClickHouse」全链路。

    现状是三步各自的手工接口：先 mergeItem 合并 daily_append 到 daily，
    再 process_all 生成 all.csv，最后才导入。增量数据会一直堆在 append 目录，
    且大文件导入只有手工触发才会发生。这里把它们串成一个可轮询的后台任务。
    """
    def _update(persist=False, **fields):
        with _merge_jobs_lock:
            job = _merge_jobs.get(job_id)
            if not job:
                return None
            job.update(fields)
            snapshot = dict(job)
        if persist:
            _persist_load_job(snapshot)
        return snapshot

    def _stage(name, **fields):
        logger.info("[日线装载] job=%s stage=%s", job_id, name)
        return _update(stage=name, persist=True, **fields)

    with _merge_jobs_lock:
        current_job = _merge_jobs.get(job_id) or {}
        progress_state = {
            'stage': current_job.get('stage') or '',
            'percent': max(0, int(current_job.get('percent') or 0)),
        }

    def _archive_progress_callback(event, **data):
        stage, percent, completed, total = _load_progress_step(
            event,
            data.get('item_index'),
            data.get('item_total'),
            progress_state['percent'],
        )
        if not stage:
            return
        progress_state.update(stage=stage, percent=percent)
        current_file = str(data.get('current_file') or '')
        current_code = (
            os.path.splitext(current_file)[0]
            if current_file.lower().endswith('.csv') else ''
        )
        fields = {
            'percent': percent,
            'current_code': current_code,
        }
        if total > 0:
            fields.update(total=total, completed=completed)
        with _merge_jobs_lock:
            current = _merge_jobs.get(job_id) or {}
            stage_changed = current.get('stage') != stage
            percent_changed = int(current.get('percent') or 0) != percent
        if stage_changed:
            _stage(stage, **fields)
        elif percent_changed:
            _update(**fields)

    try:
        main_full_path = _resolve_merge_directory(main_path)
        append_full_path = _resolve_merge_directory(append_path)
        archive_dataset_id = 'stock_daily' if table_name == 'stock_daily_all' else table_name
        if archive_dataset_id not in DATASET_REGISTRY:
            raise ValueError(f'不支持的归档数据集: {table_name}')

        # 每次任务使用独立目录。待装载目录先快照，归档期间下载任务可以继续写入
        # 原目录；本次任务只处理快照中的文件。
        job_dir = join_path(settings.BASE_DIR, f'data/backup_exports/{job_id}')
        _stage('merging', percent=5, archive_dir=job_dir)
        pending_snapshot = None
        pending_snapshot_dir = None
        merge_file_keys = None
        if mode == LOAD_MODE_DELTA and os.path.realpath(main_full_path) != os.path.realpath(
            append_full_path
        ):
            pending_snapshot_dir = join_path(
                job_dir,
                f'source/local-pending/{archive_dataset_id}',
            )
            pending_snapshot = snapshot_pending_directory(
                append_full_path,
                pending_snapshot_dir,
                progress_callback=_archive_progress_callback,
            )
            merge_file_keys = sorted({
                os.path.splitext(str(item.get('name') or ''))[0]
                for item in pending_snapshot
                if item.get('name')
            })
            if not merge_file_keys:
                completed_job = _update(
                    persist=True,
                    status='completed',
                    percent=100,
                    total=0,
                    completed=0,
                    loaded_rows=0,
                    current_code=None,
                    import_message='没有待装载文件',
                    ended_at=datetime.now().isoformat(timespec='seconds'),
                )
                _update_task_load_state(
                    completed_job,
                    load_status='completed',
                    completed=True,
                    error_message='',
                )
                return

        prepared = prepare_archive_dataset(
            archive_dataset_id,
            main_full_path,
            append_full_path,
            None,
            job_dir,
            progress_callback=_archive_progress_callback,
            file_keys=merge_file_keys,
            pending_snapshot=pending_snapshot,
            pending_snapshot_dir=pending_snapshot_dir,
        )
        manifest = prepared['manifest']
        dataset_summary = manifest['datasets'][archive_dataset_id]['summary']
        merged_rows = int(dataset_summary.get('output_rows') or 0)
        file_count = int(dataset_summary.get('file_count') or 0)
        row_count = merged_rows
        # ``output_rows`` 是合并后的完整输入行数，不代表本次新增行；兼容字段
        # ``total_new_lines`` 保留原含义，界面必须按“合并输入行”展示。
        _update(
            completed=file_count,
            total=file_count,
            success_count=file_count,
            failed_count=0,
            failed_codes=[],
            total_new_lines=merged_rows,
            current_code=None,
            conflict_rows=int(dataset_summary.get('conflict_rows') or 0),
            manifest_path=join_path(job_dir, 'manifest.json'),
            mode=mode or 'legacy_full_file',
        )

        merged_dir = join_path(job_dir, f'merged/{archive_dataset_id}')
        merged_csv_path = None
        if mode is None:
            # Compatibility callers that invoke this private function directly
            # retain the old packed-file importer. Public/queue callers pass an
            # explicit mode and use the audited delta/shadow loader below.
            _stage('packing', percent=55)
            merged_csv_path, packed_files, packed_rows, _ = _merge_stock_csvs_to_all(
                merged_dir, table_name=table_name
            )
            file_count = packed_files
            row_count = packed_rows
            _update(merged_file=os.path.basename(merged_csv_path), merged_file_count=file_count,
                    merged_row_count=row_count, manifest_path=join_path(job_dir, 'manifest.json'))
            _stage('importing', percent=70)

        # 阶段3：显式选择增量装载或影子表全量装载。
        stock_schema, timestamp_col = _get_restore_schema(table_name)
        loaded_rows = 0
        if mode is None:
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
                loaded_rows = int(row_count or 0)
        else:
            loaded = _load_merged_archive(
                DATASET_REGISTRY[archive_dataset_id], manifest, job_dir, table_name,
                mode=mode, progress_callback=_archive_progress_callback,
            )
            success = True
            message = loaded.get('message', '导入成功')
            loaded_rows = int(loaded.get('rows') or 0)

        if not success:
            logger.error("[日线装载] 导入失败 job=%s: %s", job_id, message)
            failed_job = _update(
                persist=True, status='failed', error=message,
                ended_at=datetime.now().isoformat(timespec='seconds'),
            )
            _update_task_load_state(failed_job, load_status='failed', error_message=message)
            return

        _stage('importing', percent=92)
        _stage('committing_files', percent=92)
        commit_result = commit_merged_files(
            archive_dataset_id,
            manifest,
            job_dir,
            main_full_path,
            progress_callback=_archive_progress_callback,
        )
        _stage('committing_files', percent=99)
        _remove_merged_temp(merged_csv_path)
        # ClickHouse 导入与正式文件提交都成功后才清理，而且只删除任务启动时
        # 快照且之后没有被下载任务改写的文件。
        cleared = clear_snapshotted_pending(append_full_path, prepared['pending_snapshot'])
        # 回查一次 max(date)：HTTP 200 不代表行真的写进了这张表
        latest = _table_latest_date(table_name, timestamp_col)
        completed_job = _update(
            persist=True, status='completed', percent=100, import_message=message,
            append_cleared=cleared, table_latest_date=latest,
            replaced_files=commit_result['replaced_files'],
            mode=mode or 'legacy_full_file', loaded_rows=loaded_rows,
            ended_at=datetime.now().isoformat(timespec='seconds'),
        )
        _update_task_load_state(
            completed_job, load_status='completed', completed=True, error_message='',
        )
        global _load_batch_succeeded
        with _merge_jobs_lock:
            _load_batch_succeeded = True
        # 补一次按代码反查的回填：source_task_ids 只覆盖「本次队列运行」成功的
        # 任务，而待装载目录里可能还有上一轮跑完的 CSV。那些任务行不回填的话，
        # 界面上会显示成「下载完成但没入库」，实际数据早已在 ClickHouse 里。
        _backfill_task_load_state_by_code(
            archive_dataset_id, prepared.get('pending_snapshot') or [], completed_job
        )
        logger.info("[日线装载] 完成 job=%s 合并%d行 导入%s 替换文件=%d 清空待装载=%s 入库至=%s",
                    job_id, merged_rows, table_name, commit_result['replaced_files'], cleared, latest)
    except Exception as exc:
        logger.exception("[日线装载] 执行异常 job=%s", job_id)
        error_message = str(exc) or '装载执行失败'
        failed_job = _update(
            persist=True, status='failed', error=error_message,
            ended_at=datetime.now().isoformat(timespec='seconds'),
        )
        _update_task_load_state(
            failed_job,
            load_status='failed',
            error_message=error_message[:500],
        )
    finally:
        # 无论成功失败都要把队列里的下一个拉起来，否则排队任务永远不动
        _start_next_load_job()


def _clear_append_dir_after_load(main_path, append_path):
    """导入成功后清空待装载目录，返回删掉的文件数。

    不变量：装载完成后「待装载」必须为空。此前合并只写完整目录、从不删追加文件，
    于是每次装载都要把历史所有追加文件重扫一遍，新增行却是 0。

    快照型数据集（复权因子、财务、成份）的 main_path 与 append_path 相同，
    合并阶段本来就跳过，这里也不能删——那是唯一的一份数据。
    """
    try:
        main_dir = _resolve_merge_directory(main_path)
        append_dir = _resolve_merge_directory(append_path)
    except ValueError:
        logger.warning("[日线装载] 待装载目录不合法，跳过清空: %s", append_path)
        return 0

    if main_dir == append_dir:
        return 0

    removed = 0
    for name in os.listdir(append_dir):
        if not name.lower().endswith('.csv'):
            continue
        try:
            os.remove(os.path.join(append_dir, name))
            removed += 1
        except OSError as exc:
            logger.warning("[日线装载] 删除待装载文件失败 %s: %s", name, exc)
    if removed:
        logger.info("[日线装载] 已清空待装载目录 %s，删除 %d 个文件", append_path, removed)
    return removed


def _table_latest_date(table_name, timestamp_col):
    """导入后回查表里的最大日期，确认数据真的落库。

    HTTP 200 只能说明 ClickHouse 收下了请求，不能说明行真的写进了这张表
    （列错位、表名写错、写入到别的库都会是 200）。这里回查一次 max(date)，
    让装载结果里带上「已入库到哪天」，用户不必再自己去查。
    """
    if timestamp_col != 'date':
        return None
    from db.db_pool import get_conn, put_conn

    conn = None
    try:
        conn = get_conn()
        rows = conn.execute(f"SELECT max({timestamp_col}) FROM {table_name}")
        value = rows[0][0] if rows else None
        return str(value) if value else None
    except Exception as exc:
        logger.warning("[日线装载] 回查 %s 最新日期失败: %s", table_name, exc)
        return None
    finally:
        if conn is not None:
            try:
                put_conn(conn)
            except Exception:
                pass


# 各数据集的落盘位置由 DATASET_REGISTRY 统一提供：
# 表名 -> (展示名, 正式目录, 待装载目录)。页面和后台装载不再各维护一份路径。
LOAD_SOURCES = tuple(
    (spec.table_name, spec.label, spec.formal_dir, spec.pending_dir)
    for spec in DATASET_REGISTRY.values()
)


def _count_pending_csv(append_path):
    """待装载目录里还有多少个 CSV。目录不存在或路径非法都按 0 处理。"""
    try:
        directory = _resolve_merge_directory(append_path)
    except ValueError:
        return 0
    try:
        return sum(1 for name in os.listdir(directory) if name.lower().endswith('.csv'))
    except OSError:
        return 0


def pending_load_summary():
    """各数据集还有多少 CSV 没进库，供页面显示「待装载 N 个文件」。

    快照型数据集（复权因子、财务、成份）的完整目录与待装载目录是同一个，
    目录里躺着的就是全部数据而不是「待装载」，因此不计入待装载数。
    """
    items = []
    total = 0
    for table_name, label, main_path, append_path in LOAD_SOURCES:
        if os.path.normpath(main_path) == os.path.normpath(append_path):
            continue
        count = _count_pending_csv(append_path)
        items.append({
            'table_name': table_name,
            'label': label,
            'main_path': main_path,
            'append_path': append_path,
            'pending_files': count,
        })
        total += count
    return {'total': total, 'items': items}


def _source_has_active_job(table_name):
    """该表是否已有排队/运行中的装载任务。"""
    with _merge_jobs_lock:
        return any(
            job.get('table_name') == table_name and job.get('status') in ('queued', 'running')
            for job in _merge_jobs.values()
        )


def queue_pending_loads():
    """把所有「有待装载 CSV」的数据集排进装载队列，返回每个数据集的入队结果。

    装载是单并发的，这里只是把任务排进 ``_load_queue``，不会阻塞请求；
    队列按顺序跑完，最后每个数据集各自清空自己的待装载目录。

    已有任务的表直接跳过：待装载目录要等装载成功才清空，重复点击会看到
    「还有文件」，若不跳过就会把同一批文件排第二遍。
    """
    queued = []
    for item in pending_load_summary()['items']:
        if item['pending_files'] <= 0:
            continue
        if _source_has_active_job(item['table_name']):
            continue
        try:
            job = start_load_pipeline(
                item['main_path'], item['append_path'], item['table_name'],
                mode=LOAD_MODE_DELTA,
            )
        except LoadQueueFull as exc:
            # 容量已满时后续数据集必然同样失败，记录当前项后停止本轮入队。
            logger.warning("[装载] 队列已满，停止继续入队：%s", exc)
            queued.append({
                'table_name': item['table_name'],
                'label': item['label'],
                'pending_files': item['pending_files'],
                'job_id': None,
                'status': 'queue_full',
                'error': str(exc),
            })
            break
        except ValueError as exc:
            # 目录被删掉/改名的历史配置：跳过并在结果里说明，不让整个请求失败
            logger.warning("[装载] 跳过 %s：%s", item['table_name'], exc)
            queued.append({
                'table_name': item['table_name'],
                'label': item['label'],
                'pending_files': item['pending_files'],
                'job_id': None,
                'status': 'skipped',
                'error': str(exc),
            })
            continue
        queued.append({
            'table_name': item['table_name'],
            'label': item['label'],
            'pending_files': item['pending_files'],
            'job_id': job['job_id'],
            'status': job['status'],
        })
    return queued


# 允许通过装载链路写入的表。新增表必须同时具备 _get_restore_schema 映射，
# 否则导入阶段会因缺少列定义而失败。
# 注：sw_index 于 2026-10-07 重新纳入——表已重建为 14 列（akshare 源），本地按
# 指数落盘（sw_index_download/<code>.csv 完整 + sw_index_append/<code>.csv 增量），
# 申万代码为 6 位数字，可直接复用 MergeStockItem 合并、_merge_stock_csvs_to_all 打包。
LOADABLE_TABLES = (
    'stock_daily', 'stock_daily_all', 'fq_factor',
    'stock_fin', 'stock_index', 'sw_index',
    # 2026-10-23：三张原先直插的表改走 CSV 落盘，恢复页要能导回去
    'etf_daily', 'index_daily', 'etf_fq_factor',
)


class PipelineBusy(RuntimeError):
    """已有装载任务在排队或运行。"""


class LoadQueueFull(RuntimeError):
    """待执行装载队列已达到容量上限。"""


def _dataset_id_for_table(table_name):
    """把兼容表名归一为数据集 ID；stock_daily_all 仍是 stock_daily。"""
    return 'stock_daily' if table_name == 'stock_daily_all' else table_name


def _job_datetime(value):
    """内存快照用 ISO 字符串，ORM 用 datetime；统一转成 naive 本地时间。"""
    if value in (None, ''):
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None


def _job_source_task_ids(job):
    value = job.get('source_task_ids') or []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            value = []
    return sorted({str(task_id) for task_id in value if str(task_id or '').strip()})


def _persist_load_job(job, **updates):
    """把实时 job 快照写入 LoadJob；持久化失败不能中断真实装载。

    ``_merge_jobs`` 负责进程内高频进度，LoadJob 只在阶段变化/终态时写，既能在
    重启后保留闭环历史，也不会把 SQLite 当成每几毫秒一次的进度表。
    """
    if job is None:
        return False

    data = dict(job)
    data.update(updates or {})
    fields = {
        'dataset_id': _dataset_id_for_table(data.get('table_name') or ''),
        'table_name': data.get('table_name') or '',
        'label': DATASET_REGISTRY.get(
            _dataset_id_for_table(data.get('table_name') or ''),
            None,
        ).label if _dataset_id_for_table(data.get('table_name') or '') in DATASET_REGISTRY else '',
        'status': data.get('status') or 'queued',
        'stage': data.get('stage') or '',
        'mode': data.get('mode') or '',
        'trigger': data.get('trigger') or '',
        'main_path': data.get('main_path') or '',
        'append_path': data.get('append_path') or '',
        'total_files': int(data.get('total') or data.get('total_files') or 0),
        'completed_files': int(data.get('completed') or data.get('completed_files') or 0),
        'loaded_rows': int(data.get('loaded_rows') or 0),
        'table_latest_date': str(data.get('table_latest_date') or ''),
        'source_task_ids': json.dumps(_job_source_task_ids(data), ensure_ascii=False),
        'import_message': data.get('import_message') or '',
        'error_message': data.get('error_message') or data.get('error') or '',
        'started_at': _job_datetime(data.get('started_at')),
        'ended_at': _job_datetime(data.get('ended_at')),
    }
    if data.get('created_at'):
        fields['created_at'] = _job_datetime(data.get('created_at'))

    try:
        from stocks.models import LoadJob
        LoadJob.objects.update_or_create(job_id=data['job_id'], defaults=fields)
        return True
    except Exception as exc:
        logger.warning("[装载] 持久化 job=%s 失败（不阻断装载）: %s", data.get('job_id'), exc)
        return False


# 数据集 → 产生它的队列任务类型。用于按代码反查任务行并回填装载状态。
LOAD_TASK_TYPES = {
    'stock_daily': 'STOCK_Update',
    'etf_daily': 'ETF_Update',
    'index_daily': 'INDEX_Update',
    'fq_factor': 'ADJUST_FACTOR_Update',
}


def _backfill_task_load_state_by_code(dataset_id, pending_snapshot, job):
    """按待装载文件里的代码反查任务行，补上装载状态回填。

    ``source_task_ids`` 只带「本次队列运行」成功的任务；待装载目录里可能还有
    上一轮跑完、这一轮才被装载处理的 CSV。少了这一步，那些任务行永远没有
    ``load_status`` / ``loaded_at``，界面上就误报成「待入库」。
    """
    if not dataset_id:
        return 0
    task_type = LOAD_TASK_TYPES.get(dataset_id)
    if not task_type:
        return 0
    codes = []
    for item in pending_snapshot or []:
        # 快照元素是 {"name": ..., "size": ..., ...} 字典；兼容直接给文件名的旧格式
        name = item.get('name') if isinstance(item, dict) else item
        if not name:
            continue
        code = os.path.splitext(os.path.basename(str(name)))[0]
        if code.isdigit() and len(code) == 6:
            codes.append(code)
    if not codes:
        return 0
    task_ids = _task_ids_for_pending_codes(task_type, codes)
    if not task_ids:
        return 0
    try:
        from stocks.tasks.tasksOrm import QtasksOrm

        updated = QtasksOrm.get_instance().update_task_load_state(
            task_ids,
            load_job_id=job.get('job_id'),
            load_status='completed',
            loaded_at=timezone.now(),
            csv_path=job.get('append_path') or job.get('main_path') or '',
            error_message='',
        )
        if updated:
            logger.info(
                "[装载] 按代码回填任务状态 job=%s 回填 %d 条（%d 个代码）",
                job.get('job_id'), updated, len(codes),
            )
        return int(updated or 0)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[装载] 按代码回填任务状态失败 job=%s: %s", job.get('job_id'), exc)
        return 0


def _task_ids_for_pending_codes(task_type, codes):
    """按股票代码反查任务行，返回 task_id 列表。

    为什么需要这个：装载的 ``source_task_ids`` 只带「本次队列运行」成功的任务，
    但待装载目录里可能躺着上一轮跑完、下一轮才被装载处理的 CSV。那些任务行
    因此永远拿不到 ``load_status`` / ``loaded_at``，界面上就会显示成
    「下载完成但没入库」——其实数据早就进 ClickHouse 了（2026-10-28 实测
    5016 条下载完成、只有 742 条有回填，差值 4274 条全是这个原因）。

    按代码反查能覆盖到全部相关任务，与「这批数据是哪一轮抓的」无关。
    """
    if not codes or not task_type:
        return []
    try:
        from stocks.models import Task
    except Exception as exc:  # noqa: BLE001
        logger.warning("[装载] 反查任务失败: %s", exc)
        return []

    code_set = {str(code) for code in codes}
    matched = []
    try:
        # 任务表里同一个 code 会有多轮记录（每次增量生成一条），都要关联上
        candidates = Task.objects.filter(
            task_type=task_type, status='成功'
        ).only('task_id', 'task_params', 'load_status')
        for task in candidates:
            if task.load_status == 'completed':
                continue
            # `no_data` 表示这一轮抓取时本地已是最新、本次没有产出 CSV。
            # 按代码反查会命中同一代码的历史任务行，若把 no_data 改写成
            # completed，这些「本次无产出」的任务就被算进「下载完成」，数据集
            # 永远显示「待入库」（2026-11-03 ETF 实测：下载完成 3381、已入库
            # 358，差额全部来自这里）。它们的语义要保留。
            if task.load_status == 'no_data':
                continue
            try:
                params = json.loads(task.task_params or '{}')
            except (TypeError, ValueError):
                continue
            code = str(params.get('code') or '').strip()
            if code in code_set:
                matched.append(task.task_id)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[装载] 反查任务失败 task_type=%s: %s", task_type, exc)
        return []
    return matched


def _update_task_load_state(job, *, load_status=None, completed=False, error_message=None):
    """把装载状态回填到产生本次 CSV 的任务，失败只记日志。"""
    task_ids = _job_source_task_ids(job)
    if not task_ids:
        return 0
    try:
        from stocks.tasks.tasksOrm import QtasksOrm
        return QtasksOrm.get_instance().update_task_load_state(
            task_ids,
            load_job_id=job.get('job_id'),
            load_status=load_status,
            loaded_at=timezone.now() if completed else None,
            csv_path=job.get('append_path') or job.get('main_path') or '',
            error_message=error_message,
        )
    except Exception as exc:
        logger.warning("[装载] 回填任务状态 job=%s 失败（不阻断装载）: %s", job.get('job_id'), exc)
        return 0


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


def _register_load_job(main_path, append_path, table_name, queue_if_busy=True,
                       mode=LOAD_MODE_DELTA, source_task_ids=None, trigger='manual'):
    """校验参数并登记一个装载任务，返回 job 字典（不启动执行）。

    装载是单并发的（共用临时文件与 ClickHouse 连接），但**不能因此丢任务**：
    前一个还在跑时，新任务排进 ``_load_queue`` 等它结束，而不是直接拒绝。
    2026-10-23 之前这里是抛 PipelineBusy，调用方 catch 住只写一句「本次未自动装载」
    ——两个任务类型同一天跑完时，后一个的 CSV 就永远躺在待装载目录里。

    ``queue_if_busy=False`` 保留原来的「忙则抛异常」语义，供需要同步拿结果的
    调用方（申万采集）使用：它必须在本线程拿到装载结果才能决定是否清空增量目录。
    """
    global _active_merge_job_id

    if table_name not in LOADABLE_TABLES:
        raise ValueError(f'不支持的表名: {table_name}')
    if mode not in LOAD_MODES:
        raise ValueError(f'不支持的装载模式: {mode}')

    _resolve_merge_directory(main_path)
    _resolve_merge_directory(append_path)

    with _merge_jobs_lock:
        busy = bool(
            _active_merge_job_id
            and _merge_jobs.get(_active_merge_job_id, {}).get('status') in ('queued', 'running')
        )
        if busy and not queue_if_busy:
            raise PipelineBusy('已有装载任务正在执行')
        if busy and len(_load_queue) >= MAX_PENDING_LOAD_JOBS:
            raise LoadQueueFull(
                f'装载队列已满（最多排队 {MAX_PENDING_LOAD_JOBS} 个任务），请稍后重试'
            )

        job_id = uuid.uuid4().hex
        job = {
            'job_id': job_id,
            'status': 'queued' if busy else 'running',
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
            'mode': mode,
            'trigger': trigger,
            'source_task_ids': sorted({
                str(task_id) for task_id in (source_task_ids or [])
                if str(task_id or '').strip()
            }),
            'created_at': datetime.now().isoformat(timespec='seconds'),
            # 排队位置：1 表示下一个跑，0 表示正在跑
            'queue_position': len(_load_queue) + 1 if busy else 0,
        }
        _merge_jobs[job_id] = job
        if busy:
            _load_queue.append(job_id)
        else:
            _active_merge_job_id = job_id
        _prune_merge_jobs_locked()

    _persist_load_job(job)
    # 排队阶段先建立任务 -> job 关联；真正开始时再切到「装载中」。
    _update_task_load_state(job, error_message='')
    return job


def _launch_load_job(job_id, main_path, append_path, table_name, mode=LOAD_MODE_DELTA):
    """为已登记的任务起后台线程。"""
    threading.Thread(
        target=_run_daily_load_pipeline,
        args=(job_id, main_path, append_path, table_name, mode),
        daemon=True,
        name=f'daily-load-{job_id[:8]}'
    ).start()


def _run_auto_publish_worker():
    """串行执行自动发布；运行期间收到的触发合并成一次补跑。"""
    global _auto_publish_running, _auto_publish_rerun_requested

    from stocks.dataset_auto_publish import auto_publish_job

    while True:
        try:
            result = auto_publish_job()
            logger.info('[自动发布] 装载队列结束后执行完成: %s', result)
        except Exception:
            logger.exception('[自动发布] 装载队列结束后执行异常')

        with _auto_publish_lock:
            if _auto_publish_rerun_requested:
                # 两批装载先后完成时，第一批的发布可能尚未结束；只补跑一次，
                # 让后一批数据也被纳入发布，同时避免发布请求无限堆积。
                _auto_publish_rerun_requested = False
                continue
            _auto_publish_running = False
            return


def _launch_auto_publish_job():
    """在后台发布队列刚刚装载完的数据集；同一进程内不并发发布。"""
    global _auto_publish_running, _auto_publish_rerun_requested

    with _auto_publish_lock:
        if _auto_publish_running:
            _auto_publish_rerun_requested = True
            logger.info('[自动发布] 已有发布任务在执行，已合并一次补跑请求')
            return
        _auto_publish_running = True

    try:
        threading.Thread(
            target=_run_auto_publish_worker,
            daemon=True,
            name='dataset-auto-publish',
        ).start()
    except Exception:
        with _auto_publish_lock:
            _auto_publish_running = False
            _auto_publish_rerun_requested = False
        logger.exception('[自动发布] 启动发布线程失败')
        raise


def _start_next_load_job():
    """拉起下一个装载；队列排空时，对成功批次触发一次自动发布。"""
    global _active_merge_job_id, _load_batch_succeeded

    should_publish = False
    promoted_job = None
    with _merge_jobs_lock:
        while _load_queue:
            next_id = _load_queue.pop(0)
            job = _merge_jobs.get(next_id)
            if not job:
                continue
            job['status'] = 'running'
            job['stage'] = 'queued'
            job['queue_position'] = 0
            job['started_at'] = datetime.now().isoformat(timespec='seconds')
            _active_merge_job_id = next_id
            params = (job['main_path'], job['append_path'], job['table_name'], job['mode'])
            promoted_job = dict(job)
            break
        else:
            _active_merge_job_id = None
            should_publish = _load_batch_succeeded
            _load_batch_succeeded = False

    if should_publish:
        _launch_auto_publish_job()
        return
    if promoted_job is None:
        return

    _persist_load_job(promoted_job)
    _update_task_load_state(promoted_job, load_status='loading', error_message='')
    _launch_load_job(next_id, *params)


def start_load_pipeline(main_path, append_path, table_name, mode=LOAD_MODE_DELTA,
                        source_task_ids=None, trigger='manual'):
    """启动「合并 -> 打包 -> 导入」后台任务，返回 job 字典。

    下载类接口在抓取完成后调用本函数，把数据真正写进 ClickHouse；
    HTTP 接口 RunDailyLoadPipeline 也复用它。已有任务在跑时排队等待，不丢任务。
    """
    job = _register_load_job(
        main_path, append_path, table_name, mode=mode,
        source_task_ids=source_task_ids, trigger=trigger,
    )
    if job['status'] == 'running':
        _update_task_load_state(job, load_status='loading', error_message='')
        _launch_load_job(job['job_id'], main_path, append_path, table_name, mode)
    else:
        logger.info("[装载] 已有任务在执行，job=%s 排队第 %s 位（table=%s）",
                    job['job_id'], job['queue_position'], table_name)
    return job


def run_load_pipeline_sync(main_path, append_path, table_name, mode=LOAD_MODE_DELTA,
                           source_task_ids=None, trigger='sync'):
    """同步跑完「合并 -> 打包 -> 导入」链路，返回完成后的 job 字典。

    供采集器（如申万 akshare）等后台任务调用：它需要在本线程内拿到装载结果，
    再决定是否清理增量目录。已有任务在跑时抛 PipelineBusy。
    """
    job = _register_load_job(
        main_path, append_path, table_name, queue_if_busy=False, mode=mode,
        source_task_ids=source_task_ids, trigger=trigger,
    )
    _update_task_load_state(job, load_status='loading')
    _run_daily_load_pipeline(job['job_id'], main_path, append_path, table_name, mode=mode)
    with _merge_jobs_lock:
        return dict(_merge_jobs.get(job['job_id'], job))



def _persisted_load_job_snapshot(job):
    """把 LoadJob 行还原成 ``_serialize_load_job`` 可消费的快照。"""
    return {
        'job_id': job.job_id,
        'status': job.status,
        'stage': job.stage,
        'table_name': job.table_name,
        'mode': job.mode,
        'trigger': job.trigger,
        'error': job.error_message,
        'import_message': job.import_message,
        'table_latest_date': job.table_latest_date,
        'loaded_rows': job.loaded_rows,
        'source_task_ids': job.source_task_ids,
        'main_path': job.main_path,
        'append_path': job.append_path,
        'created_at': job.created_at.isoformat(timespec='seconds'),
        'started_at': (
            job.started_at.isoformat(timespec='seconds')
            if job.started_at else None
        ),
        'ended_at': job.ended_at,
    }


def _serialize_load_job(job):
    dataset_id = _dataset_id_for_table(job.get('table_name') or '')
    spec = DATASET_REGISTRY.get(dataset_id)
    ended_at = job.get('ended_at')
    if isinstance(ended_at, datetime):
        ended_at = ended_at.isoformat(timespec='seconds')
    return {
        'job_id': job.get('job_id'),
        'dataset_id': dataset_id,
        'label': job.get('label') or (spec.label if spec else dataset_id),
        'status': job.get('status'),
        'stage': job.get('stage'),
        'percent': job.get(
            'percent',
            100 if job.get('status') == 'completed' else 0,
        ),
        'total_files': int(job.get('total') or job.get('total_files') or 0),
        'completed_files': int(job.get('completed') or job.get('completed_files') or 0),
        'success_count': int(job.get('success_count') or 0),
        'failed_count': int(job.get('failed_count') or 0),
        'current_code': job.get('current_code') or '',
        'merged_rows': int(job.get('total_new_lines') or job.get('merged_rows') or 0),
        'conflict_rows': int(job.get('conflict_rows') or 0),
        'table_name': job.get('table_name'),
        'mode': job.get('mode'),
        'trigger': job.get('trigger'),
        'queue_position': job.get('queue_position'),
        'queued_count': int(job.get('queued_count') or 0),
        'queued_jobs': job.get('queued_jobs') or [],
        'error': job.get('error') or job.get('error_message'),
        'import_message': job.get('import_message'),
        'append_cleared': job.get('append_cleared'),
        'table_latest_date': job.get('table_latest_date'),
        'loaded_rows': int(job.get('loaded_rows') or 0),
        'source_task_ids': _job_source_task_ids(job),
        'main_path': job.get('main_path'),
        'append_path': job.get('append_path'),
        'created_at': job.get('created_at'),
        'started_at': job.get('started_at'),
        'ended_at': ended_at,
    }


def latest_load_job():
    """最近一个装载任务的快照（含排队中的）；内存没有时从数据库回读。

    有任务正在跑时必须返回它——排队中的任务只是等着，界面上显示排队任务会让
    人以为装载卡住了（2026-10-27 实际踩到：stock_daily 在合并，面板却一直显示
    「排队中（index_daily）」）。排队数量单独回传，前端追加「另有 N 个排队」。
    """
    with _merge_jobs_lock:
        if _merge_jobs:
            jobs = list(_merge_jobs.values())
            queued = sorted(
                (job for job in jobs if job.get('status') == 'queued'),
                key=lambda job: job.get('queue_position') or 0,
            )
            running = next(
                (job for job in jobs if job.get('status') == 'running'),
                None,
            )
            target = running or (queued[0] if queued else jobs[-1])
            payload = _serialize_load_job(target)
            remaining = queued if running else queued[1:]
            payload['queued_count'] = len(remaining)
            payload['queued_jobs'] = [
                {
                    'job_id': job.get('job_id'),
                    'label': _serialize_load_job(job)['label'],
                    'table_name': job.get('table_name'),
                    'queue_position': int(job.get('queue_position') or 0),
                }
                for job in remaining
            ]
            return payload

    try:
        from stocks.models import LoadJob
        persisted = LoadJob.objects.order_by('-created_at').first()
        if persisted:
            return _serialize_load_job(_persisted_load_job_snapshot(persisted))
    except Exception as exc:
        logger.warning("[装载] 读取持久化状态失败: %s", exc)
    return None


def recover_load_jobs():
    """把上一个进程遗留的装载任务标记为中断。

    装载跑在进程内的 daemon 线程里，进程一重启线程就没了，但 LoadJob 行会停在
    ``queued``/``running``：界面永远显示「排队中」，队列也不会再推进，后面的
    任务跟着一起卡死。启动时统一收口，思路与 ``recover_archive_jobs()`` 一致。
    """
    try:
        from stocks.models import LoadJob
    except Exception:
        logger.debug("[装载] 跳过启动恢复：模型不可用", exc_info=True)
        return {'interrupted': 0}

    stale = LoadJob.objects.filter(
        status__in=(LoadJob.STATUS_QUEUED, LoadJob.STATUS_RUNNING)
    )
    count = stale.count()
    if not count:
        return {'interrupted': 0}
    stale.update(
        status=LoadJob.STATUS_FAILED,
        error_message='服务重启导致装载中断，请重新装载',
        ended_at=timezone.now(),
    )
    logger.warning("[装载] 启动恢复：%s 个中断的装载任务已标记失败", count)
    return {'interrupted': count}



def trigger_load_after_download(response_data, main_path, append_path, table_name,
                                source_task_ids=None, trigger='queue'):
    """下载类接口的收尾：把刚写出的 CSV 送进装载链路。

    复权因子、财务数据、指数成份原先只写 CSV 就返回，必须人工再去点一次
    装载才会进 ClickHouse，链路是断的。这里在抓取完成后自动接上，并把
    job_id 回填到响应里，前端可据此轮询进度。

    装载失败不应让整个下载请求变成失败——数据已经在 CSV 里，可以稍后手工
    重试，因此这里只记录状态，不改动 success 字段。
    """
    try:
        job = start_load_pipeline(
            main_path, append_path, table_name,
            source_task_ids=source_task_ids, trigger=trigger,
        )
        response_data['load_job_id'] = job['job_id']
        response_data['load_table'] = table_name
        response_data['load_message'] = f'已自动启动装载（{table_name}）'
    except PipelineBusy:
        response_data['load_message'] = '已有装载任务在执行，本次未自动装载，请稍后重试'
    except LoadQueueFull as exc:
        response_data['load_message'] = f'{exc}，CSV 已保留，请稍后重试'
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
            mode = data.get('mode') or LOAD_MODE_DELTA
            if mode not in LOAD_MODES:
                return JsonResponse({'success': False, 'message': f'不支持的装载模式: {mode}'}, status=400)

            job = start_load_pipeline(main_path, append_path, table_name, mode=mode)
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
        except LoadQueueFull as exc:
            return JsonResponse(
                {'success': False, 'message': str(exc)}, status=429,
            )
        except json.JSONDecodeError:
            return JsonResponse({'success': False, 'message': '无效的JSON请求体'}, status=400)
        except ValueError as exc:
            return JsonResponse({'success': False, 'message': str(exc)}, status=400)
        except Exception:
            logger.exception("启动装载任务时发生异常")
            return JsonResponse({'success': False, 'message': '处理失败'}, status=500)


class PendingLoadView(APIView):
    """查看并一键装载各数据集待处理的 CSV。

    URL: /api/restore/load_pending/
    GET  查询待装载数量（页面空闲时显示「待装载 N 个文件」）
    POST 把所有有待装载数据的数据集排进装载队列，立即返回，不等装载完成
    """

    def get(self, request):
        return JsonResponse({'success': True, **pending_load_summary()})

    def post(self, request):
        try:
            summary = pending_load_summary()
            if summary['total'] <= 0:
                return JsonResponse({
                    'success': True,
                    'message': '没有待装载的数据',
                    'queued': [],
                })
            queued = queue_pending_loads()
            started = [item for item in queued if item['status'] in ('running', 'queued')]
            queue_full = [item for item in queued if item['status'] == 'queue_full']
            if queue_full and not started:
                return JsonResponse({
                    'success': False,
                    'message': queue_full[0]['error'],
                    'queued': queued,
                }, status=429)
            if not started:
                return JsonResponse({
                    'success': True,
                    'message': '待装载的数据集目录不存在，已跳过',
                    'queued': queued,
                })
            tables = '、'.join(item['label'] for item in started)
            files = sum(int(item['pending_files']) for item in started)
            message = f'已排队装载 {len(started)} 个数据集（{files} 个文件）：{tables}'
            if queue_full:
                message += '；装载队列已满，其余数据集请稍后重试'
            return JsonResponse({
                'success': True,
                'message': message,
                'queued': queued,
            }, status=202)
        except Exception:
            logger.exception("发起待装载任务时发生异常")
            return JsonResponse({'success': False, 'message': '处理失败'}, status=500)
