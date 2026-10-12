"""把恢复用 CSV 导入 ClickHouse。

从 views/restore_backup.py 抽出（该文件原本近 2000 行）。这里只管「文件 ->
ClickHouse 表」这一段：按分区上限切批、HTTP 接口导入、解析导入结果。
不涉及 HTTP 请求处理与路由。

db_config 也一并移入——它只被本模块的三个函数使用。
"""

import csv
import json
import logging
import os
import tempfile

import requests

from global_config.file_config import FileConfig

logger = logging.getLogger(__name__)


db_config = FileConfig.get('database', {})

# 如果配置为空，设置默认配置（ClickHouse默认配置）
if not db_config:
    db_config = {
        "host": "localhost",
        "port": 9000,
        "httpport": 8123,
        "user": "default",
        "password": "",
        "database": "default"
    }
    # 保存到配置文件
    FileConfig.set('database', db_config)


def _analyze_clickhouse_response(response):
    """解析 ClickHouse HTTP 导入响应，返回是否成功。

    成功/失败信息经 logger 输出。
    """

    if response.status_code == 200:
        resp_text = response.text
        
        if not resp_text or resp_text.strip() == '':
            logger.info("ClickHouse导入成功: 数据已成功插入")
            return True
        
        try:
            resp_json = json.loads(resp_text)
            if isinstance(resp_json, dict):
                if 'error' in resp_json:
                    logger.error(f"ClickHouse JSON响应错误: {resp_json['error']}")
                    return False
                rows_affected = resp_json.get('RowsAffected', 0)
                if rows_affected > 0:
                    logger.info(f"ClickHouse导入成功: 成功插入 {rows_affected} 行数据")
                    return True
                else:
                    logger.warning("ClickHouse没有导入任何数据行")
                    return False
        except json.JSONDecodeError:
            pass
        
        resp_text = resp_text.strip()
        if resp_text:
            logger.error(f"ClickHouse导入失败: {resp_text}")
            return False
        
        return True
    elif response.status_code == 400:
        error_msg = response.text
        try:
            resp_json = json.loads(response.text)
            error_msg = resp_json.get('error', error_msg)
        except json.JSONDecodeError:
            pass
        logger.error(f"ClickHouse客户端请求错误: {error_msg}")
        return False
    elif response.status_code == 500:
        error_msg = response.text
        try:
            resp_json = json.loads(response.text)
            error_msg = resp_json.get('error', error_msg)
        except json.JSONDecodeError:
            pass
        logger.error(f"ClickHouse服务器错误: {error_msg}")
        return False
    else:
        error_msg = response.text
        try:
            resp_json = json.loads(response.text)
            error_msg = resp_json.get('error', error_msg)
        except json.JSONDecodeError:
            pass
        logger.error(f"ClickHouse意外HTTP状态: {response.status_code} - {error_msg}")
        return False


def import_csv_to_database(csv_file_path, table_name, schema=None, timestamp_col='date', partition_by='DAY', delimiter=',', force_header=True, atomic=True):
    """
    将CSV文件导入到ClickHouse数据库
    
    Args:
        csv_file_path: CSV文件路径
        table_name: 表名
        schema: 列的schema定义
        timestamp_col: 时间戳列名
        partition_by: 分区方式
        delimiter: CSV分隔符
        force_header: 第一行是否为列头
        atomic: 是否原子操作
        
    Returns:
        tuple: (success, message, data)
    """
    try:
        db_host = db_config.get('host', 'localhost')
        http_port = db_config.get('httpport', 8123)
        user = db_config.get('user', 'default')
        password = db_config.get('password', '')
        database = db_config.get('database', 'default')
        
        # 使用全局join_path处理ClickHouse URL路径
        import_url = f"http://{db_host}:{http_port}/"

        if schema:
            insert_clause = f"INSERT INTO {table_name} {schema}"
        else:
            insert_clause = f"INSERT INTO {table_name}"

        sql = f"{insert_clause} SETTINGS \
            max_partitions_per_insert_block=1000, \
            format_csv_allow_double_quotes=1, \
            format_csv_delimiter=',', \
            format_csv_allow_single_quotes=0, \
            input_format_csv_skip_first_lines=1 \
            FORMAT CSV"

        logger.info(f"调用ClickHouse导入服务: {import_url}，表名: {table_name}")
        logger.info(f"执行SQL: {sql}")

        # 直接把文件对象交给 requests 流式发送，避免把整份 CSV（全量库可达数 GB）
        # 读进内存。requests 会在发送过程中分块读取该文件句柄。
        with open(csv_file_path, 'rb') as f:
            response = requests.post(
                import_url,
                params={
                    'query': sql,
                    'user': user,
                    'password': password,
                    'database': database
                },
                data=f,
                headers={
                    'Content-Type': 'text/csv'
                },
                timeout=600,
                proxies={"http": None, "https": None}
            )
        
        is_success = _analyze_clickhouse_response(response)
        if is_success:
            logger.info(f"CSV文件 {os.path.basename(csv_file_path)} 导入ClickHouse成功")
            return True, "导入成功", {"response_text": response.text}
        else:
            error_message = "导入失败: ClickHouse返回错误"
            try:
                resp_json = json.loads(response.text)
                if isinstance(resp_json, dict) and 'error' in resp_json:
                    error_message = f"导入失败: {resp_json['error']}"
                else:
                    error_message = f"导入失败: {response.text}"
            except json.JSONDecodeError:
                error_message = f"导入失败: {response.text}"
            
            logger.error(f"CSV文件导入ClickHouse失败: {response.text}")
            return False, error_message, None
            
    except requests.exceptions.ConnectionError:
        error_message = "无法连接到ClickHouse服务，请检查服务是否运行"
        logger.exception("调用ClickHouse导入服务时发生连接异常")
        return False, error_message, None
    except requests.exceptions.Timeout:
        error_message = "连接ClickHouse服务超时，请检查服务响应情况"
        logger.exception("调用ClickHouse导入服务时发生超时异常")
        return False, error_message, None
    except requests.exceptions.RequestException as e:
        logger.exception("调用ClickHouse导入服务时发生请求异常")
        return False, f"导入服务调用失败: {str(e)}", None
    except FileNotFoundError:
        error_message = f"CSV文件不存在: {csv_file_path}"
        logger.exception("找不到CSV文件")
        return False, error_message, None
    except Exception as e:
        logger.exception("处理CSV文件导入时发生异常")
        return False, f"处理失败: {str(e)}", None


def import_csv_to_database_partitioned(csv_file_path, table_name, schema=None, timestamp_col='date', partition_column='code', batch_partition_limit=500):
    """
    对按高基数维度分区的表进行分批导入，避免单次 INSERT 命中过多分区。
    当前主要用于 fq_factor 这类按 code 分区的表。
    """
    source_dir = os.path.dirname(csv_file_path) or tempfile.gettempdir()
    batch_index = 0
    imported_batches = 0
    imported_rows = 0

    def start_batch(fieldnames):
        temp_file = tempfile.NamedTemporaryFile(
            mode='w',
            encoding='utf-8',
            newline='',
            suffix='.csv',
            prefix=f'{table_name}_batch_',
            dir=source_dir,
            delete=False
        )
        writer = csv.DictWriter(temp_file, fieldnames=fieldnames)
        writer.writeheader()
        return temp_file, writer

    def flush_batch(temp_file, row_count, partition_count, current_batch_index):
        nonlocal imported_batches, imported_rows
        if not temp_file or row_count == 0:
            return True, '空批次，跳过', None

        temp_file.close()
        try:
            success, message, data = import_csv_to_database(
                csv_file_path=temp_file.name,
                table_name=table_name,
                schema=schema,
                timestamp_col=timestamp_col,
                partition_by='DAY',
                delimiter=',',
                force_header=True,
                atomic=True
            )
            if not success:
                return False, f'第 {current_batch_index} 批导入失败（{partition_count} 个分区，{row_count} 行）: {message}', None

            imported_batches += 1
            imported_rows += row_count
            logger.info(
                "分批导入成功，表名: %s，批次: %s，分区数: %s，行数: %s",
                table_name,
                current_batch_index,
                partition_count,
                row_count
            )
            return True, message, data
        finally:
            try:
                os.remove(temp_file.name)
            except OSError:
                logger.warning("删除临时分批CSV失败: %s", temp_file.name)

    with open(csv_file_path, 'r', encoding='utf-8-sig', newline='') as source_file:
        reader = csv.DictReader(source_file)
        fieldnames = reader.fieldnames

        if not fieldnames:
            return False, 'CSV 文件为空，无法分批导入', None

        if partition_column not in fieldnames:
            return False, f'CSV 缺少分区字段 {partition_column}，无法分批导入', None

        temp_file = None
        writer = None
        current_partitions = set()
        current_rows = 0
        last_partition_value = None

        try:
            for row in reader:
                if not row or not any(str(value).strip() for value in row.values()):
                    continue

                partition_value = str(row.get(partition_column) or '').strip()
                if not partition_value:
                    return False, f'存在缺少 {partition_column} 的数据行，无法分批导入', None

                if temp_file is None:
                    batch_index += 1
                    temp_file, writer = start_batch(fieldnames)

                is_new_partition = partition_value != last_partition_value
                if is_new_partition and partition_value not in current_partitions and len(current_partitions) >= batch_partition_limit:
                    success, message, data = flush_batch(temp_file, current_rows, len(current_partitions), batch_index)
                    if not success:
                        return success, message, data

                    batch_index += 1
                    temp_file, writer = start_batch(fieldnames)
                    current_partitions = set()
                    current_rows = 0

                if partition_value not in current_partitions:
                    current_partitions.add(partition_value)

                writer.writerow(row)
                current_rows += 1
                last_partition_value = partition_value

            if temp_file is not None:
                success, message, data = flush_batch(temp_file, current_rows, len(current_partitions), batch_index)
                if not success:
                    return success, message, data
        finally:
            if temp_file is not None and not temp_file.closed:
                temp_file.close()
                try:
                    os.remove(temp_file.name)
                except OSError:
                    pass

    return True, f'分批导入成功，共导入 {imported_batches} 批，{imported_rows} 行数据', {
        'batch_count': imported_batches,
        'row_count': imported_rows,
        'partition_column': partition_column,
        'batch_partition_limit': batch_partition_limit
    }
