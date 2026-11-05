"""配置型计划（CFG_*）的定义与读写。

## 为什么单独一个模块

「计划任务」页（读写）与调度器（执行）都要碰同一组数据。此前定义散在 MongoDB
的 schedule_configs 集合里，由
``stocks/tasks/scheduler.py`` 复制一份到 ScheduledJob 表；两个页面各读一边，
改完不点「立即生效」就按旧时间跑。现在定义只存在 ScheduledJob 表，读写逻辑收
在这里，避免三处各写一份解析规则。

## 命名约定

``ScheduledJob.name`` 是唯一键，配置型计划统一用 ``CFG_<配置ID>``；对外接口
（前端、run_config_job 的 args）只用 ``<配置ID>``，前缀由本模块负责加/去。
"""

import json
import logging
from datetime import datetime, timedelta
from typing import Dict, Iterable, List, Optional, Tuple

from django.conf import settings
from django.utils import timezone

from stocks.models import ScheduledJob

logger = logging.getLogger(__name__)

CFG_PREFIX = "CFG_"
# 配置型计划统一由这个函数执行：它从 ScheduledJob.params 取参数，再按配置 ID
# 生成对应的数据更新任务（入队，不直接跑）。
CONFIG_FUNC = "stocks.tasks.scheduler.run_config_job"

# 首次安装使用的默认配置。
# 与原先 GlobalConfig.DEFAULT_SCHEDULE_CONFIGS 一一对应，只多了一个 title——
# 原集合里的 name 是「计划任务」页的名称列，task_desc 则是写进任务记录的描述，
# 两者在 INDEX_Update 上并不相同，合并成一列会丢信息。
# 龙虎榜（LHB_InstituteTrack）已于 2026-10-20 随该功能整体下线，不再有默认项。
DEFAULT_CONFIGS = {
    # 全市场日终快照：一次分页请求替代约 5400 个逐股请求，15:45 生成一条任务。
    # 16:30 的 STOCK_Update 保持开启做逐股兜底；两者是「主路径 + 兜底」的关系，
    # 快照失败不会让当天缺日，只是任务数回到原来的量级。
    # 15:45 是候选时间：实测 2026-11-03 东财收盘数据在 15:31–15:34 定型，
    # 留出余量即可，不要早于 15:40（见 stocks/spot_snapshot.STABLE_TIME）。
    "SPOT_SNAPSHOT_Update": {
        "title": "全市场日终快照",
        "task_desc": "全市场日终快照（分页快照替代逐股抓取）",
        "params": "{}",
        "schedule_time": "15:45",
        "enabled": True,
    },
    "STOCK_Update": {
        "title": "更新新每日股票数据",
        "task_desc": "更新新每日股票数据",
        "params": '{"market":"CN","adjust":""}',
        "schedule_time": "16:30",
        "enabled": True,
    },
    "INDEX_Update": {
        "title": "更新指数日线",
        "task_desc": "把指数日线增量写入 index_daily",
        "params": "{}",
        "schedule_time": "16:40",
        "enabled": True,
    },
    # ETF 与指数日线同一套模式：生成任务入队，由队列逐只抓取直写 ClickHouse。
    # 原先是一条独立的 ETF_DAILY_SYNC 内置计划（直接跑采集线程），迁移 0012 已删。
    "ETF_Update": {
        "title": "更新 ETF 日线",
        "task_desc": "把 ETF 日线增量写入 etf_daily",
        "params": "{}",
        "schedule_time": "18:30",
        "enabled": True,
    },
    # 复权因子只在除权日变化，任务生成阶段会在非周六且因子未过期时直接返回 0 条。
    "ADJUST_FACTOR_Update": {
        "title": "刷新复权因子",
        "task_desc": "重抓全部股票的前/后复权因子",
        "params": "{}",
        "schedule_time": "19:00",
        "enabled": True,
    },
    # 财务数据：**手动触发**，不做每日调度。
    # 财务一季才更新一次；而且增量判定已改为「本地最新报告期落后于新浪最新
    # 报告期」，首次全量下载后每天 20:00 的任务必然生成 0 条，留着只会让人
    # 误以为在跑。界面「财务数据更新」卡片提供增量刷新与全量重抓两个入口。
    "FINANCIAL_DATA_Update": {
        "title": "更新财务数据",
        "task_desc": "逐只抓取财务数据写 CSV，队列跑空后装载进 stock_fin（手动触发）",
        "params": '{"mode":"incremental"}',
        "schedule_time": "20:00",
        "enabled": False,
    },
    # 成份股半年调样一次，天天全量重抓没有意义：非周六不生成任务。
    "INDEX_COMPONENTS_Update": {
        "title": "更新指数成份",
        "task_desc": "逐指数抓取成份股写 CSV，队列跑空后装载进 stock_index",
        "params": '{"mode":"refresh"}',
        "schedule_time": "20:30",
        "enabled": True,
    },
}


def job_name(config_id: str) -> str:
    """配置 ID -> ScheduledJob.name。"""
    return CFG_PREFIX + str(config_id).strip()


def as_bool(value) -> bool:
    """把历史的 1/0、JSON 的 "false" 等写法统一成 bool。

    直接 bool("0") 会得到 True——旧库里存的是数字 1/0，前端提交的可能是字符串，
    这个坑值得单独一个函数挡掉。
    """
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "t", "yes", "y")
    return bool(value)


def config_id_of(name: str) -> Optional[str]:
    """ScheduledJob.name -> 配置 ID；非 CFG_ 前缀返回 None。"""
    if not name or not name.startswith(CFG_PREFIX):
        return None
    return name[len(CFG_PREFIX):]


def _local_naive(moment: datetime) -> datetime:
    """统一成本地时区、且与 USE_TZ 一致的时间表示。

    项目 USE_TZ=False，库里存的是 naive 本地时间；但调用方可能传带时区的
    datetime（如 ISO 字符串）。两者混存会让后面的比较直接抛
    "can't compare offset-naive and offset-aware datetimes"。
    """
    if settings.USE_TZ:
        return moment if timezone.is_aware(moment) else timezone.make_aware(moment)
    return timezone.make_naive(moment) if timezone.is_aware(moment) else moment


def parse_schedule_time(value) -> Tuple[datetime, str, int]:
    """解析 schedule_time，返回 (next_run, schedule_type, repeats)。

    支持三种写法，与「计划任务」页的输入框一致：

    - ``HH:MM`` / ``HH:MM:SS`` / ``1970-01-01 HH:MM:SS``：每日固定时间；
    - 具体 datetime：一次性任务；
    - 空值或无法识别：一分钟后执行一次（宁可跑一次，也不要静默不跑）。
    """
    from stocks.scheduler_light import compute_next_run_for_daily

    if value is None or str(value).strip() == "":
        return timezone.now() + timedelta(minutes=1), "once", 1

    # datetime 对象（PUT 里可能直接传过来）
    if hasattr(value, "strftime"):
        moment = _local_naive(value)
        if moment.date() == datetime(1970, 1, 1).date():
            return compute_next_run_for_daily(moment.strftime("%H:%M:%S")), "daily", -1
        return moment, "once", 1

    text = str(value).strip()
    if text.startswith("1970-01-01 "):
        text = text.split(" ", 1)[1]
    if ":" in text and len(text) in (5, 8):
        hhmmss = text if len(text) == 8 else text + ":00"
        return compute_next_run_for_daily(hhmmss), "daily", -1

    return timezone.now() + timedelta(minutes=1), "once", 1


def format_schedule_time(job: ScheduledJob) -> str:
    """把 next_run 还原成页面上的 schedule_time 写法。

    只存 next_run 不存原始字符串：两者是同一个事实，存两份迟早对不上。每日计划
    显示 ``HH:MM``，一次性计划显示完整日期时间。
    """
    if job.next_run is None:
        return ""
    if job.schedule_type == "once":
        return job.next_run.strftime("%Y-%m-%d %H:%M:%S")
    return job.next_run.strftime("%H:%M")


def _schedule_time_text(parsed: Tuple[datetime, str, int]) -> str:
    """从 parse_schedule_time 的结果取出可持久化的固定时刻。

    只有每日计划有固定时刻；一次性计划留空，调度器靠 next_run 推进。
    """
    next_run, schedule_type, _ = parsed
    if schedule_type == "daily" and next_run is not None:
        return next_run.strftime("%H:%M:%S")
    return ""


def seed_defaults() -> int:
    """确保默认的配置型计划存在，返回新建条数。

    已存在的行只补空字段（title/task_desc/params/schedule_time）——从 MongoDB
    时代升级上来的库里，这几列是空的，而它们恰恰是执行时必需的参数；但不动用户
    改过的调度时间与启停状态。
    """
    created = 0
    for config_id, cfg in DEFAULT_CONFIGS.items():
        parsed = parse_schedule_time(cfg["schedule_time"])
        next_run, schedule_type, repeats = parsed
        job, is_new = ScheduledJob.objects.get_or_create(
            name=job_name(config_id),
            defaults={
                "func": CONFIG_FUNC,
                "args": json.dumps([config_id], ensure_ascii=False),
                "schedule_type": schedule_type,
                "schedule_time": _schedule_time_text(parsed),
                "next_run": next_run,
                "repeats": repeats,
                "enabled": bool(cfg["enabled"]),
                "title": cfg["title"],
                "task_desc": cfg["task_desc"],
                "params": cfg["params"],
            },
        )
        if is_new:
            created += 1
            continue
        patch = {
            field: cfg[field]
            for field in ("title", "task_desc", "params")
            if not getattr(job, field) and cfg.get(field)
        }
        if not job.schedule_time:
            # 老库迁移上来的行没有固定时刻，按当前 next_run 的时分补，保证不改变
            # 下一次执行时间；用户改过的时间不会被覆盖。
            patch["schedule_time"] = (
                job.next_run.strftime("%H:%M:%S")
                if job.next_run is not None and job.schedule_type == "daily"
                else _schedule_time_text(parsed)
            )
        if patch:
            ScheduledJob.objects.filter(pk=job.pk).update(**patch)
    return created


def list_configs() -> List[Dict]:
    """列出所有配置型计划，字段与前端表格一一对应。"""
    items = []
    for job in ScheduledJob.objects.filter(name__startswith=CFG_PREFIX).order_by("name"):
        items.append({
            "id": config_id_of(job.name),
            "name": job.title,
            "task_desc": job.task_desc,
            "params": job.params,
            "schedule_time": format_schedule_time(job),
            "enabled": job.enabled,
            "next_run": job.next_run.isoformat() if job.next_run else None,
            "last_run": job.last_run.isoformat() if job.last_run else None,
        })
    return items


def _next_run_after_save(job: Optional[ScheduledJob], parsed) -> datetime:
    """保存时决定 next_run：时刻没变就保留原值。

    整表保存会重算每一行的 next_run。若无条件按「下一个该时刻」重算，一条本该
    补跑的任务（进程停机错过触发，next_run 已过期）会被直接推到明天，白白丢掉
    一次执行。只有用户真的改了时刻才重排。
    """
    next_run, schedule_type, _ = parsed
    if job is not None and job.next_run is not None and job.schedule_type == schedule_type:
        same_time = job.next_run.strftime("%H:%M") == next_run.strftime("%H:%M")
        if same_time:
            return job.next_run
    return next_run


def save_configs(items: Iterable[Dict]) -> int:
    """覆盖保存配置型计划，返回实际写入条数。

    先逐条 upsert、最后再删除不在本次提交里的 CFG_* 行：中途失败时旧配置仍然
    完整，不会出现「删了一半」的状态。
    """
    saved = 0
    kept_names = []
    for item in items:
        config_id = str(item.get("id") or "").strip()
        if not config_id:
            continue
        name = job_name(config_id)
        parsed = parse_schedule_time(item.get("schedule_time"))
        existing = ScheduledJob.objects.filter(name=name).first()
        ScheduledJob.objects.update_or_create(
            name=name,
            defaults={
                "func": CONFIG_FUNC,
                "args": json.dumps([config_id], ensure_ascii=False),
                "schedule_type": parsed[1],
                "schedule_time": _schedule_time_text(parsed),
                "next_run": _next_run_after_save(existing, parsed),
                "repeats": parsed[2],
                "enabled": as_bool(item.get("enabled")),
                "title": item.get("name") or "",
                "task_desc": item.get("task_desc") or "",
                "params": item.get("params") or "",
            },
        )
        kept_names.append(name)
        saved += 1

    ScheduledJob.objects.filter(name__startswith=CFG_PREFIX).exclude(
        name__in=kept_names
    ).delete()
    return saved


def execution_context(config_id: str) -> Optional[Tuple[Dict, str]]:
    """执行时取 (params, task_desc)；配置不存在返回 None。

    参数是本表里的 JSON 文本。坏 JSON 记一条 warning 后按空参数执行——任务本身
    通常有默认值，比整条计划停摆要好，但日志里必须留下痕迹。
    """
    job = ScheduledJob.objects.filter(name=job_name(config_id)).first()
    if job is None:
        return None
    params = {}
    if job.params and job.params.strip():
        try:
            loaded = json.loads(job.params)
        except ValueError:
            logger.warning("[调度任务] 配置 %s 的 params 不是合法 JSON，按空参数执行", config_id)
        else:
            if isinstance(loaded, dict):
                params = loaded
    return params, (job.task_desc or job.title or config_id)
