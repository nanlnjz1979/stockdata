"""日常维护任务的调度入口：申万行业分类。

这条链路原先只有界面上的手动按钮，没人点就一直用旧数据。调度器在**线程池**里
执行任务，所以这里写成同步函数：跑完才返回，用返回字符串报告结果——与
``auto_publish_job`` 的约定一致（失败返回 ``failed: ...``，调度器据此把 TaskRun
记为失败；跳过返回 ``skipped: ...``）。

财务数据与指数成份已改成队列任务（``FinancialDataTask`` /
``IndexComponentsTask``），由配置型计划 ``CFG_*`` 生成逐只任务入队，不再从这里
起线程——这两条链路曾经是「后台线程 + 内存进度字典」，跑没跑完只有页面知道，
任务队列与「计划任务」页都看不见。

频率：行业分类偶尔调整，任务内部只在周六真跑，工作日直接 noop——调度器只支持
daily，用任务内判断代替 weekly，与复权因子任务同一套做法。
"""

import logging
from datetime import datetime

logger = logging.getLogger(__name__)


def _is_saturday(now=None):
    """周六才做「变动很少」的同步；其余日期直接跳过。"""
    now = now or datetime.now()
    return now.weekday() == 5


def sw_classification_job(only_on_saturday=True):
    """申万行业分类 + 三级行业成分股同步。

    两步是有顺序的：成分股同步依赖 ``sw_industry_data`` 里的三级行业清单，
    分类没更新就取不到新行业的成分股。
    """
    from views.sw_industry_api import SWIndustryDataAPI, SWIndustryStocksSyncAPI

    if only_on_saturday and not _is_saturday():
        return 'skipped: 申万分类只在周六同步'

    generate = SWIndustryDataAPI().post(None)
    if getattr(generate, 'status_code', 500) >= 400:
        detail = (getattr(generate, 'data', None) or {}).get('message', '')
        return f'failed: 申万行业分类更新失败：{detail}'

    sync = SWIndustryStocksSyncAPI().post(None)
    if getattr(sync, 'status_code', 500) >= 400:
        detail = (getattr(sync, 'data', None) or {}).get('message', '')
        return f'failed: 申万三级成分股同步失败：{detail}'

    payload = (getattr(sync, 'data', None) or {}).get('data') or {}
    return (
        f'done: 申万分类与成分股已更新，写入 {payload.get("stock_count", 0)} 条，'
        f'空成分行业 {payload.get("empty_count", 0)} 个'
    )
