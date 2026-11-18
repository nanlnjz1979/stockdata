"""任务参数的稳定比较键。

同一只股票的同一段区间，参数 JSON 的字段顺序、``adjust`` 取值都可能不同，
但业务上应当视为「同一件事」。去重、查重都依赖一个稳定的键，否则：

- 生成阶段把「已有任务」判成「新任务」，同一天生成多条重复任务；
- 重试时新旧任务对不上，重复任务越滚越多。

因此把比较键的计算收口到这里，各调用方共用一份实现。
"""

from __future__ import annotations

import json
from typing import Any

# 增量任务只抓不复权行情，历史任务里可能带 adjust=all/qfq/hfq。
# 归一成空串，防止旧任务与新任务被当成不同参数。
_ADJUST_NEUTRAL = ''


def normalize_params(params: Any) -> Any:
    """把任务参数归一成可比较的结构。"""
    if isinstance(params, str):
        try:
            params = json.loads(params)
        except Exception:
            return params
    if isinstance(params, dict):
        params = dict(params)
        if 'adjust' in params:
            params['adjust'] = _ADJUST_NEUTRAL
    return params


def task_params_key(params: Any) -> str:
    """返回任务参数的稳定比较键（JSON 文本，字段已排序）。

    参数不是合法 JSON 对象时退化为原字符串——宁可把两个不同的坏参数
    当成不同（多生成一条任务），也不要把两个不同的任务当成同一个
    （漏掉真正需要执行的任务）。
    """
    normalized = normalize_params(params)
    try:
        return json.dumps(normalized or {}, ensure_ascii=False, sort_keys=True)
    except Exception:
        return str(normalized)
