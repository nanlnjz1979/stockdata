import json
import uuid
import logging
from typing import Any, Dict, List, Optional, Union
from abc import ABC, abstractmethod

logger = logging.getLogger(__name__)


def active_codes(orm, task_type: str) -> set:
    """队列里「待处理/处理中」任务已覆盖的代码集合，供 generate 去重。

    按解析后的 ``code`` 比对而不是按整串参数：区间/模式变化时同一只股票仍应视为
    已在队列中，否则重复入队会把同一只股票抓两遍。
    """
    codes = set()
    if orm is None or not hasattr(orm, "list_tasks"):
        return codes
    for status in ("待处理", "处理中"):
        try:
            items = orm.list_tasks(status=status, task_type=task_type, limit=100000) or []
        except Exception as exc:
            logger.warning("查询队列失败 type=%s status=%s error=%s", task_type, status, exc)
            continue
        for item in items:
            try:
                params = json.loads(item.get("task_params") or "{}")
            except Exception:
                continue
            code = params.get("code") if isinstance(params, dict) else None
            if code:
                codes.add(str(code))
    return codes


class BaseTask(ABC):
    """
    抽象基础任务类（面向任务 ORM 的适配器，当前实现为 SQLite 的 QtasksOrm）：
    - 生成任务：通过“ORM对象”的方法写入 tasks 表
      期望 ORM 对象至少实现：
        * insert_task(task_id, task_type, task_desc, task_params, priority, status)
        * update_task_status(task_id, status)
    - 运行任务：默认流程更新任务状态（待处理→处理中→成功/失败）
    子类必须实现 `run()` 执行具体逻辑。

    生命周期：task_id 在 generate() 前为 None；params_str 始终为 JSON 字符串。
    """

    def __init__(
        self,
        orm = None,
        task_type: str = "",
        task_desc: str = "",
        params: Optional[Union[Dict[str, Any], str]] = None,
        priority: int = 0,
    ) -> None:
        self.orm = orm
        self.task_type = task_type
        self.task_desc = task_desc
        self.params_str = self._ensure_json_str(params)
        self.priority = priority
        self.task_id: Optional[str] = None

    @staticmethod
    def _ensure_json_str(params: Optional[Union[Dict[str, Any], str]]) -> str:
        """把任务参数统一规整为 JSON 字符串，供 ORM 原样入库。

        - None -> "{}"；dict -> 直接序列化；
        - 字符串先尝试解析为 JSON；解析成非对象（裸字符串/数字等）时包成 {"value": ...}；
        - 任何异常都兜底为合法 JSON，保证返回的一定是可入库的字符串。
        """
        if params is None:
            return "{}"
        if isinstance(params, dict):
            try:
                return json.dumps(params, ensure_ascii=False)
            except Exception:
                return "{}"
        # 字符串尝试解析为 JSON，若失败则包裹为 {"value": ...}
        try:
            parsed = json.loads(params)
            if isinstance(parsed, dict):
                return json.dumps(parsed, ensure_ascii=False)
            return json.dumps({"value": parsed}, ensure_ascii=False)
        except Exception:
            return json.dumps({"value": params}, ensure_ascii=False)

    def generate(self) -> str:
        """生成任务记录，状态初始化为“待处理”，返回 task_id。"""
        self.task_id = uuid.uuid4().hex
        if not hasattr(self.orm, 'insert_task'):
            raise AttributeError(
                'ORM对象需实现 insert_task(task_id, task_type, task_desc, task_params, priority, status)'
            )
        # 去重不在本方法内做：调用方若需避免重复入队（相同 task_type/task_params），
        # 应在调用 generate() 前自行比对队列中已有的任务。

        try:
            self.orm.insert_task(
                self.task_id,
                self.task_type,
                self.task_desc,
                self.params_str,
                int(self.priority or 0),
                "待处理",
            )
            logger.debug("生成任务: %s (%s)", self.task_id, self.task_type)
            return self.task_id
        except Exception as e:
            logger.exception("生成任务失败: %s", e)
            raise

    # 最近一次执行失败的原因。run() 返回 False 时由具体任务写入，
    # 队列消费端会把它落到任务表的 error_message，界面上才看得到「为什么失败」。
    last_error: str = ''

    def record_error(self, message: str) -> None:
        """记录本次执行的失败原因。"""
        text = str(message or '').strip()
        if text:
            self.last_error = text[:2000]

    def execute(self) -> bool:
        """
        执行任务：
        - 若未生成则先生成任务（状态=待处理）
        - 更新状态为“处理中”，执行 `run()`
        - 根据结果更新为“成功”或“失败”
        返回布尔值表示成功/失败。
        """
        if not self.task_id:
            self.generate()
        # 进入处理中
        if hasattr(self.orm, 'update_task_status'):
            try:
                self.orm.update_task_status(self.task_id, "处理中")
            except Exception:
                pass
        try:
            ok = self.run()
        except Exception as exc:
            logger.exception("任务执行异常: %s", exc)
            if hasattr(self.orm, 'update_task_status'):
                try:
                    self.orm.update_task_status(self.task_id, "失败")
                except Exception:
                    pass
            return False
        if hasattr(self.orm, 'update_task_status'):
            try:
                self.orm.update_task_status(self.task_id, "成功" if ok else "失败")
            except Exception:
                pass
        return bool(ok)

    @abstractmethod
    def run(self) -> bool:
        """
        子类需要实现具体执行逻辑。
        返回 True 表示成功，False 表示失败。
        """
        raise NotImplementedError

    @classmethod
    def finalize(cls, stats: Optional[Dict[str, Any]] = None,
                 task_ids: Optional[List[str]] = None) -> Optional[str]:
        """队列把本类型的任务跑空后调用一次，返回可读的结果说明（默认不做事）。

        有些链路是「逐只任务抓取 → 整目录批量装载」：装载针对整个目录，放进单个
        任务里会重复执行 N 次，只能等队列跑空再做。需要收尾的任务类覆写本方法，
        队列消费端在最后一个工作线程退出时按任务类型各调一次。
        """
        return None
