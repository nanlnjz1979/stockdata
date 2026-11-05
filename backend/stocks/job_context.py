"""Context shared between a scheduler job and the function it invokes."""

from contextvars import ContextVar


current_task_run_id: ContextVar[object] = ContextVar(
    "current_task_run_id", default=None,
)
