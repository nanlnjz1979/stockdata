"""日志过滤器：抑制前端轮询等高频访问日志，避免刷屏。

由 settings 的 LOGGING 配置挂到 django.server（访问日志）handler 上。
"""
import logging
import re


class SuppressPollingAccessLog(logging.Filter):
    """把前端的轮询类访问日志从 Django 访问日志里过滤掉，避免刷屏。"""

    # 无条件丢弃的轮询类访问日志
    SUPPRESSED_PATHS = (
        "/api/tasks/schedules",
        "/api/tasks/monitor",
        "/api/tasks/recent",
    )
    # 仅在成功（HTTP < 400）时丢弃；失败保留，便于排查
    SUPPRESS_SUCCESS_PATHS = (
        "/api/restore/mergeItem/",
    )
    # 正则匹配（含动态路径段），命中即无条件丢弃
    SUPPRESSED_PATTERNS = (
        re.compile(r'"GET /api/stocks/update(?:/[^ ?"]+)?/status(?:[ ?"][^"]*)? HTTP/'),
    )

    def filter(self, record):
        """返回 False 表示丢弃该日志记录，True 表示保留。"""
        message = record.getMessage()
        if any(path in message for path in self.SUPPRESSED_PATHS):
            return False
        if any(path in message for path in self.SUPPRESS_SUCCESS_PATHS):
            status_code = getattr(record, 'status_code', None)
            if status_code is None:
                match = re.search(r'HTTP/\d(?:\.\d)?"\s+(\d{3})', message)
                status_code = int(match.group(1)) if match else None
            if status_code is not None and status_code < 400:
                return False
        return not any(pattern.search(message) for pattern in self.SUPPRESSED_PATTERNS)
