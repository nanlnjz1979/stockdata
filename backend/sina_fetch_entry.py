# -*- coding: utf-8 -*-
"""新浪日线抓取的子进程入口（零依赖模块，供 multiprocessing spawn 使用）。

为什么独立成顶层零依赖模块：spawn 子进程会按 pickle 引用 import 本模块；
任何项目内依赖（global_config / stocks / Django 组件）都会把整条 import
链拖进子进程，甚至触发 Django 初始化。本文件顶层只允许标准库 import，
akshare 延迟到函数内导入。

为什么存在（2026-10-28 故障复盘）：akshare 的 stock_zh_a_daily 每次调用
都新建 py_mini_racer（ctypes 内嵌 V8）实例解密新浪数据，长驻 worker 进程
跑过上千次后出现解释器递归深度被耗尽、此后所有抓取瞬间 RecursionError
的进程级故障，重启进程才恢复。该链路被隔离进子进程后，V8/ctypes 的状态
污染随子进程销毁。实测 fork 出的子进程里创建 MiniRacer 直接 SIGSEGV
（V8 不支持 fork 后初始化），因此必须用 spawn（全新解释器）。
"""


def fetch_sina_daily(kwargs):
    """在子进程里执行 akshare 新浪日线抓取。

    异常原样抛出，由 multiprocessing pickle 传回父进程后按普通抓取失败
    处理（走 _retry_wrapper 重试与 stock_zh_a_hist 降级）。
    """
    import akshare as _ak
    return _ak.stock_zh_a_daily(**kwargs)
