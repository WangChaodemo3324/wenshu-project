"""CLI 统一事件循环入口，兼容 Windows 的 psycopg 异步连接。"""
from __future__ import annotations

import asyncio
import sys


def run_async(coroutine):
    if sys.platform == "win32":
        # psycopg 需要支持 add_reader/add_writer 的 SelectorEventLoop。
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coroutine)
