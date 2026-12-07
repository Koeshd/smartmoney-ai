"""Run Bybit execution on the operator's computer with Railway as the signal source."""

import asyncio
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

from aiohttp import BasicAuth, ClientError, ClientSession, ClientTimeout

import bybit_demo
import bybit_live


EXECUTOR = 'https://smartmoney-ai-production-464e7808.up.railway.app/api/bybit-executor'
SNAPSHOT_MS = 8_000


def now():
    return int(time.time() * 1000)


async def check(broker, controller, live, root):
    try:
        async with controller.get(EXECUTOR, allow_redirects=False) as response:
            if response.status != 200:
                raise ValueError('controller unavailable')
            data = await response.json()
        limits = data['limits']
        if limits != live.limits:
            live.configure(limits, limits['approved'])
        received = time.monotonic()

        def permitted():
            return (data['permitted'] is True and limits['executor'] == 'local'
                    and 0 <= now() - data['at'] < SNAPSHOT_MS
                    and time.monotonic() - received < SNAPSHOT_MS / 1_000)

        paper = SimpleNamespace(enabled=limits['enabled'], active=lambda: data['selected'],
                                board=data['board'], rates=data['rate'])
        verified = bybit_demo.verified_recovery(root)
    except (ClientError, asyncio.TimeoutError, KeyError, TypeError, ValueError, ArithmeticError,
            sqlite3.Error, bybit_live.LiveError):
        # Losing the controller closes the gate for entries but never suspends a held trade.
        if live.local() is not None:
            await live.reconcile(broker, now)
        return

    try:
        await live.tick(broker, paper, now, permitted=permitted, demo_verified=verified)
    except (ClientError, asyncio.TimeoutError, KeyError, TypeError, ValueError, ArithmeticError,
            sqlite3.Error, bybit_live.LiveError):
        live.ready = False
    state = live.state()
    report = {'credentials': state['credentials'], 'ready': state['account_ready'], 'verified': verified,
              'active': state['active'] is not None, 'attempts': state['order_attempts'],
              'fee': str(live.taker)}
    async with controller.post(EXECUTOR, json=report, allow_redirects=False,
                               headers={'X-SMC50': 'bybit-executor'}) as response:
        await response.read()


async def run():
    root = Path(os.environ['SMC_LOCAL_EXECUTOR_DIR'])
    live = bybit_live.Live(root / 'smc.sqlite3')
    with closing(live.db):
        auth = BasicAuth('admin', os.environ['SMC_LOCAL_DASH_PASSWORD'], encoding='utf-8')
        timeout = ClientTimeout(total=6)
        async with ClientSession(timeout=timeout, auth=auth) as controller, ClientSession(timeout=timeout) as broker:
            while True:
                try:
                    await check(broker, controller, live, root)
                except (ClientError, asyncio.TimeoutError, KeyError, TypeError, ValueError, ArithmeticError,
                        sqlite3.Error, bybit_live.LiveError):
                    live.ready = False
                await asyncio.sleep(2)


if __name__ == '__main__':
    asyncio.run(run())
