from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from typing import Dict, Optional

import aiohttp
import websockets

from .fsm import BBO

logger = logging.getLogger("path1.feeds")

HL_WS_URL = "wss://api.hyperliquid.xyz/ws"
LIGHTER_REST_BASE = "https://mainnet.zklighter.elliot.ai"
LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"


@dataclass(frozen=True)
class LighterMarketSpec:
    market_id: int
    symbol: str
    size_decimals: int
    price_decimals: int


async def fetch_lighter_market_spec(symbol: str) -> LighterMarketSpec:
    """从 Lighter REST 动态解析 market_id 与精度，严禁硬编码。"""
    url = f"{LIGHTER_REST_BASE}/api/v1/orderBookDetails"
    async with aiohttp.ClientSession() as session:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            resp.raise_for_status()
            payload = await resp.json()

    details = payload.get("order_book_details") or payload.get("data") or []
    target = symbol.upper()
    for item in details:
        if str(item.get("symbol", "")).upper() == target:
            return LighterMarketSpec(
                market_id=int(item["market_id"]),
                symbol=target,
                size_decimals=int(item.get("supported_size_decimals", item.get("size_decimals", 4))),
                price_decimals=int(item.get("supported_price_decimals", item.get("price_decimals", 2))),
            )
    raise RuntimeError(f"Lighter /api/v1/orderBookDetails 未找到标的: {symbol}")


class DualBookFeed:
    """维护 Entropy (io:{symbol}) 与 Lighter ({symbol}) 的最新 BBO 与健康状态。"""

    def __init__(self, symbol: str, lighter_spec: LighterMarketSpec) -> None:
        self.symbol = symbol.upper()
        self.entropy_coin = f"io:{self.symbol}"
        self.lighter_spec = lighter_spec

        self.entropy_bbo: Optional[BBO] = None
        self.lighter_bbo: Optional[BBO] = None

        self._entropy_connected = False
        self._lighter_connected = False
        self._stop_event = asyncio.Event()

        self._lighter_bids: Dict[float, float] = {}
        self._lighter_asks: Dict[float, float] = {}

    @property
    def ws_healthy(self) -> bool:
        return self._entropy_connected and self._lighter_connected

    def stop(self) -> None:
        self._stop_event.set()

    async def run(self) -> None:
        await asyncio.gather(
            self._run_entropy_ws(),
            self._run_lighter_ws(),
        )

    async def _run_entropy_ws(self) -> None:
        backoff = 1.0
        while not self._stop_event.is_set():
            try:
                async with websockets.connect(
                    HL_WS_URL, ping_interval=20, ping_timeout=10, max_size=2**22
                ) as ws:
                    sub = {
                        "method": "subscribe",
                        "subscription": {"type": "l2Book", "coin": self.entropy_coin},
                    }
                    await ws.send(json.dumps(sub))
                    self._entropy_connected = True
                    backoff = 1.0
                    logger.info("Entropy WS 已连接并订阅 %s", self.entropy_coin)

                    async for raw in ws:
                        if self._stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        if msg.get("channel") != "l2Book":
                            continue
                        data = msg.get("data") or {}
                        levels = data.get("levels")
                        if not levels or len(levels) < 2 or not levels[0] or not levels[1]:
                            continue
                        self.entropy_bbo = BBO(
                            bid=float(levels[0][0]["px"]),
                            ask=float(levels[1][0]["px"]),
                            ts_ms=time.time() * 1000.0,
                        )

                    if not self._stop_event.is_set():
                        self._entropy_connected = False
                        logger.warning("Entropy WS 对端正常关闭 (clean close)，1.0s 后重连")
                        await asyncio.sleep(1.0)
            except Exception as exc:
                self._entropy_connected = False
                logger.warning("Entropy WS 断开 (%s)，%.1fs 后重连", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 15.0)

    async def _run_lighter_ws(self) -> None:
        backoff = 1.0
        channel = f"order_book/{self.lighter_spec.market_id}"
        while not self._stop_event.is_set():
            try:
                self._lighter_bids.clear()
                self._lighter_asks.clear()
                async with websockets.connect(
                    LIGHTER_WS_URL, ping_interval=20, ping_timeout=10, max_size=2**22
                ) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "channel": channel}))
                    self._lighter_connected = True
                    backoff = 1.0
                    logger.info("Lighter WS 已连接并订阅 %s (%s)", channel, self.lighter_spec.symbol)

                    async for raw in ws:
                        if self._stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        book = msg.get("order_book")
                        if not book:
                            continue
                        self._apply_lighter_delta(book)
                        if self._lighter_bids and self._lighter_asks:
                            self.lighter_bbo = BBO(
                                bid=max(self._lighter_bids.keys()),
                                ask=min(self._lighter_asks.keys()),
                                ts_ms=time.time() * 1000.0,
                            )

                    if not self._stop_event.is_set():
                        self._lighter_connected = False
                        logger.warning("Lighter WS 对端正常关闭 (clean close)，1.0s 后重连")
                        await asyncio.sleep(1.0)
            except Exception as exc:
                self._lighter_connected = False
                logger.warning("Lighter WS 断开 (%s)，%.1fs 后重连", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 15.0)

    def _apply_lighter_delta(self, book: dict) -> None:
        for side_key, side_map in (("bids", self._lighter_bids), ("asks", self._lighter_asks)):
            for level in book.get(side_key, []):
                px = float(level["price"])
                sz = float(level["size"])
                if sz <= 0.0:
                    side_map.pop(px, None)
                else:
                    side_map[px] = sz
