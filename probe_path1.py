"""路径 1 延迟与滑点探针（默认 DRY_RUN=True；显式授权且密钥齐全时才允许小额实盘成本测试）。"""

import argparse
import asyncio
import csv
import json
import os
import sys
import threading
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import websockets

# 默认保持 DRY_RUN=True；实盘需同时满足 ALLOW_LIVE=True、传入 --live 且环境变量 PERPDEX_DRY_RUN=false
DRY_RUN = True
ALLOW_LIVE = True
MAX_NOTIONAL_USD = 50.0
DEFAULT_ENTROPY_ROUNDS = 50
DEFAULT_LIGHTER_PAIRS = 20

DRY_OUT_CSV = Path("probe_results.csv")
DRY_OUT_META = Path("probe_results.meta.json")

DEFAULT_ENTROPY_COIN = "io:MU"
DEFAULT_LIGHTER_SYMBOL = "MU"
DEFAULT_LIGHTER_REST_URL = "https://mainnet.zklighter.elliot.ai"
DEFAULT_LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"


@dataclass
class LighterMarketSpec:
    market_id: int
    symbol: str
    size_decimals: int
    price_decimals: int


@dataclass
class ProbeRecord:
    venue: str
    account_tier: str
    symbol: str
    action: str                  # POST_ONLY_PLACE | POST_ONLY_CANCEL | IOC_BUY | IOC_SELL | IOC_FLATTEN
    ts_send_ns: int
    ts_ack_ns: int               # 端到端完成时刻（HL 为挂/撤确认；Lighter 为成交回报到达）
    latency_ms: float            # (ts_ack_ns - ts_send_ns) / 1e6
    submit_ack_ms: float | None  # Lighter 专用：create_order 提交回执耗时
    ref_bbo_px: float            # 发单瞬间本地看到的对价 (买看 ask1, 卖看 bid1)
    fill_px: float | None        # 实际成交均价 (挂撤探针为 None)
    fill_qty: float | None       # 实际成交数量
    slippage_bps: float | None
    status: str


def calc_slippage_bps(side: str, ref_px: float, fill_px: float | None) -> float | None:
    """正值表示不利滑点（买贵了/卖便宜了），负值表示价格改善。"""
    if fill_px is None or ref_px <= 0:
        return None
    if side == "BUY":
        return (fill_px - ref_px) / ref_px * 10000.0
    return (ref_px - fill_px) / ref_px * 10000.0


def _require_live_env() -> dict[str, Any]:
    """仅从进程环境变量读取实盘所需配置；缺任一项或格式非法直接报错退出，绝不打印私钥。"""
    required = [
        "HL_ACCOUNT_ADDRESS",
        "HL_SECRET_KEY",
        "LIGHTER_ACCOUNT_INDEX",
        "LIGHTER_API_KEY_INDEX",
        "LIGHTER_API_PRIVATE_KEY",
    ]
    missing = [k for k in required if not os.environ.get(k, "").strip()]
    if missing:
        raise RuntimeError(f"实盘模式缺少必要环境变量: {', '.join(missing)}（拒绝发单并退出）")

    try:
        acc_idx = int(os.environ["LIGHTER_ACCOUNT_INDEX"].strip())
        key_idx = int(os.environ["LIGHTER_API_KEY_INDEX"].strip())
    except ValueError as e:
        raise RuntimeError("LIGHTER_ACCOUNT_INDEX 或 LIGHTER_API_KEY_INDEX 必须为整数") from e

    if not (4 <= key_idx <= 254):
        raise RuntimeError(f"LIGHTER_API_KEY_INDEX 必须在 4–254 之间，当前为 {key_idx}")

    return {
        "hl_account_address": os.environ["HL_ACCOUNT_ADDRESS"].strip(),
        "hl_secret_key": os.environ["HL_SECRET_KEY"].strip(),
        "lighter_url": os.environ.get("LIGHTER_URL", DEFAULT_LIGHTER_REST_URL).strip().rstrip("/"),
        "lighter_account_index": acc_idx,
        "lighter_api_key_index": key_idx,
        "lighter_api_private_key": os.environ["LIGHTER_API_PRIVATE_KEY"].strip(),
    }


# ==============================================================================
# 1. Hyperliquid / Entropy (HIP-3) 客户端与探针
# ==============================================================================

def build_hl_clients(coin: str, live: bool, env_cfg: dict[str, Any] | None = None):
    """初始化 Hyperliquid 公开 Info；仅在 live=True 时初始化带 API wallet 的 Exchange。"""
    from hyperliquid.info import Info
    from hyperliquid.utils import constants

    dex = coin.split(":", 1)[0] if ":" in coin else ""
    perp_dexs = [dex] if dex else [""]
    hl_info = Info(constants.MAINNET_API_URL, skip_ws=True, perp_dexs=perp_dexs)

    if hasattr(hl_info, "name_to_coin") and coin not in hl_info.name_to_coin:
        raise RuntimeError(f"Hyperliquid 主网 dex='{dex}' 元数据中无法解析标的 '{coin}'")

    snap = hl_info.l2_snapshot(coin)
    levels = snap.get("levels", [[], []]) if isinstance(snap, dict) else [[], []]
    if not levels or not levels[0] or not levels[1]:
        raise RuntimeError(f"Hyperliquid '{coin}' 盘口为空")

    hl_exchange = None
    if live:
        assert env_cfg is not None
        from eth_account import Account
        from hyperliquid.exchange import Exchange

        wallet = Account.from_key(env_cfg["hl_secret_key"])
        account_address = env_cfg["hl_account_address"]
        if wallet.address.lower() == account_address.lower():
            raise RuntimeError(
                "HL_ACCOUNT_ADDRESS 不能与 HL_SECRET_KEY (API wallet) 派生地址相同，"
                "请填写主账户或子账户地址"
            )
        hl_exchange = Exchange(
            wallet,
            base_url=constants.MAINNET_API_URL,
            account_address=account_address,
            perp_dexs=perp_dexs,
        )
    return hl_exchange, hl_info


def _parse_hl_order_response(resp: Any) -> tuple[int | None, str, float | None, float | None]:
    """安全解析 Hyperliquid 下单回执，返回 (resting_oid, status, filled_px, filled_qty)。"""
    if not isinstance(resp, dict) or resp.get("status") != "ok":
        return None, f"ERR:{resp.get('response', resp) if isinstance(resp, dict) else resp}", None, None
    statuses = resp.get("response", {}).get("data", {}).get("statuses", [])
    if not statuses or not isinstance(statuses[0], dict):
        return None, "ERR:empty_statuses", None, None

    st0 = statuses[0]
    if "resting" in st0 and isinstance(st0["resting"], dict) and "oid" in st0["resting"]:
        return int(st0["resting"]["oid"]), "OK_RESTING", None, None
    if "filled" in st0 and isinstance(st0["filled"], dict):
        f_px = float(st0["filled"]["avgPx"]) if st0["filled"].get("avgPx") is not None else None
        f_sz = float(st0["filled"]["totalSz"]) if st0["filled"].get("totalSz") is not None else None
        return None, "UNEXPECTED_FILLED", f_px, f_sz
    if "error" in st0:
        return None, f"REJECTED:{st0['error']}", None, None
    return None, f"UNKNOWN:{st0}", None, None


def probe_entropy_post_only(
    hl_exchange,
    hl_info,
    coin: str = DEFAULT_ENTROPY_COIN,
    rounds: int = DEFAULT_ENTROPY_ROUNDS,
    dry_run: bool = True,
) -> list[ProbeRecord]:
    """测试 Entropy (Hyperliquid HIP-3) 盘口外 -5% Post-Only (Alo) 挂撤延迟，单笔最多 MAX_NOTIONAL_USD。"""
    records: list[ProbeRecord] = []
    for i in range(rounds):
        l2 = hl_info.l2_snapshot(coin)
        bid1 = float(l2["levels"][0][0]["px"])
        safe_px = round(bid1 * 0.95, 2)
        sz = round(MAX_NOTIONAL_USD / safe_px, 2)

        t1 = time.time_ns()
        if dry_run:
            time.sleep(0.04)
            oid: int | None = i
            status, fill_px, fill_qty = "DRY_OK", None, None
        else:
            resp = hl_exchange.order(coin, True, sz, safe_px, {"limit": {"tif": "Alo"}})
            oid, status, fill_px, fill_qty = _parse_hl_order_response(resp)
        t2 = time.time_ns()

        records.append(ProbeRecord(
            venue="entropy_hl", account_tier="hip3", symbol=coin,
            action="POST_ONLY_PLACE", ts_send_ns=t1, ts_ack_ns=t2,
            latency_ms=(t2 - t1) / 1e6, submit_ack_ms=None,
            ref_bbo_px=bid1, fill_px=fill_px, fill_qty=fill_qty,
            slippage_bps=calc_slippage_bps("BUY", bid1, fill_px), status=status,
        ))

        if status == "UNEXPECTED_FILLED":
            print(
                f"[CRITICAL] Entropy 第 {i+1} 轮远离盘口 5% 仍意外成交 (qty={fill_qty}, px={fill_px})！停止后续挂单并尝试 IOC 平仓...",
                file=sys.stderr,
            )
            if not dry_run and fill_qty and fill_qty > 0:
                try:
                    close_px = round(bid1 * 0.99, 2)
                    c_resp = hl_exchange.order(
                        coin, False, fill_qty, close_px, {"limit": {"tif": "Ioc"}}, reduce_only=True
                    )
                    print(f"[CRITICAL] Entropy 紧急平仓回执: {c_resp}，请务必登录网页端人工核对持仓！", file=sys.stderr)
                except Exception as close_err:
                    print(f"[CRITICAL] Entropy 紧急平仓失败 ({close_err})，请立即人工平仓！", file=sys.stderr)
            break

        # 未挂上（拒单 / 异常）则不发撤单
        if oid is None:
            time.sleep(0.5)
            continue

        time.sleep(0.2)

        t3 = time.time_ns()
        if dry_run:
            time.sleep(0.04)
            c_status = "DRY_OK"
        else:
            c_resp = hl_exchange.cancel(coin, oid)
            c_status = str(c_resp.get("status", "unknown")) if isinstance(c_resp, dict) else f"ERR:{c_resp}"
        t4 = time.time_ns()

        records.append(ProbeRecord(
            venue="entropy_hl", account_tier="hip3", symbol=coin,
            action="POST_ONLY_CANCEL", ts_send_ns=t3, ts_ack_ns=t4,
            latency_ms=(t4 - t3) / 1e6, submit_ack_ms=None,
            ref_bbo_px=bid1, fill_px=None, fill_qty=None,
            slippage_bps=None, status=c_status,
        ))
        time.sleep(0.5)
    return records


# ==============================================================================
# 2. Lighter 市场规格解析、公开盘口 WS、鉴权成交回报 WS 与 IOC 探针
# ==============================================================================

def resolve_lighter_market(symbol: str = DEFAULT_LIGHTER_SYMBOL, base_url: str | None = None) -> LighterMarketSpec:
    """从 Lighter 官方公开 orderBookDetails 动态解析 market_id 与价格/数量精度，禁止硬编码。"""
    rest_url = (base_url or os.environ.get("LIGHTER_URL") or DEFAULT_LIGHTER_REST_URL).rstrip("/")
    resp = httpx.get(f"{rest_url}/api/v1/orderBookDetails", timeout=15.0)
    resp.raise_for_status()
    details = resp.json().get("order_book_details")
    if not isinstance(details, list):
        raise RuntimeError("Lighter orderBookDetails 返回结构不符（缺少 order_book_details）")

    target = symbol.strip().upper()
    for item in details:
        raw_sym = str(item.get("symbol", "")).strip().upper()
        base = raw_sym.split("-")[0]
        if raw_sym == target or base == target:
            if item.get("status") not in (None, "active"):
                raise RuntimeError(f"Lighter 标的 '{raw_sym}' 非 active 状态: {item.get('status')}")
            return LighterMarketSpec(
                market_id=int(item["market_id"]),
                symbol=raw_sym,
                size_decimals=int(item.get("supported_size_decimals", 2)),
                price_decimals=int(item.get("supported_price_decimals", 2)),
            )
    raise RuntimeError(f"Lighter orderBookDetails 中未找到符号 '{symbol}'")


class LighterPublicOrderBookWS:
    """Lighter 公开 WS 本地实时订单簿（快照 + nonce 连续性校验增量）。"""

    def __init__(self, market_id: int, ws_url: str = DEFAULT_LIGHTER_WS_URL) -> None:
        self.market_id = market_id
        self.ws_url = ws_url
        self._lock = threading.Lock()
        self._bids: dict[str, float] = {}
        self._asks: dict[str, float] = {}
        self._nonce: int | None = None
        self._synced = False
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._error: str | None = None
        self._thread = threading.Thread(target=lambda: asyncio.run(self._ws_loop()), daemon=True)

    def start(self, timeout: float = 15.0) -> None:
        self._thread.start()
        if not self._ready.wait(timeout=timeout):
            self.stop()
            raise RuntimeError(f"Lighter WS 等待初始有效盘口超时（{timeout}s），err={self._error}")

    def stop(self) -> None:
        self._stop.set()

    def get_best_bbo(self, market_id: int) -> tuple[float, float]:
        with self._lock:
            if not self._synced or not self._bids or not self._asks:
                raise RuntimeError(f"Lighter market_id={market_id} 本地盘口未同步")
            return float(max(self._bids, key=float)), float(min(self._asks, key=float))

    async def _ws_loop(self) -> None:
        ch_sub = f"order_book/{self.market_id}"
        ch_key = f"order_book:{self.market_id}"
        while not self._stop.is_set():
            with self._lock:
                self._bids.clear()
                self._asks.clear()
                self._nonce = None
                self._synced = False
            ping_task = None
            try:
                async with websockets.connect(self.ws_url, ping_interval=20, ping_timeout=10) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "channel": ch_sub}))

                    async def _keepalive():
                        while not self._stop.is_set():
                            await asyncio.sleep(60)
                            await ws.send(json.dumps({"type": "ping"}))

                    ping_task = asyncio.create_task(_keepalive())

                    async for raw in ws:
                        if self._stop.is_set():
                            break
                        msg = json.loads(raw)
                        if msg.get("channel") != ch_key:
                            continue
                        mtype = msg.get("type", "")
                        ob = msg.get("order_book", {})

                        if mtype == "subscribed/order_book":
                            with self._lock:
                                self._bids.clear()
                                self._asks.clear()
                                for k, target in (("bids", self._bids), ("asks", self._asks)):
                                    for lvl in ob.get(k, []):
                                        sz = float(lvl["size"])
                                        if sz > 0:
                                            target[str(lvl["price"])] = sz
                                self._nonce = ob.get("nonce")
                                self._synced = True
                                if self._bids and self._asks:
                                    self._ready.set()
                        elif mtype == "update/order_book":
                            need_resub = False
                            with self._lock:
                                if not self._synced:
                                    continue
                                if ob.get("begin_nonce") != self._nonce:
                                    self._bids.clear()
                                    self._asks.clear()
                                    self._nonce = None
                                    self._synced = False
                                    need_resub = True
                                else:
                                    for k, target in (("bids", self._bids), ("asks", self._asks)):
                                        for lvl in ob.get(k, []):
                                            px_str, sz = str(lvl["price"]), float(lvl["size"])
                                            if sz == 0.0:
                                                target.pop(px_str, None)
                                            else:
                                                target[px_str] = sz
                                    self._nonce = ob.get("nonce")
                                    if self._bids and self._asks:
                                        self._ready.set()
                            if need_resub:
                                await ws.send(json.dumps({"type": "unsubscribe", "channel": ch_sub}))
                                await ws.send(json.dumps({"type": "subscribe", "channel": ch_sub}))
            except Exception as e:
                self._error = str(e)
                if not self._stop.is_set():
                    await asyncio.sleep(1.0)
            finally:
                if ping_task:
                    ping_task.cancel()


class LighterTradeFillWatcher:
    """监听 Lighter 鉴权频道 account_all_trades/{account_index}，聚合真实成交均价与数量。"""

    def __init__(self, account_index: int, auth_token: str, market_id: int, ws_url: str = DEFAULT_LIGHTER_WS_URL) -> None:
        self.account_index = account_index
        self.auth_token = auth_token
        self.market_id = market_id
        self.ws_url = ws_url
        self._queue: asyncio.Queue[tuple[int, dict[str, Any]]] = asyncio.Queue()
        self._ready = asyncio.Event()
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def start(self, timeout: float = 10.0) -> None:
        self._task = asyncio.create_task(self._loop())
        await asyncio.wait_for(self._ready.wait(), timeout=timeout)

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    def drain_stale(self) -> None:
        while not self._queue.empty():
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def wait_for_ioc_fills(
        self,
        expected_qty: float,
        first_timeout: float = 5.0,
        grace_window: float = 0.25,
    ) -> tuple[int | None, float | None, float, str]:
        """
        等待 IOC 成交回报（支持单笔拆成多笔成交聚合 VWAP）：
        返回 (last_fill_ts_ns, avg_fill_px, total_filled_qty, status)
        """
        fills: list[tuple[int, float, float]] = []
        try:
            ts_ns, tr = await asyncio.wait_for(self._queue.get(), timeout=first_timeout)
            fills.append((ts_ns, float(tr["price"]), float(tr["size"])))
        except asyncio.TimeoutError:
            return None, None, 0.0, "NO_FILL_TIMEOUT"

        deadline = time.monotonic() + grace_window
        while sum(x[2] for x in fills) < expected_qty * 0.9999:
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            try:
                ts_ns, tr = await asyncio.wait_for(self._queue.get(), timeout=rem)
                fills.append((ts_ns, float(tr["price"]), float(tr["size"])))
            except asyncio.TimeoutError:
                break

        total_qty = sum(x[2] for x in fills)
        if total_qty <= 0:
            return None, None, 0.0, "NO_FILL"
        vwap = sum(x[1] * x[2] for x in fills) / total_qty
        last_ts = fills[-1][0]
        status = "FILLED" if total_qty >= expected_qty * 0.9999 else "PARTIAL_FILLED"
        return last_ts, vwap, total_qty, status

    async def _loop(self) -> None:
        ch = f"account_all_trades/{self.account_index}"
        while not self._stop.is_set():
            try:
                async with websockets.connect(self.ws_url, ping_interval=20, ping_timeout=10) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "channel": ch, "auth": self.auth_token}))
                    async for raw in ws:
                        if self._stop.is_set():
                            break
                        recv_ns = time.time_ns()
                        msg = json.loads(raw)
                        mtype = msg.get("type", "")
                        if mtype.startswith("subscribed/"):
                            self._ready.set()
                            continue
                        if mtype == "update/account_all_trades":
                            trades = msg.get("trades", {})
                            items = trades.get(str(self.market_id), []) if isinstance(trades, dict) else trades
                            for tr in items:
                                if int(tr.get("market_id", self.market_id)) == self.market_id:
                                    await self._queue.put((recv_ns, tr))
            except asyncio.CancelledError:
                break
            except Exception:
                if not self._stop.is_set():
                    await asyncio.sleep(1.0)


async def _send_lighter_ioc(
    client,
    watcher: LighterTradeFillWatcher,
    spec: LighterMarketSpec,
    side: str,
    sz: float,
    ref_px: float,
    client_order_index: int,
    reduce_only: bool = False,
) -> tuple[int, int, float, float | None, float, str]:
    """发一笔真实 Lighter 市价 IOC 单并等待成交回报（显式传入 DEFAULT_IOC_EXPIRY=0）。"""
    limit_px = ref_px * (1.003 if side == "BUY" else 0.997)
    base_amount = int(round(sz * (10 ** spec.size_decimals)))
    price_int = int(round(limit_px * (10 ** spec.price_decimals)))

    watcher.drain_stale()
    t_send = time.time_ns()
    _, _, err = await client.create_order(
        market_index=spec.market_id,
        client_order_index=client_order_index,
        base_amount=base_amount,
        price=price_int,
        is_ask=(side == "SELL"),
        order_type=client.ORDER_TYPE_MARKET,
        time_in_force=client.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL,
        order_expiry=client.DEFAULT_IOC_EXPIRY,
        reduce_only=reduce_only,
    )
    t_submit = time.time_ns()
    submit_ms = (t_submit - t_send) / 1e6

    if err is not None:
        return t_send, t_submit, submit_ms, None, 0.0, f"SUBMIT_ERR:{err}"

    t_fill, fill_px, fill_qty, status = await watcher.wait_for_ioc_fills(expected_qty=sz, first_timeout=5.0)
    t_ack = t_fill if t_fill is not None else time.time_ns()
    return t_send, t_ack, submit_ms, fill_px, fill_qty, status


async def probe_lighter_ioc_async(
    spec: LighterMarketSpec,
    get_best_bbo_fn,
    tier: str = "standard",
    pairs: int = DEFAULT_LIGHTER_PAIRS,
    dry_run: bool = True,
    env_cfg: dict[str, Any] | None = None,
) -> list[ProbeRecord]:
    """
    Lighter IOC 探针：
    - 单笔名义最多 MAX_NOTIONAL_USD (50 USD)
    - 实盘：买单未成交则跳过对应卖单；部分成交只平实际仓位；结束或异常时在 finally 中尝试平掉残仓
    """
    records: list[ProbeRecord] = []
    client = None
    watcher = None

    if not dry_run:
        assert env_cfg is not None
        import lighter

        client = lighter.SignerClient(
            url=env_cfg["lighter_url"],
            account_index=env_cfg["lighter_account_index"],
            api_private_keys={env_cfg["lighter_api_key_index"]: env_cfg["lighter_api_private_key"]},
        )
        check_err = client.check_client()
        if check_err is not None:
            raise RuntimeError(f"Lighter SignerClient.check_client() 失败: {check_err}")

        auth_token, auth_err = client.create_auth_token_with_expiry()
        if auth_err is not None:
            raise RuntimeError(f"Lighter 生成 WS Auth Token 失败: {auth_err}")

        watcher = LighterTradeFillWatcher(env_cfg["lighter_account_index"], auth_token, spec.market_id)
        await watcher.start(timeout=10.0)
        print(f"[INFO] Lighter SignerClient 校验通过，鉴权成交回报 WS 已就绪 (market_id={spec.market_id})")

    client_oid_base = int(time.time()) * 1000
    seq = 0
    net_open_qty = 0.0

    try:
        for _ in range(pairs):
            # --- 1) BUY ---
            seq += 1
            bid1, ask1 = get_best_bbo_fn(spec.market_id)
            buy_sz = round(MAX_NOTIONAL_USD / ask1, spec.size_decimals)

            if dry_run:
                t_send = time.time_ns()
                await asyncio.sleep(0.31 if tier == "standard" else 0.15)
                t_ack = time.time_ns()
                submit_ms, fill_px, fill_qty, status = None, ask1 * 1.0002, buy_sz, "DRY_FILLED"
            else:
                t_send, t_ack, submit_ms, fill_px, fill_qty, status = await _send_lighter_ioc(
                    client, watcher, spec, "BUY", buy_sz, ask1, client_oid_base + seq, reduce_only=False
                )
                net_open_qty += fill_qty

            records.append(ProbeRecord(
                venue="lighter", account_tier=tier, symbol=spec.symbol,
                action="IOC_BUY", ts_send_ns=t_send, ts_ack_ns=t_ack,
                latency_ms=(t_ack - t_send) / 1e6, submit_ack_ms=submit_ms,
                ref_bbo_px=ask1, fill_px=fill_px, fill_qty=fill_qty,
                slippage_bps=calc_slippage_bps("BUY", ask1, fill_px), status=status,
            ))

            if not dry_run and fill_qty <= 0:
                await asyncio.sleep(3.0)
                continue

            await asyncio.sleep(3.0)

            # --- 2) SELL（只平实际成交数量）---
            seq += 1
            bid1, ask1 = get_best_bbo_fn(spec.market_id)
            sell_sz = round(fill_qty, spec.size_decimals)

            if dry_run:
                t_send = time.time_ns()
                await asyncio.sleep(0.31 if tier == "standard" else 0.15)
                t_ack = time.time_ns()
                submit_ms, s_fill_px, s_fill_qty, s_status = None, bid1 * 0.9998, sell_sz, "DRY_FILLED"
            else:
                t_send, t_ack, submit_ms, s_fill_px, s_fill_qty, s_status = await _send_lighter_ioc(
                    client, watcher, spec, "SELL", sell_sz, bid1, client_oid_base + seq, reduce_only=True
                )
                net_open_qty = max(0.0, net_open_qty - s_fill_qty)

            records.append(ProbeRecord(
                venue="lighter", account_tier=tier, symbol=spec.symbol,
                action="IOC_SELL", ts_send_ns=t_send, ts_ack_ns=t_ack,
                latency_ms=(t_ack - t_send) / 1e6, submit_ack_ms=submit_ms,
                ref_bbo_px=bid1, fill_px=s_fill_px, fill_qty=s_fill_qty,
                slippage_bps=calc_slippage_bps("SELL", bid1, s_fill_px), status=s_status,
            ))
            await asyncio.sleep(3.0)
    finally:
        # 无论正常结束还是中途异常，只要有未平多头敞口都尝试 reduce_only IOC 平仓
        min_step = 10 ** (-spec.size_decimals)
        if not dry_run and client is not None and watcher is not None and net_open_qty >= min_step:
            try:
                rem_sz = round(net_open_qty, spec.size_decimals)
                print(f"[WARNING] Lighter 结束时仍有剩余多头敞口 {rem_sz} {spec.symbol}，尝试 reduce_only IOC 平仓...")
                seq += 1
                bid1, _ = get_best_bbo_fn(spec.market_id)
                t_send, t_ack, submit_ms, f_px, f_qty, f_status = await _send_lighter_ioc(
                    client, watcher, spec, "SELL", rem_sz, bid1, client_oid_base + seq, reduce_only=True
                )
                net_open_qty = max(0.0, net_open_qty - f_qty)
                records.append(ProbeRecord(
                    venue="lighter", account_tier=tier, symbol=spec.symbol,
                    action="IOC_FLATTEN", ts_send_ns=t_send, ts_ack_ns=t_ack,
                    latency_ms=(t_ack - t_send) / 1e6, submit_ack_ms=submit_ms,
                    ref_bbo_px=bid1, fill_px=f_px, fill_qty=f_qty,
                    slippage_bps=calc_slippage_bps("SELL", bid1, f_px), status=f_status,
                ))
            except Exception as flatten_err:
                print(f"[CRITICAL] Lighter 残仓平仓异常: {flatten_err}", file=sys.stderr)
            if net_open_qty >= min_step:
                print(
                    f"[CRITICAL] Lighter 仍可能剩余约 {net_open_qty:.6f} {spec.symbol} 敞口，请立即登录网页端人工核对！",
                    file=sys.stderr,
                )
        if watcher:
            await watcher.stop()
        if client and hasattr(client, "close"):
            await client.close()

    return records


# ==============================================================================
# 3. 汇总、落盘（实盘不覆盖 DRY_RUN 产物）与主入口
# ==============================================================================

def summarize_and_save(records: list[ProbeRecord], dry_run: bool, failed_venues: dict[str, str] | None = None) -> None:
    if not records:
        return

    if dry_run:
        csv_path, meta_path = DRY_OUT_CSV, DRY_OUT_META
    else:
        ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        csv_path = Path(f"probe_results_live_{ts_tag}.csv")
        meta_path = Path(f"probe_results_live_{ts_tag}.meta.json")

    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(asdict(records[0]).keys()))
        writer.writeheader()
        for r in records:
            writer.writerow(asdict(r))

    meta = {
        "dry_run": dry_run,
        "data_kind": "synthetic" if dry_run else "live",
        "max_notional_usd": MAX_NOTIONAL_USD,
        "record_count": len(records),
        "failed_venues": failed_venues or {},
        "warning": (
            "DRY_RUN 合成数据，严禁当作真实时延或滑点。"
            if dry_run
            else "LIVE 实盘小额成本测试数据（非策略正期望证明）。"
        ),
    }
    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")

    mode_tag = "DRY_RUN 合成结果（非实测）" if dry_run else "LIVE 实盘实测结果"
    print(f"\n=== 探针汇总 [{mode_tag}] ({len(records)} 条 -> {csv_path}, {meta_path}) ===")
    groups: dict[tuple[str, str, str], list[ProbeRecord]] = {}
    for r in records:
        groups.setdefault((r.venue, r.account_tier, r.action), []).append(r)

    for (venue, tier, action), grp in sorted(groups.items()):
        err_cnt = sum(1 for x in grp if x.status.startswith(("SUBMIT_ERR:", "ERR:")))
        valid = [x for x in grp if not x.status.startswith(("SUBMIT_ERR:", "ERR:"))]
        if valid:
            lats = [x.latency_ms for x in valid]
            subs = [x.submit_ack_ms for x in valid if x.submit_ack_ms is not None]
            slips = [x.slippage_bps for x in valid if x.slippage_bps is not None]
            lat_str = f"E2E P50={np.percentile(lats, 50):.1f}ms P95={np.percentile(lats, 95):.1f}ms"
            sub_str = f" | Sub P50={np.percentile(subs, 50):.1f}ms" if subs else ""
            slip_str = f" | Slip P50={np.percentile(slips, 50):.2f}bps P95={np.percentile(slips, 95):.2f}bps" if slips else ""
        else:
            lat_str, sub_str, slip_str = "无有效提交/成交样本", "", ""
        err_str = f" | ERR={err_cnt}" if err_cnt else ""
        print(f"{venue:<11} [{tier:<8}] {action:<17} n={len(valid)}/{len(grp):<3} | {lat_str}{sub_str}{slip_str}{err_str}")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="路径 1 小额成本测试探针（默认 DRY_RUN）")
    p.add_argument("--live", action="store_true", help="显式开启实盘模式（需同时设置 PERPDEX_DRY_RUN=false）")
    p.add_argument("--coin", default=DEFAULT_ENTROPY_COIN, help="Entropy HIP-3 标的，默认 io:MU")
    p.add_argument("--symbol", default=DEFAULT_LIGHTER_SYMBOL, help="Lighter 标的，默认 MU")
    p.add_argument("--tier", default="standard", choices=["standard", "premium"], help="Lighter 账户档位标注")
    return p.parse_args()


def main() -> int:
    if sys.version_info < (3, 10):
        print(f"[ERROR] 需要 Python >= 3.10，当前为 {sys.version.split()[0]}", file=sys.stderr)
        return 1

    args = parse_args()
    env_dry = os.environ.get("PERPDEX_DRY_RUN", "true").strip().lower()
    env_wants_live = env_dry in ("0", "false", "no")

    if args.live and env_wants_live:
        if not ALLOW_LIVE:
            print("[ERROR] 代码内 ALLOW_LIVE=False，拒绝实盘运行。", file=sys.stderr)
            return 1
        try:
            env_cfg = _require_live_env()
        except Exception as e:
            print(f"[ERROR] {e}", file=sys.stderr)
            return 1
        dry_run = False
        print(f"[LIVE] 实盘成本测试启动：单笔上限 ${MAX_NOTIONAL_USD}，Entropy {DEFAULT_ENTROPY_ROUNDS} 轮，Lighter {DEFAULT_LIGHTER_PAIRS} 轮")
    elif args.live or env_wants_live:
        print("[ERROR] 实盘模式必须同时传入 --live 且设置环境变量 PERPDEX_DRY_RUN=false，已拒绝运行且零发单。", file=sys.stderr)
        return 1
    else:
        env_cfg = None
        dry_run = DRY_RUN
        print(f"[DRY_RUN] 模拟模式启动（data_kind=synthetic），Entropy {DEFAULT_ENTROPY_ROUNDS} 轮，Lighter {DEFAULT_LIGHTER_PAIRS} 轮")

    all_records: list[ProbeRecord] = []
    failed_venues: dict[str, str] = {}

    # 1) Entropy (Hyperliquid HIP-3)
    try:
        hl_exchange, hl_info = build_hl_clients(args.coin, live=(not dry_run), env_cfg=env_cfg)
        hl_recs = probe_entropy_post_only(
            hl_exchange, hl_info, coin=args.coin, rounds=DEFAULT_ENTROPY_ROUNDS, dry_run=dry_run
        )
        all_records.extend(hl_recs)
        if not dry_run:
            if any(r.status == "UNEXPECTED_FILLED" for r in hl_recs):
                failed_venues["entropy_hl"] = "触发 UNEXPECTED_FILLED，已中止并提示人工核对"
            elif not any(r.status == "OK_RESTING" for r in hl_recs):
                failed_venues["entropy_hl"] = "全部挂单均未成功进入盘口"
    except Exception as e:
        failed_venues["entropy_hl"] = str(e)
        print(f"[ERROR] Entropy 侧失败: {e}", file=sys.stderr)

    # 2) Lighter
    lt_ws: LighterPublicOrderBookWS | None = None
    try:
        spec = resolve_lighter_market(args.symbol, base_url=env_cfg["lighter_url"] if env_cfg else None)
        print(f"[INFO] Lighter 规格: {spec}")
        lt_ws = LighterPublicOrderBookWS(spec.market_id)
        lt_ws.start(timeout=15.0)
        lt_recs = asyncio.run(
            probe_lighter_ioc_async(
                spec, lt_ws.get_best_bbo, tier=args.tier, pairs=DEFAULT_LIGHTER_PAIRS,
                dry_run=dry_run, env_cfg=env_cfg,
            )
        )
        all_records.extend(lt_recs)
        if not dry_run:
            total_filled = sum((r.fill_qty or 0.0) for r in lt_recs)
            if all(r.status.startswith("SUBMIT_ERR:") for r in lt_recs) or total_filled <= 0:
                failed_venues["lighter"] = "全部提交失败或总成交量为 0"
    except Exception as e:
        failed_venues["lighter"] = str(e)
        print(f"[ERROR] Lighter 侧失败: {e}", file=sys.stderr)
    finally:
        if lt_ws:
            lt_ws.stop()

    if not all_records:
        return 1

    summarize_and_save(all_records, dry_run=dry_run, failed_venues=failed_venues)
    return 1 if failed_venues else 0


if __name__ == "__main__":
    raise SystemExit(main())