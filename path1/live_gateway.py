from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from typing import Awaitable, Callable, Optional, Tuple

import lighter
import websockets
from eth_account import Account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils import constants as hl_constants

from .feeds import HL_WS_URL, LIGHTER_REST_BASE, LIGHTER_WS_URL, LighterMarketSpec
from .fsm import BBO, HedgeFill

logger = logging.getLogger("path1.live_gateway")


class LiveGateway:
    """
    路径 1 实盘执行网关：
    - 密钥仅从当前终端进程环境变量读取，严禁落盘。
    - Hyperliquid: Info/Exchange 显式传入 perp_dexs=["io"]，强校验 Agent != 主账户地址。
    - 数量精度取 min(HL io szDecimals, Lighter size_decimals)，挂单、对冲与 FSM 共用。
    - Lighter: 动态规格 + check_client() + 启动时 AccountApi 查一次仓（主循环只读成交维护的内存缓存）+ IOC 显式 order_expiry=DEFAULT_IOC_EXPIRY(0) + WS 成交回报。
    """

    def __init__(
        self,
        symbol: str,
        lighter_spec: LighterMarketSpec,
        get_latest_lighter_bbo: Callable[[], Optional[BBO]],
        on_entropy_fill: Callable[[str, float, float, BBO], Awaitable[None]],
    ) -> None:
        self.symbol = symbol.upper()
        self.entropy_coin = f"io:{self.symbol}"
        self.spec = lighter_spec
        self._get_lighter_bbo = get_latest_lighter_bbo
        self._on_entropy_fill = on_entropy_fill

        self.alo_rejections = 0
        self._stop_event = asyncio.Event()
        self._lighter_trade_queue: asyncio.Queue[dict] = asyncio.Queue()
        self._client_order_seq = int(time.time() * 1000) % 1_000_000_000
        # 实盘仓位：启动 REST 播种一次，之后只由成交回报增量维护。50ms 主循环禁止再打 REST。
        self._pos_entropy: float = 0.0
        self._pos_lighter: float = 0.0
        # oid -> 已计入 _pos_entropy 的数量。UNEXPECTED_FILLED 的订单回报与 userFills
        # 是同一笔成交的两个入口，用它避免双计。见 _account_entropy_position。
        self._hl_fill_qty_by_oid: dict[int, float] = {}
        self._hl_fill_closed_oids: set[int] = set()

        # 1. 读取并校验 Hyperliquid 环境变量
        hl_secret = os.environ.get("HL_SECRET_KEY", "").strip()
        hl_account = os.environ.get("HL_ACCOUNT_ADDRESS", "").strip()
        if not hl_secret or not hl_account:
            raise RuntimeError("缺少环境变量 HL_SECRET_KEY 或 HL_ACCOUNT_ADDRESS")

        wallet = Account.from_key(hl_secret)
        if wallet.address.lower() == hl_account.lower():
            raise RuntimeError(
                "安全红线拦截：HL_SECRET_KEY 派生地址与 HL_ACCOUNT_ADDRESS 相同，必须使用独立 API Agent 私钥。"
            )
        self._hl_account = hl_account
        self._hl_info = Info(hl_constants.MAINNET_API_URL, skip_ws=True, perp_dexs=["io"])
        meta = self._hl_info.meta(dex="io")
        hl_sz_decimals = None
        for asset in meta.get("universe", []):
            if asset.get("name") == self.entropy_coin:
                hl_sz_decimals = int(asset["szDecimals"])
                break
        if hl_sz_decimals is None:
            raise RuntimeError(f"Hyperliquid meta(dex='io') 未找到标的: {self.entropy_coin}")

        self.hl_sz_decimals = hl_sz_decimals
        self.common_size_decimals = min(self.hl_sz_decimals, self.spec.size_decimals)
        logger.info(
            "双边数量精度对齐: HL(%s)=%d, Lighter(%s)=%d -> 统一采用 %d 位小数",
            self.entropy_coin, self.hl_sz_decimals,
            self.spec.symbol, self.spec.size_decimals,
            self.common_size_decimals,
        )
        self._hl_exchange = Exchange(
            wallet,
            hl_constants.MAINNET_API_URL,
            account_address=hl_account,
            perp_dexs=["io"],
        )

        # 2. 读取并校验 Lighter 环境变量
        lt_key = os.environ.get("LIGHTER_API_PRIVATE_KEY", "").strip()
        lt_acc_str = os.environ.get("LIGHTER_ACCOUNT_INDEX", "").strip()
        lt_key_idx_str = os.environ.get("LIGHTER_API_KEY_INDEX", "").strip()
        if not lt_key or not lt_acc_str or not lt_key_idx_str:
            raise RuntimeError(
                "缺少环境变量 LIGHTER_API_PRIVATE_KEY / LIGHTER_ACCOUNT_INDEX / LIGHTER_API_KEY_INDEX"
            )
        self._lt_account_index = int(lt_acc_str)
        self._lt_api_key_index = int(lt_key_idx_str)
        if not (4 <= self._lt_api_key_index <= 254):
            raise RuntimeError(f"LIGHTER_API_KEY_INDEX 必须在 4–254 之间，当前为 {self._lt_api_key_index}")

        self._lt_client = lighter.SignerClient(
            url=LIGHTER_REST_BASE,
            account_index=self._lt_account_index,
            api_private_keys={self._lt_api_key_index: lt_key},
        )
        # AccountApi 替代手写 GET /api/v1/account。ApiClient 在构造时打开 aiohttp 会话，退出时由 aclose() 关闭。
        self._lt_api_client = lighter.ApiClient(
            configuration=lighter.Configuration(host=LIGHTER_REST_BASE)
        )
        self._lt_account_api = lighter.AccountApi(self._lt_api_client)

    async def connect_and_verify(self) -> None:
        err = self._lt_client.check_client()
        if err is not None:
            raise RuntimeError(f"Lighter SignerClient 校验失败: {err}")
        logger.info("LiveGateway 自检通过：HL Agent/主账户分离校验通过，Lighter SignerClient 校验通过")
        # 启动时仅查一次 REST，确认双边初始 0 仓。之后 get_positions() 只读内存。
        self._pos_entropy = await self._get_hl_position()
        self._pos_lighter = await self._get_lighter_position()
        logger.info("启动仓位自检通过: HL=%s, Lighter=%s", self._pos_entropy, self._pos_lighter)
        if abs(self._pos_entropy) > 0 or abs(self._pos_lighter) > 0:
            raise RuntimeError(
                f"启动拦截：检测到非零初始仓位 HL={self._pos_entropy}, Lighter={self._pos_lighter}"
            )

    async def run_private_streams(self) -> None:
        await asyncio.gather(
            self._run_hl_user_fills_ws(),
            self._run_lighter_trades_ws(),
        )

    def stop(self) -> None:
        self._stop_event.set()

    async def aclose(self) -> None:
        """关闭 AccountApi 持有的 ApiClient。可重复调用。"""
        client = getattr(self, "_lt_api_client", None)
        self._lt_api_client = None
        if client is not None:
            await client.close()

    # ---------- Hyperliquid 私有成交 WS ----------
    async def _run_hl_user_fills_ws(self) -> None:
        backoff = 1.0
        user_addr = self._hl_account.lower()  # HL WS 必须小写，否则静默无推送
        while not self._stop_event.is_set():
            try:
                async with websockets.connect(HL_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    sub = {
                        "method": "subscribe",
                        "subscription": {"type": "userFills", "user": user_addr},
                    }
                    await ws.send(json.dumps(sub))
                    backoff = 1.0
                    logger.info("HL 私有成交回报 WS 已连接 (user=%s, coin=%s)", user_addr, self.entropy_coin)

                    async for raw in ws:
                        if self._stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        if msg.get("channel") != "userFills":
                            continue
                        data = msg.get("data") or {}
                        fills = data.get("fills", [])
                        if data.get("isSnapshot"):
                            logger.info("HL userFills 初始快照已收到 (历史成交 %d 条)", len(fills))
                            continue
                        for fill in fills:
                            coin = str(fill.get("coin", ""))
                            if coin.lower() != self.entropy_coin.lower():
                                logger.info("[LIVE HL FILL IGNORED] coin=%s (expect %s)", coin, self.entropy_coin)
                                continue
                            side = "BUY" if fill.get("side") == "B" else "SELL"
                            qty = float(fill.get("sz", 0.0))
                            px = float(fill.get("px", 0.0))
                            l_bbo = self._get_lighter_bbo()
                            if qty > 0 and l_bbo is not None:
                                logger.info("[LIVE HL FILL] side=%s qty=%.4f px=%.4f", side, qty, px)
                                oid_raw = fill.get("oid")
                                oid = int(oid_raw) if oid_raw is not None else None
                                # 快照与非目标币已在上面跳过。这里只给真正送进 FSM 的成交入账。
                                self._account_entropy_position(qty, side == "BUY", oid, cumulative=False)
                                await self._on_entropy_fill(side, qty, px, l_bbo)
            except Exception as exc:
                logger.warning("HL 私有 WS 断开 (%s)，%.1fs 后重连", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 15.0)

    # ---------- Lighter 鉴权成交 WS ----------
    async def _run_lighter_trades_ws(self) -> None:
        backoff = 1.0
        channel = f"account_all_trades/{self._lt_account_index}"
        while not self._stop_event.is_set():
            try:
                auth_token, err = self._lt_client.create_auth_token_with_expiry()
                if err is not None:
                    raise RuntimeError(f"Lighter auth token 生成失败: {err}")
                async with websockets.connect(LIGHTER_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "channel": channel, "auth": auth_token}))
                    backoff = 1.0
                    logger.info("Lighter 鉴权成交回报 WS 已连接 (%s)", channel)

                    async for raw in ws:
                        if self._stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        trades = msg.get("trades") or {}
                        market_trades = trades.get(str(self.spec.market_id), []) if isinstance(trades, dict) else []
                        for tr in market_trades:
                            await self._lighter_trade_queue.put(tr)
            except Exception as exc:
                logger.warning("Lighter 鉴权 WS 断开 (%s)，%.1fs 后重连", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 15.0)

    # ---------- ExecutionGateway 接口实现 ----------
    async def place_entropy_alo(self, side: str, price: float, qty: float) -> Tuple[str, Optional[str], float]:
        is_buy = side == "BUY"
        px = round(price, self.spec.price_decimals)
        sz = round(qty, self.common_size_decimals)

        resp = await asyncio.to_thread(
            self._hl_exchange.order,
            self.entropy_coin,
            is_buy,
            sz,
            px,
            {"limit": {"tif": "Alo"}},
            False,
        )
        statuses = ((resp.get("response") or {}).get("data") or {}).get("statuses") or []
        if not statuses:
            self.alo_rejections += 1
            return "REJECTED", None, 0.0

        st = statuses[0]
        if "resting" in st:
            return "OK_RESTING", str(st["resting"]["oid"]), 0.0
        if "filled" in st:
            filled = st["filled"]
            oid_raw = filled.get("oid")
            oid = int(oid_raw) if oid_raw is not None else None
            # FSM 在返回后、释放锁前就会 get_positions() 对账，必须在这里入账。
            # 同一 oid 的 userFills 随后还会到，_account_entropy_position 会跳过重复累计。
            self._account_entropy_position(sz, is_buy, oid, cumulative=True)
            return "UNEXPECTED_FILLED", None, float(filled.get("avgPx", px))

        self.alo_rejections += 1
        logger.info("[LIVE ALO_REJECTED] side=%s px=%.4f resp=%s", side, px, st)
        return "REJECTED", None, 0.0

    async def cancel_entropy_order(self, order_id: str) -> Tuple[bool, float]:
        t0 = time.perf_counter()
        resp = await asyncio.to_thread(self._hl_exchange.cancel, self.entropy_coin, int(order_id))
        latency_ms = (time.perf_counter() - t0) * 1000.0
        ok = resp.get("status") == "ok"
        return ok, latency_ms

    async def hedge_lighter_ioc(
        self, side: str, qty: float, ref_bbo: BBO, reduce_only: bool = False
    ) -> HedgeFill:
        # 清空旧队列残留
        while not self._lighter_trade_queue.empty():
            self._lighter_trade_queue.get_nowait()

        is_ask = side == "SELL"
        # 数量先对齐到双边共同精度；整数化仍用 Lighter 自己的 size_decimals。
        qty = round(qty, self.common_size_decimals)
        base_amount = int(round(qty * (10 ** self.spec.size_decimals)))
        # 50 bps 激进保护价确保市价 IOC 吃单
        prot_px = ref_bbo.bid * 0.995 if is_ask else ref_bbo.ask * 1.005
        scaled_px = int(round(prot_px * (10 ** self.spec.price_decimals)))

        self._client_order_seq += 1
        t0 = time.perf_counter()
        _, tx_hash, err = await self._lt_client.create_order(
            market_index=self.spec.market_id,
            client_order_index=self._client_order_seq,
            base_amount=base_amount,
            price=scaled_px,
            is_ask=is_ask,
            order_type=self._lt_client.ORDER_TYPE_MARKET,
            time_in_force=self._lt_client.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL,
            reduce_only=reduce_only,
            order_expiry=self._lt_client.DEFAULT_IOC_EXPIRY,  # 必须显式传 0
        )
        if err is not None:
            raise RuntimeError(f"Lighter IOC 下单失败: {err}")

        # 等待 WS 真实成交回报
        tr = await self._lighter_trade_queue.get()
        e2e_ms = (time.perf_counter() - t0) * 1000.0
        fill_px = float(tr.get("price", ref_bbo.bid if is_ask else ref_bbo.ask))
        filled_qty = float(tr.get("size", qty))
        if filled_qty > 0:
            # SELL/is_ask 减仓，BUY 加仓。成交队列只在这里消费，不会与别的路径双计。
            self._pos_lighter += -filled_qty if is_ask else filled_qty
        ref_px = ref_bbo.bid if is_ask else ref_bbo.ask
        slip_bps = (
            ((ref_px - fill_px) / ref_px * 10_000.0)
            if is_ask
            else ((fill_px - ref_px) / ref_px * 10_000.0)
        )
        return HedgeFill(filled_qty=filled_qty, avg_price=fill_px, e2e_ms=e2e_ms, slippage_bps=slip_bps)

    def _account_entropy_position(
        self,
        qty: float,
        is_buy: bool,
        oid: Optional[int],
        *,
        cumulative: bool,
    ) -> None:
        """把一笔 HL 成交计入 `_pos_entropy`，同一 oid 只计一次。

        正常 RESTING / CANCEL_RACE 只走 userFills（incremental）。
        UNEXPECTED_FILLED 的订单回报（cumulative = 整单 sz）与 userFills 会看到同一笔：
        FSM 持锁调用 place_entropy_alo，返回后立刻对账，此时 WS 任务往往还没跑完，
        所以必须在订单回报里先入账；userFills 若发现该 oid 已关闭则跳过。
        若 WS 先到，这里只补 sz 与已入账数量的差额，再关闭 oid。
        """
        if qty <= 0:
            return
        if oid is None:
            if cumulative:
                logger.warning(
                    "[LIVE ALO_FILLED] 订单回报缺少 oid，已按 sz=%.4f 计入内存仓位；"
                    "若 userFills 再推同一笔将无法去重",
                    qty,
                )
            self._pos_entropy += qty if is_buy else -qty
            return

        already = self._hl_fill_qty_by_oid.get(oid, 0.0)
        if cumulative:
            delta = qty - already
            if delta > 1e-12:
                self._pos_entropy += delta if is_buy else -delta
                already += delta
            self._hl_fill_closed_oids.add(oid)
        else:
            if oid in self._hl_fill_closed_oids:
                logger.info(
                    "[LIVE HL FILL] oid=%s 已由 UNEXPECTED_FILLED 入账，跳过内存仓位重复累计 qty=%.4f",
                    oid,
                    qty,
                )
                return
            self._pos_entropy += qty if is_buy else -qty
            already += qty

        self._hl_fill_qty_by_oid.pop(oid, None)
        self._hl_fill_qty_by_oid[oid] = already
        while len(self._hl_fill_qty_by_oid) > 1024:
            oldest = next(iter(self._hl_fill_qty_by_oid))
            self._hl_fill_qty_by_oid.pop(oldest, None)
            self._hl_fill_closed_oids.discard(oldest)

    async def get_positions(self) -> Tuple[float, float]:
        """高频主循环直接读内存缓存，0 REST 请求，彻底避免触发 WAF。"""
        return self._pos_entropy, self._pos_lighter

    async def _get_hl_position(self) -> float:
        state = await asyncio.to_thread(self._hl_info.user_state, self._hl_account, "io")
        for ap in state.get("assetPositions", []):
            pos = ap.get("position") or {}
            if pos.get("coin") == self.entropy_coin:
                return float(pos.get("szi", 0.0))
        return 0.0

    async def _get_lighter_position(self) -> float:
        resp = await self._lt_account_api.account(
            by="index", value=str(self._lt_account_index)
        )
        accounts = getattr(resp, "accounts", None) or []
        if not accounts:
            return 0.0
        positions = getattr(accounts[0], "positions", None) or []
        for p in positions:
            if int(getattr(p, "market_id", -1)) == self.spec.market_id:
                sign = 1.0 if int(getattr(p, "sign", 1)) >= 0 else -1.0
                return sign * abs(float(getattr(p, "position", 0.0)))
        return 0.0

    async def emergency_flatten_all(self) -> None:
        """双边 reduce_only 强平兜底。"""
        logger.warning("[EMERGENCY_FLATTEN] 开始核对并强平双边残仓...")
        try:
            pos_e = await self._get_hl_position()
            flat_sz = round(abs(pos_e), self.common_size_decimals)
            if flat_sz > 0 and abs(pos_e) >= 10 ** (-self.common_size_decimals):
                is_buy = pos_e < 0
                l_bbo = self._get_lighter_bbo()
                ref = (l_bbo.ask * 1.01 if is_buy else l_bbo.bid * 0.99) if l_bbo else 0.0
                if ref > 0:
                    await asyncio.to_thread(
                        self._hl_exchange.order,
                        self.entropy_coin,
                        is_buy,
                        flat_sz,
                        round(ref, self.spec.price_decimals),
                        {"limit": {"tif": "Ioc"}},
                        True,  # reduce_only
                    )
                    logger.warning("[EMERGENCY_FLATTEN] 已发送 HL reduce_only IOC 平仓 qty=%.4f", flat_sz)
        except Exception as exc:
            logger.error("[EMERGENCY_FLATTEN] HL 平仓异常: %s", exc)

        try:
            try:
                pos_l = await self._get_lighter_position()
            except Exception as rest_exc:
                logger.warning(
                    "[EMERGENCY_FLATTEN] Lighter REST 查仓失败 (%s)，降级使用本地内存仓位 %.4f",
                    rest_exc,
                    self._pos_lighter,
                )
                pos_l = self._pos_lighter

            if abs(pos_l) >= 10 ** (-self.common_size_decimals):
                l_bbo = self._get_lighter_bbo()
                if l_bbo is not None:
                    side = "BUY" if pos_l < 0 else "SELL"
                    await self.hedge_lighter_ioc(side, abs(pos_l), l_bbo, reduce_only=True)
                    logger.warning("[EMERGENCY_FLATTEN] 已完成 Lighter reduce_only IOC 平仓 qty=%.4f", abs(pos_l))
        except Exception as exc:
            logger.error("[EMERGENCY_FLATTEN] Lighter 平仓异常: %s", exc)
