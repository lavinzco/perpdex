from __future__ import annotations

import asyncio
import csv
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum, auto
from pathlib import Path
from typing import Callable, Optional, Protocol, Tuple

from .risk import RiskConfig, RiskGuard, verify_live_authorization


class State(Enum):
    INIT = auto()
    IDLE = auto()
    QUOTING = auto()
    RESTING = auto()
    CANCELING = auto()
    HEDGING = auto()
    RECONCILING = auto()
    EMERGENCY_FLATTEN = auto()
    HALTED = auto()


@dataclass
class BBO:
    bid: float
    ask: float
    ts_ms: float


@dataclass
class ActiveOrder:
    order_id: str
    side: str          # "BUY" | "SELL"
    price: float
    qty: float


@dataclass
class HedgeFill:
    filled_qty: float
    avg_price: float
    e2e_ms: float
    slippage_bps: float


class ExecutionGateway(Protocol):
    alo_rejections: int
    common_size_decimals: int

    async def place_entropy_alo(self, side: str, price: float, qty: float) -> Tuple[str, Optional[str], float]:
        ...

    async def cancel_entropy_order(self, order_id: str) -> Tuple[bool, float]:
        ...

    async def hedge_lighter_ioc(self, side: str, qty: float, ref_bbo: BBO) -> HedgeFill:
        ...

    async def get_positions(self) -> Tuple[float, float]:
        ...

    async def emergency_flatten_all(self) -> None:
        ...


class ShadowGateway:
    def __init__(
        self,
        get_latest_lighter_bbo: Callable[[], Optional[BBO]],
        get_latest_entropy_bbo: Callable[[], Optional[BBO]],
        size_decimals: int = 4,
    ) -> None:
        self._get_lighter_bbo = get_latest_lighter_bbo
        self._get_entropy_bbo = get_latest_entropy_bbo
        self._pos_entropy = 0.0
        self._pos_lighter = 0.0
        self._seq = 0
        self.alo_rejections = 0
        # Shadow 不读 HL meta。精度来自 Lighter 规格（缺省 4，与原先 FSM round(..., 4) 一致）。
        self.common_size_decimals = size_decimals

    async def place_entropy_alo(self, side: str, price: float, qty: float) -> Tuple[str, Optional[str], float]:
        await asyncio.sleep(random.uniform(0.35, 0.47))
        e_bbo = self._get_entropy_bbo()
        if e_bbo is not None:
            if (side == "BUY" and price >= e_bbo.ask) or (side == "SELL" and price <= e_bbo.bid):
                self.alo_rejections += 1
                return "REJECTED", None, 0.0
        self._seq += 1
        return "OK_RESTING", f"shadow_oid_{self._seq}", 0.0

    async def cancel_entropy_order(self, order_id: str) -> Tuple[bool, float]:
        delay = 1.05 if random.random() < 0.05 else random.uniform(0.65, 0.78)
        t0 = time.perf_counter()
        await asyncio.sleep(delay)
        return True, (time.perf_counter() - t0) * 1000.0

    async def hedge_lighter_ioc(self, side: str, qty: float, ref_bbo: BBO) -> HedgeFill:
        t0 = time.perf_counter()
        await asyncio.sleep(random.uniform(0.155, 0.195))
        delayed_bbo = self._get_lighter_bbo() or ref_bbo
        fill_px = delayed_bbo.ask if side == "BUY" else delayed_bbo.bid
        ref_px = ref_bbo.ask if side == "BUY" else ref_bbo.bid
        slip_bps = (
            ((fill_px - ref_px) / ref_px * 10_000.0)
            if side == "BUY"
            else ((ref_px - fill_px) / ref_px * 10_000.0)
        )
        self._pos_lighter += qty if side == "BUY" else -qty
        return HedgeFill(
            filled_qty=qty,
            avg_price=fill_px,
            e2e_ms=(time.perf_counter() - t0) * 1000.0,
            slippage_bps=slip_bps,
        )

    def simulate_entropy_fill(self, side: str, qty: float) -> None:
        self._pos_entropy += qty if side == "BUY" else -qty

    async def get_positions(self) -> Tuple[float, float]:
        return self._pos_entropy, self._pos_lighter

    async def emergency_flatten_all(self) -> None:
        self._pos_entropy = 0.0
        self._pos_lighter = 0.0


class Path1FSM:
    """路径 1 单槽位串行状态机。"""

    def __init__(
        self,
        risk_cfg: RiskConfig,
        gateway: ExecutionGateway,
        cli_live: bool = False,
        out_dir: Path = Path("."),
    ) -> None:
        self.is_live = verify_live_authorization(cli_live)
        self.data_kind = "live" if self.is_live else "shadow_paper"
        self.risk = RiskGuard(risk_cfg)
        self.gw = gateway
        self.state = State.INIT
        self.active_order: Optional[ActiveOrder] = None

        self.resting_fills = 0
        self.cancel_race_fills = 0
        self._pending_fill: Optional[Tuple[str, float, float]] = None
        self._lock = asyncio.Lock()

        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        prefix = "live_trades" if self.is_live else "paper_trades"
        self.csv_path = out_dir / f"{prefix}_{ts}.csv"
        self._init_csv()

    def _init_csv(self) -> None:
        with self.csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "ts_utc", "data_kind", "fill_tag", "symbol", "entropy_side",
                "entropy_px", "qty", "lighter_px", "lighter_e2e_ms",
                "lighter_slip_bps", "net_edge_bps", "realized_pnl_usd",
            ])

    def start(self) -> None:
        self.state = State.IDLE

    async def on_entropy_ws_fill(self, side: str, filled_qty: float, fill_px: float, lighter_bbo: BBO) -> None:
        """私有 WS 成交回调：处理 RESTING 正常成交与 CANCELING 竞态成交。"""
        if self.state == State.CANCELING:
            self._pending_fill = (side, filled_qty, fill_px)
            return

        async with self._lock:
            if self.state in (State.RESTING, State.QUOTING):
                self.active_order = None
                self.resting_fills += 1
                await self._execute_hedge_and_reconcile(
                    side, filled_qty, fill_px, lighter_bbo, fill_tag="RESTING_FILL"
                )

    async def on_market_tick(
        self,
        entropy_bbo: BBO,
        lighter_bbo: BBO,
        ws_healthy: bool,
        desired_side: str = "BUY",
    ) -> None:
        async with self._lock:
            if self.state in (State.HALTED, State.HEDGING, State.RECONCILING, State.EMERGENCY_FLATTEN):
                return

            now_ms = time.time() * 1000.0
            pos_e, pos_l = await self.gw.get_positions()
            net_pos = pos_e + pos_l

            if self.risk.check_unhedged_timeout(net_pos):
                await self._emergency_flatten("UNHEDGED_TIMEOUT")
                return

            raw_target_px = self.risk.compute_safe_quote_price(
                desired_side, lighter_bbo.bid, lighter_bbo.ask
            )
            target_px = self.risk.clamp_post_only_price(
                desired_side, raw_target_px, entropy_bbo.bid, entropy_bbo.ask
            )
            if target_px <= 0:
                return
            qty = round(self.risk.cfg.max_notional_usd / target_px, self.gw.common_size_decimals)

            if self.state == State.IDLE:
                e_mid = 0.5 * (entropy_bbo.bid + entropy_bbo.ask)
                l_mid = 0.5 * (lighter_bbo.bid + lighter_bbo.ask)
                ok, _ = self.risk.can_quote(
                    now_ms,
                    entropy_bbo.ts_ms,
                    lighter_bbo.ts_ms,
                    ws_healthy,
                    net_pos,
                    qty * target_px,
                    entropy_mid=e_mid,
                    lighter_mid=l_mid,
                )
                if not ok:
                    return
                await self._place_quote(desired_side, target_px, qty, lighter_bbo)

            elif self.state == State.RESTING and self.active_order is not None:
                stale = (
                    not ws_healthy
                    or (now_ms - entropy_bbo.ts_ms) > self.risk.cfg.stale_book_ms
                    or (now_ms - lighter_bbo.ts_ms) > self.risk.cfg.stale_book_ms
                )
                if stale or self.risk.should_requote(self.active_order.price, target_px):
                    await self._cancel_resting(lighter_bbo)

    async def _place_quote(self, side: str, price: float, qty: float, lighter_bbo: BBO) -> None:
        self.state = State.QUOTING
        status, oid, fill_px = await self.gw.place_entropy_alo(side, price, qty)
        if status == "OK_RESTING" and oid:
            self.active_order = ActiveOrder(oid, side, price, qty)
            self.state = State.RESTING
        elif status == "UNEXPECTED_FILLED":
            self.active_order = None
            self.resting_fills += 1
            await self._execute_hedge_and_reconcile(
                side, qty, fill_px or price, lighter_bbo, fill_tag="UNEXPECTED_FILLED"
            )
        else:
            self.active_order = None
            self.state = State.IDLE

    async def _cancel_resting(self, lighter_bbo: BBO) -> None:
        assert self.active_order is not None
        oid = self.active_order.order_id
        self.state = State.CANCELING
        self._pending_fill = None

        _, cancel_ms = await self.gw.cancel_entropy_order(oid)
        self.active_order = None

        if halt_reason := self.risk.record_cancel_latency(cancel_ms):
            await self._emergency_flatten(halt_reason)
            return

        if self._pending_fill is not None:
            side, qty, fill_px = self._pending_fill
            self._pending_fill = None
            self.cancel_race_fills += 1
            await self._execute_hedge_and_reconcile(
                side, qty, fill_px, lighter_bbo, fill_tag="CANCEL_RACE_FILL"
            )
            return

        self.state = State.IDLE

    async def _execute_hedge_and_reconcile(
        self,
        entropy_side: str,
        filled_qty: float,
        entropy_px: float,
        lighter_bbo: BBO,
        fill_tag: str,
    ) -> None:
        self.state = State.HEDGING
        hedge_side = "SELL" if entropy_side == "BUY" else "BUY"

        try:
            fill = await asyncio.wait_for(
                self.gw.hedge_lighter_ioc(hedge_side, filled_qty, lighter_bbo),
                timeout=self.risk.cfg.hedge_timeout_ms / 1000.0,
            )
        except asyncio.TimeoutError:
            await self._emergency_flatten("LIGHTER_HEDGE_TIMEOUT")
            return

        pnl = (
            (fill.avg_price - entropy_px) * fill.filled_qty
            if entropy_side == "BUY"
            else (entropy_px - fill.avg_price) * fill.filled_qty
        )
        net_edge_bps = (pnl / (entropy_px * fill.filled_qty)) * 10_000.0
        self._log_trade(fill_tag, entropy_side, entropy_px, fill, net_edge_bps, pnl)

        risk_event = self.risk.record_hedge_result(pnl, net_edge_bps, fill.slippage_bps)

        self.state = State.RECONCILING
        pos_e, pos_l = await self.gw.get_positions()
        net_pos = pos_e + pos_l
        if abs(net_pos) > self.risk.cfg.min_size_epsilon:
            retry_side = "SELL" if net_pos > 0 else "BUY"
            await self.gw.hedge_lighter_ioc(retry_side, abs(net_pos), lighter_bbo)
            pos_e, pos_l = await self.gw.get_positions()
            if abs(pos_e + pos_l) > self.risk.cfg.min_size_epsilon:
                await self._emergency_flatten("RECONCILE_FAILED_AFTER_RETRY")
                return

        if self.risk.state.halted:
            await self._emergency_flatten(risk_event or "RISK_HALTED")
            return

        self.state = State.IDLE

    async def _emergency_flatten(self, reason: str) -> None:
        self.state = State.EMERGENCY_FLATTEN
        try:
            await self.gw.emergency_flatten_all()
        finally:
            self.risk.state.halted = True
            self.risk.state.halt_reason = reason
            self.state = State.HALTED

    def _log_trade(
        self,
        fill_tag: str,
        entropy_side: str,
        entropy_px: float,
        fill: HedgeFill,
        net_edge_bps: float,
        pnl: float,
    ) -> None:
        with self.csv_path.open("a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                datetime.now(timezone.utc).isoformat(),
                self.data_kind,
                fill_tag,
                self.risk.cfg.symbol,
                entropy_side,
                f"{entropy_px:.4f}",
                f"{fill.filled_qty:.4f}",
                f"{fill.avg_price:.4f}",
                f"{fill.e2e_ms:.2f}",
                f"{fill.slippage_bps:.3f}",
                f"{net_edge_bps:.3f}",
                f"{pnl:.5f}",
            ])
