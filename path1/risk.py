from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Optional, Tuple

# 硬编码安全红线，禁止通过配置放大
HARD_MAX_NOTIONAL_USD: float = 50.0


def verify_live_authorization(cli_live_flag: bool) -> bool:
    """双重授权校验：必须同时满足 --live 且 PERPDEX_DRY_RUN=false 才允许实盘。"""
    env_dry_run = os.environ.get("PERPDEX_DRY_RUN", "true").strip().lower()
    if cli_live_flag and env_dry_run == "false":
        return True
    if cli_live_flag and env_dry_run != "false":
        raise RuntimeError(
            "安全红线拦截：传入了 --live，但环境变量 PERPDEX_DRY_RUN 未显式设为 'false'。"
        )
    return False


@dataclass(frozen=True)
class RiskConfig:
    symbol: str = "MU"
    max_notional_usd: float = HARD_MAX_NOTIONAL_USD
    max_net_exposure_usd: float = HARD_MAX_NOTIONAL_USD

    # L1: 事前报价与行情新鲜度
    stale_book_ms: float = 15000.0         # 放宽至 15s，避免盘口安静期被误杀回 IDLE
    price_tick_size: float = 0.01          # MU price_decimals=2，用于 Alo 贴盘口 1 tick 钳位
    base_cushion_bps: float = 4.0          # 覆盖 1.1s 撤单漂移 + Lighter 2bps 滑点预留 + 目标利润
    lighter_slip_reserve_bps: float = 2.0

    # L2: 事中防抖与超时
    requote_hysteresis_bps: float = 1.8    # 改价死区，避免频繁进入 700ms 撤单盲区
    hedge_timeout_ms: float = 1500.0

    # L3: 事后残仓对账
    min_size_epsilon: float = 1e-4         # MU size_decimals=4
    max_unhedged_sec: float = 3.0

    # L4: 全局熔断
    daily_loss_limit_usd: float = -3.0
    toxic_loss_threshold_bps: float = -3.0
    toxic_consecutive_limit: int = 3
    toxic_cooldown_sec: float = 900.0      # 15 分钟冷却
    cancel_spike_ms: float = 1500.0
    cancel_spike_consecutive_limit: int = 2
    max_single_hedge_slip_bps: float = 10.0

    def __post_init__(self) -> None:
        if self.max_notional_usd > HARD_MAX_NOTIONAL_USD:
            raise ValueError(f"单笔名义上限严禁超过 ${HARD_MAX_NOTIONAL_USD}")
        if self.max_net_exposure_usd > HARD_MAX_NOTIONAL_USD:
            raise ValueError(f"最大净敞口严禁超过 ${HARD_MAX_NOTIONAL_USD}")


@dataclass
class RiskState:
    realized_pnl_usd: float = 0.0
    consecutive_toxic_fills: int = 0
    consecutive_cancel_spikes: int = 0
    cooldown_until_ts: float = 0.0
    unhedged_since_ts: Optional[float] = None
    halted: bool = False
    halt_reason: str = ""


class RiskGuard:
    def __init__(self, config: RiskConfig) -> None:
        self.cfg = config
        self.state = RiskState()

    # ---------- L1: 事前校验 ----------
    def can_quote(
        self,
        now_ms: float,
        entropy_book_ts_ms: float,
        lighter_book_ts_ms: float,
        ws_healthy: bool,
        net_pos_qty: float,
        order_notional_usd: float,
    ) -> Tuple[bool, str]:
        if self.state.halted:
            return False, f"HALTED:{self.state.halt_reason}"
        if time.time() < self.state.cooldown_until_ts:
            return False, "TOXIC_COOLDOWN"
        if not ws_healthy:
            return False, "WS_UNHEALTHY"
        if (now_ms - entropy_book_ts_ms) > self.cfg.stale_book_ms:
            return False, "ENTROPY_BOOK_STALE"
        if (now_ms - lighter_book_ts_ms) > self.cfg.stale_book_ms:
            return False, "LIGHTER_BOOK_STALE"
        if abs(net_pos_qty) > self.cfg.min_size_epsilon:
            return False, "NON_ZERO_NET_EXPOSURE"
        if order_notional_usd > self.cfg.max_notional_usd:
            return False, "EXCEEDS_MAX_NOTIONAL"
        return True, "OK"

    def compute_safe_quote_price(
        self, side: str, lighter_bid: float, lighter_ask: float, vol_1s_bps: float = 0.0
    ) -> float:
        """按 Lighter BBO 与动态安全垫计算 Entropy 挂单保护价。"""
        total_bps = self.cfg.base_cushion_bps + vol_1s_bps
        if side == "BUY":
            return lighter_bid * (1.0 - total_bps / 10_000.0)
        return lighter_ask * (1.0 + total_bps / 10_000.0)

    def clamp_post_only_price(
        self, side: str, target_px: float, entropy_bid: float, entropy_ask: float
    ) -> float:
        """
        Post-Only (Alo) 贴盘口保护钳位：
        - 买单最高只挂到 entropy_ask - tick_size，避免高基差时段反复吃 Alo 拒单；
        - 卖单最低只挂到 entropy_bid + tick_size。
        """
        tick = self.cfg.price_tick_size
        if side == "BUY":
            clamped = min(target_px, entropy_ask - tick)
        else:
            clamped = max(target_px, entropy_bid + tick)
        return round(clamped, 4)

    # ---------- L2: 事中改价死区 ----------
    def should_requote(self, current_quote_px: float, target_quote_px: float) -> bool:
        if current_quote_px <= 0:
            return True
        diff_bps = abs(target_quote_px - current_quote_px) / current_quote_px * 10_000.0
        return diff_bps >= self.cfg.requote_hysteresis_bps

    # ---------- L3: 事后敞口监控 ----------
    def check_unhedged_timeout(self, net_pos_qty: float) -> bool:
        """返回 True 表示残余敞口超时，必须触发 EMERGENCY_FLATTEN。"""
        if abs(net_pos_qty) <= self.cfg.min_size_epsilon:
            self.state.unhedged_since_ts = None
            return False
        now = time.time()
        if self.state.unhedged_since_ts is None:
            self.state.unhedged_since_ts = now
            return False
        return (now - self.state.unhedged_since_ts) >= self.cfg.max_unhedged_sec

    # ---------- L4: 熔断器更新 ----------
    def record_cancel_latency(self, cancel_ms: float) -> Optional[str]:
        if cancel_ms > self.cfg.cancel_spike_ms:
            self.state.consecutive_cancel_spikes += 1
            if self.state.consecutive_cancel_spikes >= self.cfg.cancel_spike_consecutive_limit:
                return self._halt(f"ENTROPY_CANCEL_SPIKE_{cancel_ms:.1f}ms")
        else:
            self.state.consecutive_cancel_spikes = 0
        return None

    def record_hedge_result(
        self, realized_pnl_usd: float, net_edge_bps: float, lighter_slip_bps: float
    ) -> Optional[str]:
        self.state.realized_pnl_usd += realized_pnl_usd

        if self.state.realized_pnl_usd <= self.cfg.daily_loss_limit_usd:
            return self._halt(f"DAILY_LOSS_LIMIT_{self.state.realized_pnl_usd:.2f}USD")

        if lighter_slip_bps > self.cfg.max_single_hedge_slip_bps:
            return self._halt(f"LIGHTER_SLIP_SPIKE_{lighter_slip_bps:.2f}bps")

        if net_edge_bps < self.cfg.toxic_loss_threshold_bps:
            self.state.consecutive_toxic_fills += 1
            if self.state.consecutive_toxic_fills >= self.cfg.toxic_consecutive_limit:
                self.state.cooldown_until_ts = time.time() + self.cfg.toxic_cooldown_sec
                self.state.consecutive_toxic_fills = 0
                return "TOXIC_COOLDOWN_TRIGGERED"
        else:
            self.state.consecutive_toxic_fills = 0
        return None

    def _halt(self, reason: str) -> str:
        self.state.halted = True
        self.state.halt_reason = reason
        return reason
