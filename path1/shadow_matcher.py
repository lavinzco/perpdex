from __future__ import annotations

import logging
from typing import Set

from .feeds import DualBookFeed
from .fsm import Path1FSM, ShadowGateway, State

logger = logging.getLogger("path1.shadow_matcher")


class ShadowMatcher:
    """
    纸上成交判定器：
    - 仅在 DRY_RUN Shadow 模式下启用。
    - 同时覆盖 RESTING 正常成交与 CANCELING 撤单窗口内的竞态成交。
    """

    def __init__(
        self,
        fsm: Path1FSM,
        shadow_gw: ShadowGateway,
        feed: DualBookFeed,
        strict_cross: bool = True,
    ) -> None:
        self.fsm = fsm
        self.shadow_gw = shadow_gw
        self.feed = feed
        # strict_cross=True: 必须盘口对手价严格打穿挂单价才算成交（更贴近无排队优先权的真实情况）
        # strict_cross=False: 触价即成交（用于压力测试高频成交与毒流）
        self.strict_cross = strict_cross

        # 防止同一笔模拟挂单在 CANCELING 等待期间被多个 tick 重复判定成交
        self._filled_order_ids: Set[str] = set()
        self.resting_fills: int = 0
        self.cancel_race_fills: int = 0

    async def on_tick(self) -> bool:
        """
        每次行情更新调用一次。返回 True 表示本次 tick 触发了纸上成交。
        """
        state = self.fsm.state
        order = self.fsm.active_order
        if state not in (State.RESTING, State.CANCELING) or order is None:
            return False

        if order.order_id in self._filled_order_ids:
            return False

        e_bbo = self.feed.entropy_bbo
        l_bbo = self.feed.lighter_bbo
        if e_bbo is None or l_bbo is None:
            return False

        if not self._is_crossed(order.side, order.price, e_bbo.bid, e_bbo.ask):
            return False

        # 锁定该笔订单已成交，避免重入
        self._filled_order_ids.add(order.order_id)
        if state == State.CANCELING:
            self.cancel_race_fills += 1
            fill_tag = "CANCEL_RACE_FILL"
        else:
            self.resting_fills += 1
            fill_tag = "RESTING_FILL"

        logger.info(
            "[SHADOW %s] oid=%s side=%s px=%.4f qty=%.4f | entropy_bbo=(%.4f/%.4f) lighter_bbo=(%.4f/%.4f)",
            fill_tag,
            order.order_id,
            order.side,
            order.price,
            order.qty,
            e_bbo.bid,
            e_bbo.ask,
            l_bbo.bid,
            l_bbo.ask,
        )

        # 1. 更新纸上 Entropy 持仓
        self.shadow_gw.simulate_entropy_fill(order.side, order.qty)
        # 2. 触发状态机 WS 成交回调（RESTING 直接对冲；CANCELING 写入 _pending_fill 等撤单返回后对冲）
        await self.fsm.on_entropy_ws_fill(order.side, order.qty, order.price, l_bbo)
        return True

    def _is_crossed(self, side: str, order_px: float, best_bid: float, best_ask: float) -> bool:
        if side == "BUY":
            return (best_ask < order_px) if self.strict_cross else (best_ask <= order_px)
        return (best_bid > order_px) if self.strict_cross else (best_bid >= order_px)