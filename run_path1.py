from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
import time
from pathlib import Path
from typing import Optional

from path1.feeds import DualBookFeed, fetch_lighter_market_spec
from path1.fsm import Path1FSM, ShadowGateway, State
from path1.live_gateway import LiveGateway
from path1.risk import HARD_MAX_NOTIONAL_USD, RiskConfig, verify_live_authorization
from path1.shadow_matcher import ShadowMatcher

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("path1.main")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="perpdex 路径 1 Shadow / 实盘运行入口")
    parser.add_argument("--symbol", default="MU", help="标的符号，默认 MU")
    parser.add_argument("--side", choices=["BUY", "SELL"], default="BUY", help="挂单方向，默认 BUY")
    parser.add_argument("--notional", type=float, default=50.0, help=f"单笔名义上限（硬上限 ${HARD_MAX_NOTIONAL_USD}）")
    parser.add_argument("--cushion-bps", type=float, default=4.0, help="L1 基础安全垫（bps），默认 4.0")
    parser.add_argument("--hysteresis-bps", type=float, default=1.8, help="L2 改价死区（bps），默认 1.8")
    parser.add_argument("--strict-cross", action="store_true", default=True, help="Shadow 严格穿价判定")
    parser.add_argument("--touch-fill", action="store_true", help="Shadow 触价即成交")
    parser.add_argument("--duration-min", type=float, default=0.0, help="运行时长（分钟），0 表示持续运行")
    parser.add_argument("--out-dir", type=Path, default=Path("."), help="CSV 输出目录")
    parser.add_argument("--live", action="store_true", help="实盘开关（需同时设置 PERPDEX_DRY_RUN=false）")
    return parser.parse_args()


async def run_shadow_matcher_loop(
    matcher: ShadowMatcher, stop_event: asyncio.Event, interval_sec: float = 0.025
) -> None:
    while not stop_event.is_set():
        try:
            await matcher.on_tick()
        except Exception as exc:
            logger.warning("ShadowMatcher 轮询异常: %s", exc)
        await asyncio.sleep(interval_sec)


async def main() -> int:
    args = parse_args()
    is_live = verify_live_authorization(args.live)

    logger.info("正在从 Lighter /api/v1/orderBookDetails 解析 %s 规格...", args.symbol)
    lighter_spec = await fetch_lighter_market_spec(args.symbol)
    logger.info("Lighter 规格就绪: %s", lighter_spec)

    feed = DualBookFeed(symbol=lighter_spec.symbol, lighter_spec=lighter_spec)

    live_gw: Optional[LiveGateway] = None
    matcher: Optional[ShadowMatcher] = None
    bg_tasks = []
    fsm_holder: list[Path1FSM] = []

    if is_live:
        async def _on_live_fill(side: str, qty: float, px: float, l_bbo) -> None:
            if fsm_holder:
                await fsm_holder[0].on_entropy_ws_fill(side, qty, px, l_bbo)

        live_gw = LiveGateway(
            symbol=lighter_spec.symbol,
            lighter_spec=lighter_spec,
            get_latest_lighter_bbo=lambda: feed.lighter_bbo,
            on_entropy_fill=_on_live_fill,
        )
        try:
            await live_gw.connect_and_verify()
        except Exception:
            await live_gw.aclose()
            raise
        # 实盘残仓阈值跟双边共同精度，而不是仅 Lighter size_decimals。
        min_size_epsilon = 10 ** (-live_gw.common_size_decimals)
    else:
        # Shadow 不构造 LiveGateway，也不读 HL meta / 密钥。
        min_size_epsilon = 10 ** (-lighter_spec.size_decimals)

    risk_cfg = RiskConfig(
        symbol=lighter_spec.symbol,
        max_notional_usd=args.notional,
        max_net_exposure_usd=args.notional,
        price_tick_size=10 ** (-lighter_spec.price_decimals),
        base_cushion_bps=args.cushion_bps,
        requote_hysteresis_bps=args.hysteresis_bps,
        min_size_epsilon=min_size_epsilon,
    )

    if is_live:
        assert live_gw is not None
        fsm = Path1FSM(risk_cfg=risk_cfg, gateway=live_gw, cli_live=True, out_dir=args.out_dir)
        fsm_holder.append(fsm)
    else:
        shadow_gw = ShadowGateway(
            get_latest_lighter_bbo=lambda: feed.lighter_bbo,
            get_latest_entropy_bbo=lambda: feed.entropy_bbo,
            size_decimals=lighter_spec.size_decimals,
        )
        fsm = Path1FSM(risk_cfg=risk_cfg, gateway=shadow_gw, cli_live=False, out_dir=args.out_dir)
        matcher = ShadowMatcher(
            fsm=fsm, shadow_gw=shadow_gw, feed=feed, strict_cross=(not args.touch_fill)
        )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    bg_tasks.append(asyncio.create_task(feed.run(), name="dual_book_feed"))
    if is_live and live_gw is not None:
        bg_tasks.append(asyncio.create_task(live_gw.run_private_streams(), name="live_private_streams"))
    elif matcher is not None:
        bg_tasks.append(asyncio.create_task(run_shadow_matcher_loop(matcher, stop_event), name="shadow_matcher"))

    fsm.start()
    start_ts = time.time()
    last_summary_ts = start_ts
    deadline_ts = (start_ts + args.duration_min * 60.0) if args.duration_min > 0 else None

    mode_tag = "LIVE 实盘" if is_live else "SHADOW MODE"
    logger.info(
        "[%s 启动] symbol=%s side=%s max_notional=$%.1f cushion=%.1fbps -> %s",
        mode_tag,
        risk_cfg.symbol,
        args.side,
        risk_cfg.max_notional_usd,
        risk_cfg.base_cushion_bps,
        fsm.csv_path,
    )

    try:
        while not stop_event.is_set():
            now = time.time()
            if deadline_ts is not None and now >= deadline_ts:
                logger.info("达到预设运行时长 (%.1f 分钟)，准备退出。", args.duration_min)
                break
            if fsm.state == State.HALTED:
                logger.error("状态机已熔断停机: reason=%s", fsm.risk.state.halt_reason)
                break

            e_bbo = feed.entropy_bbo
            l_bbo = feed.lighter_bbo
            if e_bbo is not None and l_bbo is not None:
                await fsm.on_market_tick(
                    entropy_bbo=e_bbo,
                    lighter_bbo=l_bbo,
                    ws_healthy=feed.ws_healthy,
                    desired_side=args.side,
                )

            if now - last_summary_ts >= 60.0:
                last_summary_ts = now
                e_str = f"{e_bbo.bid:.2f}/{e_bbo.ask:.2f}" if e_bbo else "N/A"
                l_str = f"{l_bbo.bid:.2f}/{l_bbo.ask:.2f}" if l_bbo else "N/A"
                logger.info(
                    "[心跳] state=%s ws_ok=%s | entropy=%s lighter=%s | fills=(rest:%d, race:%d) alo_rej=%d | pnl=$%.4f",
                    fsm.state.name,
                    feed.ws_healthy,
                    e_str,
                    l_str,
                    fsm.resting_fills,
                    fsm.cancel_race_fills,
                    fsm.gw.alo_rejections,
                    fsm.risk.state.realized_pnl_usd,
                )

            await asyncio.sleep(0.05)
    finally:
        logger.info("正在收尾退出...")
        stop_event.set()
        if is_live and live_gw is not None:
            # 实盘退出前：先撤掉在途挂单，再强制核对并平掉双边残仓
            if fsm.active_order is not None:
                try:
                    await live_gw.cancel_entropy_order(fsm.active_order.order_id)
                except Exception as exc:
                    logger.warning("退出撤单异常: %s", exc)
            await live_gw.emergency_flatten_all()
            live_gw.stop()
            try:
                await live_gw.aclose()
            except Exception as exc:
                logger.warning("关闭 Lighter ApiClient 异常: %s", exc)

        feed.stop()
        for task in bg_tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        elapsed_min = (time.time() - start_ts) / 60.0
        logger.info(
            "=== %s 汇总 === 运行=%.1fmin | 最终状态=%s | 正常成交=%d | 撤单竞态成交=%d | Alo拒单=%d | 累计PnL=$%.4f | CSV=%s",
            mode_tag,
            elapsed_min,
            fsm.state.name,
            fsm.resting_fills,
            fsm.cancel_race_fills,
            fsm.gw.alo_rejections,
            fsm.risk.state.realized_pnl_usd,
            fsm.csv_path,
        )
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
