from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
import time
from pathlib import Path

from path1.feeds import DualBookFeed, fetch_lighter_market_spec
from path1.fsm import BBO, Path1FSM, ShadowGateway, State
from path1.risk import HARD_MAX_NOTIONAL_USD, RiskConfig
from path1.shadow_matcher import ShadowMatcher

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("path1.main")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="perpdex 路径 1 Shadow/Paper 原型运行入口")
    parser.add_argument("--symbol", default="MU", help="标的符号，默认 MU（对应 Entropy io:MU 与 Lighter MU）")
    parser.add_argument("--side", choices=["BUY", "SELL"], default="BUY", help="单向测试挂单方向，默认 BUY")
    parser.add_argument("--notional", type=float, default=50.0, help=f"单笔名义金额上限（硬上限 ${HARD_MAX_NOTIONAL_USD}）")
    parser.add_argument("--cushion-bps", type=float, default=4.0, help="L1 基础安全垫（bps），默认 4.0")
    parser.add_argument("--hysteresis-bps", type=float, default=1.8, help="L2 改价死区（bps），默认 1.8")
    parser.add_argument("--strict-cross", action="store_true", default=True, help="严格打穿挂单价才判定成交（默认开启）")
    parser.add_argument("--touch-fill", action="store_true", help="触价即判定成交（用于毒流压力测试，覆盖 --strict-cross）")
    parser.add_argument("--duration-min", type=float, default=0.0, help="运行时长（分钟），0 表示持续运行直到 Ctrl+C")
    parser.add_argument("--out-dir", type=Path, default=Path("."), help="纸面交易 CSV 输出目录")
    parser.add_argument("--live", action="store_true", help="实盘开关（当前原型阶段未接入 LiveGateway，传入将拦截）")
    return parser.parse_args()


async def run_shadow_matcher_loop(
    matcher: ShadowMatcher,
    stop_event: asyncio.Event,
    interval_sec: float = 0.025,
) -> None:
    """独立并发协程：即使 FSM 阻塞在 CANCELING 750-1050ms 睡眠中，也能持续检测穿价竞态成交。"""
    while not stop_event.is_set():
        try:
            await matcher.on_tick()
        except Exception as exc:
            logger.warning("ShadowMatcher 轮询异常: %s", exc)
        await asyncio.sleep(interval_sec)


async def main() -> int:
    args = parse_args()

    if args.live:
        logger.error("当前版本仅启用 DRY_RUN Shadow Mode，LiveGateway 尚未接入，已拦截实盘启动。")
        return 2

    # 1. 动态解析 Lighter 标的规格（严禁硬编码）
    logger.info("正在从 Lighter /api/v1/orderBookDetails 解析 %s 规格...", args.symbol)
    lighter_spec = await fetch_lighter_market_spec(args.symbol)
    logger.info("Lighter 规格就绪: %s", lighter_spec)

    # 2. 初始化风控配置与双边行情订阅
    risk_cfg = RiskConfig(
        symbol=lighter_spec.symbol,
        max_notional_usd=args.notional,
        max_net_exposure_usd=args.notional,
        base_cushion_bps=args.cushion_bps,
        requote_hysteresis_bps=args.hysteresis_bps,
        min_size_epsilon=10 ** (-lighter_spec.size_decimals),
    )
    feed = DualBookFeed(symbol=lighter_spec.symbol, lighter_spec=lighter_spec)

    # 3. 初始化 Shadow 网关（注入双边 BBO 回调以支持真实 Alo 拒单）、状态机与并发成交判定器
    shadow_gw = ShadowGateway(
        get_latest_lighter_bbo=lambda: feed.lighter_bbo,
        get_latest_entropy_bbo=lambda: feed.entropy_bbo,
    )
    fsm = Path1FSM(
        risk_cfg=risk_cfg,
        gateway=shadow_gw,
        cli_live=False,
        out_dir=args.out_dir,
    )
    strict_cross = not args.touch_fill
    matcher = ShadowMatcher(
        fsm=fsm,
        shadow_gw=shadow_gw,
        feed=feed,
        strict_cross=strict_cross,
    )

    # 4. 优雅退出信号绑定
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    feed_task = asyncio.create_task(feed.run(), name="dual_book_feed")
    matcher_task = asyncio.create_task(
        run_shadow_matcher_loop(matcher, stop_event), name="shadow_matcher"
    )
    fsm.start()

    start_ts = time.time()
    last_summary_ts = start_ts
    deadline_ts = (start_ts + args.duration_min * 60.0) if args.duration_min > 0 else None

    logger.info(
        "[SHADOW MODE 启动] symbol=%s side=%s max_notional=$%.1f cushion=%.1fbps strict_cross=%s -> %s",
        risk_cfg.symbol,
        args.side,
        risk_cfg.max_notional_usd,
        risk_cfg.base_cushion_bps,
        strict_cross,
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

            # 每 60 秒打印一次运行摘要（新增 alo_rej 计数）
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
                    matcher.resting_fills,
                    matcher.cancel_race_fills,
                    shadow_gw.alo_rejections,
                    fsm.risk.state.realized_pnl_usd,
                )

            await asyncio.sleep(0.05)  # 50ms 调度周期
    finally:
        logger.info("正在关闭行情订阅与成交判定器并汇总结果...")
        stop_event.set()
        feed.stop()
        for task in (matcher_task, feed_task):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        elapsed_min = (time.time() - start_ts) / 60.0
        logger.info(
            "=== Shadow Mode 汇总 === 运行=%.1fmin | 最终状态=%s | 正常成交=%d | 撤单竞态成交=%d | Alo拒单=%d | 累计PnL=$%.4f | CSV=%s",
            elapsed_min,
            fsm.state.name,
            matcher.resting_fills,
            matcher.cancel_race_fills,
            shadow_gw.alo_rejections,
            fsm.risk.state.realized_pnl_usd,
            fsm.csv_path,
        )
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))