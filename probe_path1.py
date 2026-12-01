"""路径 1 延迟与滑点实盘探针（独立脚本，默认 DRY_RUN=True，密钥仅从环境变量读取）。"""

import csv
import os
import time
from dataclasses import dataclass, asdict
from pathlib import Path

import numpy as np

# 安全开关：确认参数无误后再改为 False
DRY_RUN = True
MAX_NOTIONAL_USD = 50.0
OUT_CSV = Path("probe_results.csv")


@dataclass
class ProbeRecord:
    venue: str
    account_tier: str
    symbol: str
    action: str               # "POST_ONLY_PLACE" | "POST_ONLY_CANCEL" | "IOC_BUY" | "IOC_SELL"
    ts_send_ns: int
    ts_ack_ns: int
    latency_ms: float
    ref_bbo_px: float         # 发单瞬间本地看到的对价 (买看 ask1, 卖看 bid1)
    fill_px: float | None     # 实际成交均价 (挂撤探针为 None)
    slippage_bps: float | None
    status: str


def calc_slippage_bps(side: str, ref_px: float, fill_px: float | None) -> float | None:
    """正值表示不利滑点（买贵了/卖便宜了），负值表示价格改善。"""
    if fill_px is None or ref_px <= 0:
        return None
    if side == "BUY":
        return (fill_px - ref_px) / ref_px * 10000.0
    return (ref_px - fill_px) / ref_px * 10000.0


def probe_entropy_post_only(hl_exchange, hl_info, coin: str = "io:MU", rounds: int = 50) -> list[ProbeRecord]:
    """
    测试 Entropy (Hyperliquid HIP-3) 远离盘口 5% 的 Post-Only 挂单与撤单延迟。
    """
    records: list[ProbeRecord] = []
    for i in range(rounds):
        l2 = hl_info.l2_snapshot(coin)
        bid1 = float(l2["levels"][0][0]["px"])
        safe_px = round(bid1 * 0.95, 2)  # 远离盘口 5%，确保不成交
        sz = round(min(20.0, MAX_NOTIONAL_USD) / safe_px, 2)

        t1 = time.time_ns()
        if DRY_RUN:
            time.sleep(0.04)
            oid = f"dry_{i}"
            status = "DRY_OK"
        else:
            resp = hl_exchange.order(
                coin, True, sz, safe_px, {"limit": {"tif": "Alo"}}
            )
            status = resp.get("status", "unknown")
            oid = resp["response"]["data"]["statuses"][0]["resting"]["oid"]
        t2 = time.time_ns()

        records.append(ProbeRecord(
            venue="entropy_hl", account_tier="hip3", symbol=coin,
            action="POST_ONLY_PLACE", ts_send_ns=t1, ts_ack_ns=t2,
            latency_ms=(t2 - t1) / 1e6, ref_bbo_px=bid1,
            fill_px=None, slippage_bps=None, status=status,
        ))

        time.sleep(0.2)

        t3 = time.time_ns()
        if DRY_RUN:
            time.sleep(0.04)
            c_status = "DRY_OK"
        else:
            c_resp = hl_exchange.cancel(coin, oid)
            c_status = c_resp.get("status", "unknown")
        t4 = time.time_ns()

        records.append(ProbeRecord(
            venue="entropy_hl", account_tier="hip3", symbol=coin,
            action="POST_ONLY_CANCEL", ts_send_ns=t3, ts_ack_ns=t4,
            latency_ms=(t4 - t3) / 1e6, ref_bbo_px=bid1,
            fill_px=None, slippage_bps=None, status=c_status,
        ))
        time.sleep(0.5)
    return records


def probe_lighter_ioc(
    lt_client,
    get_best_bbo_fn,
    market_id: int,
    symbol: str = "MU",
    tier: str = "standard",
    pairs: int = 20,
) -> list[ProbeRecord]:
    """
    测试 Lighter IOC 吃单延迟与真实实现滑点：买 1 笔 -> 隔 3 秒卖平 1 笔。
    get_best_bbo_fn(market_id) 应从本地实时 WS 订单簿读取 (bid1, ask1)。
    """
    records: list[ProbeRecord] = []
    for _ in range(pairs):
        for side in ("BUY", "SELL"):
            bid1, ask1 = get_best_bbo_fn(market_id)
            ref_px = ask1 if side == "BUY" else bid1
            sz = round(min(25.0, MAX_NOTIONAL_USD) / ref_px, 2)
            # 给 30 bps 保护限价，确保 IOC 能成交并测出真实滑点
            limit_px = ref_px * (1.003 if side == "BUY" else 0.997)

            t1 = time.time_ns()
            if DRY_RUN:
                time.sleep(0.31 if tier == "standard" else 0.15)
                fill_px = ref_px * (1.0002 if side == "BUY" else 0.9998)
                status = "DRY_FILLED"
            else:
                # 替换为 lighter-sdk 实际 IOC 下单并等待成交回报的调用
                res = lt_client.create_ioc_order(
                    market_id=market_id,
                    is_ask=(side == "SELL"),
                    size=sz,
                    price=limit_px,
                )
                fill_px = float(res["avg_fill_price"]) if res.get("filled_size", 0) > 0 else None
                status = res.get("status", "unknown")
            t2 = time.time_ns()

            records.append(ProbeRecord(
                venue="lighter", account_tier=tier, symbol=symbol,
                action=f"IOC_{side}", ts_send_ns=t1, ts_ack_ns=t2,
                latency_ms=(t2 - t1) / 1e6, ref_bbo_px=ref_px,
                fill_px=fill_px, slippage_bps=calc_slippage_bps(side, ref_px, fill_px),
                status=status,
            ))
            time.sleep(3.0)
    return records


def summarize_and_save(records: list[ProbeRecord]) -> None:
    if not records:
        return
    with OUT_CSV.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(asdict(records[0]).keys()))
        writer.writeheader()
        for r in records:
            writer.writerow(asdict(r))

    print(f"\n=== 探针汇总 ({len(records)} 条，已写入 {OUT_CSV}) ===")
    groups: dict[tuple[str, str, str], list[ProbeRecord]] = {}
    for r in records:
        groups.setdefault((r.venue, r.account_tier, r.action), []).append(r)

    for (venue, tier, action), grp in sorted(groups.items()):
        lats = [x.latency_ms for x in grp]
        slips = [x.slippage_bps for x in grp if x.slippage_bps is not None]
        lat_str = f"P50={np.percentile(lats, 50):.1f}ms P95={np.percentile(lats, 95):.1f}ms P99={np.percentile(lats, 99):.1f}ms"
        if slips:
            slip_str = f" | Slip P50={np.percentile(slips, 50):.2f}bps P95={np.percentile(slips, 95):.2f}bps"
        else:
            slip_str = ""
        print(f"{venue:<11} [{tier:<8}] {action:<17} n={len(grp):<3} | {lat_str}{slip_str}")