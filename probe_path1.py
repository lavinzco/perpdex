"""路径 1 延迟与滑点实盘探针（独立脚本，默认 DRY_RUN=True，密钥仅从环境变量读取）。"""

import asyncio
import csv
import json
import os
import sys
import threading
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import websockets

# 安全开关：确认参数无误后再改为 False（本期未授权实盘，入口会强制拦截 False）
DRY_RUN = True
MAX_NOTIONAL_USD = 50.0
OUT_CSV = Path("probe_results.csv")
OUT_META = Path("probe_results.meta.json")
BASELINE_COMMIT = "292305d2b2d32b3b7451e69a5d6216f472d35684"

DEFAULT_ENTROPY_COIN = "io:MU"
DEFAULT_LIGHTER_SYMBOL = "MU"
DEFAULT_LIGHTER_REST_URL = "https://mainnet.zklighter.elliot.ai"
DEFAULT_LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"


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


def summarize_and_save(records: list[ProbeRecord], failed_venues: dict[str, str] | None = None) -> None:
    if not records:
        return

    with OUT_CSV.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(asdict(records[0]).keys()))
        writer.writeheader()
        for r in records:
            writer.writerow(asdict(r))

    meta = {
        "dry_run": DRY_RUN,
        "data_kind": "synthetic" if DRY_RUN else "live",
        "baseline_commit": BASELINE_COMMIT,
        "record_count": len(records),
        "failed_venues": failed_venues or {},
        "warning": (
            "本次为 DRY_RUN 合成数据：Entropy 时延来自本地 sleep(0.04)，"
            "Lighter 时延来自本地 sleep，成交价与滑点为合成值，严禁当作真实时延或滑点。"
            if DRY_RUN else ""
        ),
    }
    OUT_META.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")

    if DRY_RUN:
        print("\n" + "=" * 72)
        print("[WARNING] 本次为 DRY_RUN 合成结果，非实测时延/滑点！")
        print("  - Entropy 时延来自本地 sleep(0.04)")
        print("  - Lighter 时延来自本地 sleep，成交价与滑点（约 +2.0 bps）为合成数据")
        print(f"  - 元数据已写入 {OUT_META}")
        print("=" * 72)

    if failed_venues:
        print(f"[WARNING] 部分场所执行失败: {failed_venues}")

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


# ==============================================================================
# 公开行情接线（仅主网公开只读接口，不初始化私钥或交易客户端）
# ==============================================================================

def build_hyperliquid_public_info(coin: str = DEFAULT_ENTROPY_COIN):
    """构造官方 Hyperliquid 主网 Info 客户端，显式加载 HIP-3 dex（如 'io'）并校验标的。"""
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
        raise RuntimeError(f"Hyperliquid '{coin}' 盘口为空，无法获取有效 bid1/ask1")
    return hl_info


def resolve_lighter_market_id(symbol: str = DEFAULT_LIGHTER_SYMBOL, base_url: str | None = None) -> int:
    """从 Lighter 官方公开 orderBookDetails 解析 symbol 对应的 market_id，禁止硬编码。"""
    rest_url = (base_url or os.environ.get("LIGHTER_URL") or DEFAULT_LIGHTER_REST_URL).rstrip("/")
    url = f"{rest_url}/api/v1/orderBookDetails"
    resp = httpx.get(url, timeout=15.0)
    resp.raise_for_status()
    payload = resp.json()
    details = payload.get("order_book_details")
    if not isinstance(details, list):
        raise RuntimeError(f"Lighter orderBookDetails 返回结构不符（缺少 order_book_details 数组）: {str(payload)[:200]}")

    target = symbol.strip().upper()
    for item in details:
        raw_sym = str(item.get("symbol", "")).strip().upper()
        base = raw_sym.split("-")[0]
        if raw_sym == target or base == target:
            status = item.get("status")
            if status not in (None, "active"):
                raise RuntimeError(f"Lighter 标的 '{raw_sym}' 状态为 '{status}'（非 active）")
            if "market_id" not in item:
                raise RuntimeError(f"Lighter 标的 '{raw_sym}' 缺少 market_id 字段")
            return int(item["market_id"])

    raise RuntimeError(f"Lighter orderBookDetails 中未找到符号 '{symbol}'")


class LighterPublicOrderBookWS:
    """
    通过 Lighter 官方公开 WS 维护本地实时订单簿：
    - 先收 subscribed/order_book 全量快照，再按 begin_nonce == prev_nonce 应用 update/order_book
    - 断序立即退订重订；每 60 秒发应用层 {"type": "ping"} 保活
    """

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
        self._thread = threading.Thread(target=self._run_thread, daemon=True)

    def start(self, timeout: float = 15.0) -> None:
        self._thread.start()
        if not self._ready.wait(timeout=timeout):
            self.stop()
            raise RuntimeError(f"Lighter WS 等待 market_id={self.market_id} 初始有效盘口超时（{timeout}s），err={self._error}")

    def stop(self) -> None:
        self._stop.set()

    def get_best_bbo(self, market_id: int) -> tuple[float, float]:
        if market_id != self.market_id:
            raise ValueError(f"请求的 market_id={market_id} 与订阅的 {self.market_id} 不一致")
        with self._lock:
            if not self._synced or not self._bids or not self._asks:
                raise RuntimeError(f"Lighter market_id={market_id} 本地订单簿未同步或为空（禁止编造 BBO）")
            bid1 = float(max(self._bids, key=float))
            ask1 = float(min(self._asks, key=float))
            return bid1, ask1

    def _run_thread(self) -> None:
        asyncio.run(self._ws_loop())

    async def _ws_loop(self) -> None:
        channel_sub = f"order_book/{self.market_id}"
        channel_prefix = f"order_book:{self.market_id}"

        while not self._stop.is_set():
            with self._lock:
                self._bids.clear()
                self._asks.clear()
                self._nonce = None
                self._synced = False
            ping_task = None
            try:
                async with websockets.connect(self.ws_url, ping_interval=20, ping_timeout=10) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "channel": channel_sub}))

                    async def _keepalive() -> None:
                        while not self._stop.is_set():
                            await asyncio.sleep(60)
                            await ws.send(json.dumps({"type": "ping"}))

                    ping_task = asyncio.create_task(_keepalive())

                    async for raw in ws:
                        if self._stop.is_set():
                            break
                        msg: dict[str, Any] = json.loads(raw)
                        if msg.get("channel") != channel_prefix:
                            continue
                        mtype = msg.get("type", "")
                        ob = msg.get("order_book", {})

                        if mtype == "subscribed/order_book":
                            with self._lock:
                                self._bids.clear()
                                self._asks.clear()
                                for side_key, target in (("bids", self._bids), ("asks", self._asks)):
                                    for lvl in ob.get(side_key, []):
                                        sz = float(lvl["size"])
                                        if sz > 0.0:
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
                                    for side_key, target in (("bids", self._bids), ("asks", self._asks)):
                                        for lvl in ob.get(side_key, []):
                                            px_str = str(lvl["price"])
                                            sz = float(lvl["size"])
                                            if sz == 0.0:
                                                target.pop(px_str, None)
                                            else:
                                                target[px_str] = sz
                                    self._nonce = ob.get("nonce")
                                    if self._bids and self._asks:
                                        self._ready.set()
                            if need_resub:
                                await ws.send(json.dumps({"type": "unsubscribe", "channel": channel_sub}))
                                await ws.send(json.dumps({"type": "subscribe", "channel": channel_sub}))
            except Exception as e:
                self._error = str(e)
                if not self._stop.is_set():
                    await asyncio.sleep(1.0)
            finally:
                if ping_task:
                    ping_task.cancel()


def main() -> int:
    # 1. 运行时 Python 版本检查（代码使用 PEP 604 联合类型注解，要求 >= 3.10）
    if sys.version_info < (3, 10):
        print(f"[ERROR] 需要 Python >= 3.10，当前为 {sys.version.split()[0]}。请勿使用系统 3.9 运行。", file=sys.stderr)
        return 1

    # 2. 严格拦截实盘请求
    env_dry = os.environ.get("PERPDEX_DRY_RUN", "true").strip().lower()
    if (not DRY_RUN) or (env_dry in ("0", "false", "no")):
        print("[ERROR] 本期未授权实盘下单，拒绝在 DRY_RUN=False 下运行且不发任何订单。", file=sys.stderr)
        return 1

    print("[INFO] 启动路径 1 探针（DRY_RUN=True，仅连接主网公开行情，不下单/不撤单/不读取私钥）")
    print("[INFO] 注意：受内建休眠影响，完整运行需约 2.5–3 分钟，请勿中途当作卡死。")

    all_records: list[ProbeRecord] = []
    failed_venues: dict[str, str] = {}

    # 3. Entropy (Hyperliquid HIP-3) 公开行情探针
    try:
        print(f"[INFO] 初始化 Hyperliquid 公开 Info 并校验 {DEFAULT_ENTROPY_COIN}...")
        hl_info = build_hyperliquid_public_info(DEFAULT_ENTROPY_COIN)
        print(f"[INFO] 运行 probe_entropy_post_only(coin={DEFAULT_ENTROPY_COIN!r}, rounds=50)...")
        hl_recs = probe_entropy_post_only(hl_exchange=None, hl_info=hl_info, coin=DEFAULT_ENTROPY_COIN, rounds=50)
        all_records.extend(hl_recs)
        print(f"[INFO] Entropy DRY_RUN 完成，产出 {len(hl_recs)} 条记录。")
    except Exception as e:
        failed_venues["entropy_hl"] = str(e)
        print(f"[ERROR] Entropy 侧失败: {e}", file=sys.stderr)

    # 4. Lighter 公开行情探针（REST 解析 market_id + WS 本地订单簿）
    lt_ws: LighterPublicOrderBookWS | None = None
    try:
        print(f"[INFO] 从 Lighter orderBookDetails 解析 {DEFAULT_LIGHTER_SYMBOL} 的 market_id...")
        market_id = resolve_lighter_market_id(DEFAULT_LIGHTER_SYMBOL)
        print(f"[INFO] 解析成功: {DEFAULT_LIGHTER_SYMBOL} -> market_id={market_id}，连接公开 WS 同步本地簿...")
        lt_ws = LighterPublicOrderBookWS(market_id=market_id)
        lt_ws.start(timeout=15.0)
        print(f"[INFO] 本地簿已同步，运行 probe_lighter_ioc(market_id={market_id}, symbol={DEFAULT_LIGHTER_SYMBOL!r}, tier='standard', pairs=20)...")
        lt_recs = probe_lighter_ioc(
            lt_client=None,
            get_best_bbo_fn=lt_ws.get_best_bbo,
            market_id=market_id,
            symbol=DEFAULT_LIGHTER_SYMBOL,
            tier="standard",
            pairs=20,
        )
        all_records.extend(lt_recs)
        print(f"[INFO] Lighter DRY_RUN 完成，产出 {len(lt_recs)} 条记录。")
    except Exception as e:
        failed_venues["lighter"] = str(e)
        print(f"[ERROR] Lighter 侧失败: {e}", file=sys.stderr)
    finally:
        if lt_ws is not None:
            lt_ws.stop()

    # 5. 汇总与落盘
    if not all_records:
        print("[ERROR] 两侧均未产出有效记录，不写入 probe_results.csv。", file=sys.stderr)
        return 1

    summarize_and_save(all_records, failed_venues=failed_venues)
    if failed_venues:
        print(f"[ERROR] 存在失败场所 {list(failed_venues.keys())}，以非 0 状态码退出。", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())