import json
import pandas as pd
import numpy as np

with open("probe_results.meta.json", "r", encoding="utf-8") as f:
    meta = json.load(f)

df = pd.read_csv("probe_results.csv")
print("=== META ===")
print(json.dumps(meta, ensure_ascii=False, indent=2))

print("\n=== CSV SHAPE & COLUMNS ===")
print("shape:", df.shape)
print("columns:", list(df.columns))

print("\n=== STATUS & ACTION COUNTS ===")
print(df.groupby(["venue", "account_tier", "symbol", "action", "status"]).size().reset_index(name="count").to_string(index=False))

print("\n=== REF_BBO_PX & LATENCY & SLIPPAGE SUMMARY ===")
agg = df.groupby(["venue", "action"]).agg(
    n=("latency_ms", "count"),
    ref_bbo_min=("ref_bbo_px", "min"),
    ref_bbo_max=("ref_bbo_px", "max"),
    ref_bbo_nunique=("ref_bbo_px", "nunique"),
    lat_p50=("latency_ms", "median"),
    lat_p95=("latency_ms", lambda s: np.percentile(s, 95)),
    slip_p50=("slippage_bps", lambda s: np.nanmedian(s) if s.notna().any() else np.nan),
    slip_p95=("slippage_bps", lambda s: np.nanpercentile(s.dropna(), 95) if s.notna().any() else np.nan),
).reset_index()
print(agg.round(4).to_string(index=False))

# 检查时间跨度
t_min = df["ts_send_ns"].min()
t_max = df["ts_ack_ns"].max()
dur_s = (t_max - t_min) / 1e9
print(f"\nTotal duration: {dur_s:.2f} s ({dur_s/60:.2f} min)")
print("Start UTC:", pd.to_datetime(t_min, unit="ns", utc=True))
print("End UTC:  ", pd.to_datetime(t_max, unit="ns", utc=True))
print("Null ref_bbo_px:", df["ref_bbo_px"].isna().sum())