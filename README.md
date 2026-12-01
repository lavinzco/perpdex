# perpdex

路径 1（`entropy_hl` + `lighter`）公开行情探针脚本。**默认 `DRY_RUN=True`，本期仅接通主网公开行情，不下单、不撤单、不读取私钥。**

> **重要警告（合成数据声明）**：在 `DRY_RUN=True` 下，`probe_results.csv` 中的 `ref_bbo_px` 来自主网真实公开盘口，但 Entropy 的挂撤时延来自本地 `sleep(0.04)`，Lighter 的吃单时延来自本地 `sleep`，成交价与滑点（约 `+2.0 bps`）为脚本合成值。**严禁将本次结果当作真实时延或滑点证据。** 每次运行会同步生成 `probe_results.meta.json` 标明 `data_kind: "synthetic"`。

## 环境要求（Amazon Linux 2023）

本脚本使用 Python 3.10+ 类型注解，**禁止使用 Amazon Linux 2023 系统自带的 Python 3.9.25**。请在机器上先安装 Python 3.11（具体可用版本可用 `dnf list available python3.*` 当场核对）：

```bash
sudo dnf install -y python3.11 python3.11-pip
python3.11 -m venv .venv
source .venv/bin/activate
python --version  # 确认 >= 3.10
pip install --upgrade pip
pip install -r requirements.txt