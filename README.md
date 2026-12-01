# perpdex

路径 1（`entropy_hl` + `lighter`）小额实盘成本与延迟探针。**默认 `DRY_RUN=True`**，不构成策略正期望证明。

## 环境要求（Amazon Linux 2023）

本脚本要求 **Python ≥ 3.10**（禁止使用系统自带 Python 3.9）：

```bash
sudo dnf install -y python3.11 python3.11-pip
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt