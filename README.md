# A-Share Sector Capital Flow Dashboard & Risk Scanner

[中文](#中文说明) | [English](#english)

---

## 中文说明

一个**纯本地、只读行情**的 A 股板块资金进攻看板与风险标尺工具箱，不登录交易账户、不涉及任何下单操作。

### 核心组件
1. **`relay.py`（零第三方依赖中转服务）**：仅使用 Python 3 标准库，只监听 `127.0.0.1`。支持从同花顺 API 拉取行业/概念板块分类与成分股、结合万得接口聚合板块主力净流入，并以统一 JSON 格式提供给前端看板。
2. **`index.html`（单文件可视化看板）**：开箱即用的浏览器端板块资金流与龙头股筛选看板（自动过滤 ST 与小市值噪音）。
3. **`tools/risk_flags.py`（批量风险排雷 CLI）**：输入一组 A 股代码或 CSV，自动从东方财富数据中心与同花顺开放接口核查：
   - 未来 30 天限售解禁
   - 负面业绩预告
   - 近 60 天重要股东减持
   - 高比例股权质押
   - 异动监管名单与龙虎榜

### 快速开始

```bash
# 1. 配置环境变量（可选，取决于所需数据源）
cp .env.example .env
# 在环境中导出 WIND_API_KEY / HITHINK_FINANCE_API_KEY

# 2. 启动本地只读中转服务（默认端口 8765）
python3 relay.py

# 3. 浏览器打开 index.html 即可查看看板
```

### 风险标记脚本用法

```bash
pip install -r requirements.txt
python3 tools/risk_flags.py 600519,000001
# 或指定日期 / CSV 批量检查
python3 tools/risk_flags.py --csv watchlist.csv --date 2026-12-18
```

### 免责声明
本项目仅供行情数据整理与技术研究使用，**不构成任何投资或买卖建议**。所有 API 密钥请通过环境变量或本地忽略文件提供，切勿提交到公开仓库。

---

## English

A local-first, read-only A-share sector capital flow dashboard and stock risk-flag scanner.

### Features
- **`relay.py`**: Zero-dependency Python 3 standard library local HTTP relay (`127.0.0.1` only) aggregating sector constituents and capital flow snapshots.
- **`index.html`**: Single-file interactive web dashboard for sector rotation and leading-stock tracking.
- **`tools/risk_flags.py`**: CLI risk scanner checking share lock-up expirations, negative earnings pre-announcements, insider reductions, share pledges, abnormal trading monitors, and dragon-tiger lists.

### Quick Start
```bash
export WIND_API_KEY="your-key"
export HITHINK_FINANCE_API_KEY="your-key"
python3 relay.py
```

### License
MIT License — see [LICENSE](./LICENSE).
