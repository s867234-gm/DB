# A-Share Multi-Cycle Snapshot Database (A_DB)

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.5.5-yellow.svg)](https://duckdb.org/)
[![Numba](https://img.shields.io/badge/Numba-JIT-orange.svg)](https://numba.pydata.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A 股全市场高频多周期快照时序数据库。基于 **DuckDB 列式存储引擎** 与 **Numba JIT 规则 A（动态快照 + 已闭合桶前值锚定）增量计算引擎**，覆盖沪深两市全部 **5,342 只标的**（5,235 只沪深 A 股个股 + 8 只核心宽基指数 + 99 只通达信行业指数，不含北交所），支持日线（`1d, 2d, 4d, 8d, 16d, 32d, 64d, 128d`）与 15 分钟线（`15m, 30m, 60m, 120m`）共 **12 个周期**的实时 KDJ 指标平铺，并具备幂等增量自动同步与热插拔行情节点池能力。

> 移动端 / 微信端阅读推荐直接打开独立离线手册：`docs/A_DB_Manual.html`（含系统架构图、数据库 ER 结构图与运维速查）。

---

## 一、系统架构与技术特色

```text
           ┌──────────────────────────────────────────────────────────┐
           │ 通达信券商主站集群 (TDX 7709 / pytdx) + config/tdx_servers.json │
           └────────────────────────────┬─────────────────────────────┘
                                        │ 6项预检 / 慢尾剔除 / 熔断切换
                                        ▼
                             ┌──────────────────────┐
                             │    src/fetcher.py    │
                             │ (节点池 / 批量快照预筛) │
                             └──────────┬───────────┘
                                        │ 32线程流式并发
                                        ▼
                             ┌──────────────────────┐
                             │    src/updater.py    │
                             │ (幂等增量调度 / 除权推进) │
                             └──────────┬───────────┘
                                        │ 恢复 incremental_state
                                        ▼
                             ┌──────────────────────┐
                             │  src/kdj_engine.py   │
                             │  (Numba JIT 规则 A)   │
                             └──────────┬───────────┘
                                        │ 原子事务 (BY NAME) + CHECKPOINT
                                        ▼
           ┌──────────────────────────────────────────────────────────┐
           │                    D:\DB\A_DB.duckdb                     │
           │             5 张核心物理表 + 2 个前复权便捷视图             │
           └──────────────────────────────────────────────────────────┘
```

1. **零冗余极简架构**：全库仅保留 **5 张物理表**（标的字典、除权事件、日线快照、分钟快照、增量状态）和 **2 个前复权便捷视图**，单文件约 `22.55 GB`。
2. **规则 A 动态快照 + 已闭合桶前值锚定**：
   - 未闭合桶的 $K, D$ 严格以**上一已闭合桶终值**作为递推前值，彻底消除大周期未收盘时的指标闪烁漂移。
   - 桶正式闭合瞬间固化终值并推入 104 桶滚动高低点窗口，成为下一桶的锚点。
3. **Numba JIT 缓存加速与列数组零碎片落盘**：底层采用 `float64` 连续数组 + `@nb.njit(cache=True)`，结合主线程 `np.concatenate` 列拼接与 `INSERT ... BY NAME` 原子提交。
4. **历史复权因子永久锁定 + 动态前复权视图**：
   - 历史行 `adj_factor` 入库即锁定，除权除息仅增量等比推进，无需重算千万级历史行。
   - 上层查询直接读 `v_daily_qfq` / `v_minute_qfq`，动态计算 `price * adj_factor / latest_adj_factor`。
5. **绝对幂等性、断点续传与高可用观测**：
   - 支持 `config/tdx_servers.json` 热增补券商主站，可用节点 `<= 2` 台时显式告警；
   - 失败标的独立计数、告警与异常退出码，进程互斥锁防并发踩踏，日志自动保留近 30 天。

---

## 二、工程目录规范

```text
D:\DB\
├── src/
│   ├── schema.py                # 数据库 DDL、5 张物理表与 2 个前复权视图定义
│   ├── kdj_engine.py            # Numba JIT 规则 A 12 周期 KDJ 引擎、turn10 与状态序列化
│   ├── fetcher.py               # 通达信高可用连接池 (pytdx)、热配置加载、行情/除权/财务采集
│   ├── builder.py               # 全市场历史数据全量构建引擎
│   ├── updater.py               # 幂等增量更新调度器 (行情快照预筛 / 跨进程防漏检 / 列式提交)
│   └── lock.py                  # Windows 跨进程单实例互斥文件锁
├── scripts/
│   ├── run_daily_update.py      # 日常/盘中增量更新入口 (互斥锁 + 30天日志清理 + 失败告警退出)
│   ├── manage_tasks.py          # Windows 计划任务自动化注册与状态管理工具
│   ├── probe_tdx_servers.py     # 通达信主站 6 项全量探活与 config/tdx_servers.json 生成工具
│   ├── sync_security_info.py    # 按需标的字典同步工具 (新股纳入 / ST与简称更新 / 退市标记)
│   ├── verify_full_db.py        # 全库数据完整性与健康体检脚本
│   ├── verify_phase4.py         # 阶段 4 增量同步核验脚本
│   ├── pilot_verify.py          # 阶段 2 核心样本指标与规则 A 核验脚本
│   ├── run_phase3_full_build.py # 全量构建入口
│   └── archive/                 # 已完成的一次性历史迁移与阶段校验脚本归档
├── tests/
│   ├── test_kdj_engine.py       # KDJ 规则 A 精度、列对齐、64d/128d 与 turn10 测试
│   ├── test_updater.py          # 增量幂等性、除权推进、盘中隔离与连接池熔断测试
│   ├── test_speed_opt.py        # 提速剪枝、跨进程防漏检、热配置与失败可观测测试
│   └── test_views.py            # 前复权视图、共振选股与退市过滤测试
├── docs/
│   ├── A_DB_Manual.html         # 适于手机/微信离线阅读的完整数据库说明手册 (含 SVG 结构图)
│   └── phase*_report.md         # 各阶段构建与验收报告
├── enable_auto_update.bat       # 一键启用 Windows 定时自动更新 (盘中 16 次 + 盘后 15:32)
├── disable_auto_update.bat      # 一键停用并卸载定时任务
├── update_db.bat                # 手动执行盘后完整更新 (UTF-8, 32 线程)
├── update_intraday.bat          # 手动执行盘中 15m 分钟线更新 (UTF-8, 32 线程)
├── pack_code.bat                # Repomix 代码库打包工具
├── pytest.ini                   # Pytest 配置
├── STATUS.md                    # 项目当前进度与封板基线
└── README.md                    # 项目技术文档
```

---

## 三、数据字典 (Data Dictionary)

### 1. 物理表 `security_info`（标的资产元数据，11 列）
- **主键**: `symbol`
- **当前规模**: `5,342` 行（沪深 A 股 `5,235` 只 + 宽基指数 `8` 只 + 通达信行业指数 `99` 只；北交所 `0` 只）

| 字段名 | 类型 | 说明 | 示例 |
| :--- | :--- | :--- | :--- |
| `symbol` | VARCHAR (PK) | 统一规范编码（沪市 `SH`，深市 `SZ`，通达信行业指数 `TDX`） | `'SZ000001'`, `'SH600000'`, `'TDX880301'` |
| `code` | VARCHAR | 原始 6 位纯数字代码 | `'000001'`, `'600000'`, `'880301'` |
| `name` | VARCHAR | 证券简称 | `'平安银行'`, `'浦发银行'`, `'煤炭开采'` |
| `sec_type` | VARCHAR | 标的类别 (`STOCK`, `BROAD_INDEX`, `INDUSTRY_INDEX`) | `'STOCK'` |
| `exchange` | VARCHAR | 交易所 (`SSE`, `SZSE`, `TDX`) | `'SZSE'` |
| `board` | VARCHAR | 板块 (`MAIN`, `STAR`, `CHINEXT`, `INDEX`, `INDUSTRY_L1`, `INDUSTRY_L2`) | `'MAIN'`, `'STAR'`, `'CHINEXT'` |
| `list_date` | DATE | 上市日期（待上市新股或指数可为 NULL） | `1991-04-03` |
| `delist_date` | DATE | 退市日期（在市为 NULL；已标记退市标的自动免轮询） | `NULL` |
| `latest_adj_factor` | DOUBLE | 最新累积复权因子（增量更新自动刷新） | `1.0`, `112.435` |
| `liutongguben` | DOUBLE | 最新流通股本，单位：股（`pytdx.get_finance_info` 同步，指数为 NULL） | `19405685000.0` |
| `updated_at` | TIMESTAMP | 元数据最后更新时间戳 | `2026-12-23 15:32:17` |

### 2. 物理表 `corporate_action`（除权除息与股本事件，7 列）
- **主键**: `(symbol, event_date, category)`
- **字段**: `symbol`, `event_date`, `category` (`1`=除权除息), `cash_dividend` (每股派息/元), `bonus_share` (每股送转/股), `rights_share` (每股配股/股), `rights_price` (配股价/元)。

### 3. 物理表 `daily_snapshot`（日线级多周期快照，76 列）
- **主键**: `(symbol, trade_date)`
- **覆盖周期**: `1d, 2d, 4d, 8d, 16d, 32d, 64d, 128d`（8 个周期 × 8 指标 = 64 列）
- **前 12 列基础行情**: `symbol, code, trade_date, bar_seq, open, high, low, close, volume, amount, adj_factor, turn10`
  - `turn10`: 个股近 10 个实际交易日累计换手率（%），`SUM_10(volume_手) * 10000 / liutongguben`（指数为 `NULL`，窗口内遇无效成交量置 `NULL`）。
- **后 64 列指标**: 每周期均含 `sk_{p}, sd_{p}, skxl_{p}, sdxl_{p}, mk_{p}, md_{p}, mkxl_{p}, mdxl_{p}`。

### 4. 物理表 `minute_snapshot`（15 分钟级多周期快照，44 列）
- **主键**: `(symbol, bar_end)`
- **覆盖周期**: `15m, 30m, 60m, 120m`（4 个周期 × 8 指标 = 32 列，仅保留 `2024-10-01` 起数据）
- **前 12 列基础行情**: `symbol, code, trading_date, bar_end, slot_seq (1~16), open, high, low, close, volume, amount, adj_factor`
- **后 32 列指标**: 每周期均含 `sk_{p}, sd_{p}, skxl_{p}, sdxl_{p}, mk_{p}, md_{p}, mkxl_{p}, mdxl_{p}`。

### 5. 物理表 `incremental_state`（12 周期增量迭代锚点状态，15 列）
- **主键**: `(symbol, period)`，总行数恒等于 `标的数 × 12`（当前 `64,104` 行）。
- **字段**: `symbol`, `period`, `last_closed_bucket_id`, `closed_highs_adj` (最多 104 桶 JSON), `closed_lows_adj` (最多 104 桶 JSON), `sk_closed`, `sd_closed`, `mk_closed`, `md_closed`, `last_valid_rsv13`, `last_valid_rsv104`, `bar_count`, `high_adj`, `low_adj`, `updated_at`。

### 6. 前复权便捷视图 `v_daily_qfq`（81 列）与 `v_minute_qfq`（48 列）
基于物理表 `JOIN security_info`，动态计算 `open_qfq / high_qfq / low_qfq / close_qfq = price * adj_factor / NULLIF(latest_adj_factor, 0)`，`v_daily_qfq` 额外透出 `liutongguben`。

---

## 四、KDJ 规则 A 算法原理

- **日线系列**：`bar_seq = 0, 1, 2...`，周期 $N \in \{1, 2, 4, 8, 16, 32, 64, 128\}$，当 `(bar_seq + 1) % N == 0` 时桶闭合。
- **15 分钟系列**：日内标准槽位 `slot_seq` $\in [1, 16]$，$15m$ (`%1==0`)、$30m$ (`%2==0`)、$60m$ (`%4==0`)、$120m$ (`%8==0`) 闭合。
- **动态快照计算**：以历史已闭合桶极值窗口（近 12 / 103 桶）融合当前桶实时极值得到 $HHV_{13}/LLV_{13}$ 与 $HHV_{104}/LLV_{104}$，并严格锚定**上一已闭合桶终值**递推：
  - $SK = 0.5 \cdot SK_{closed} + 0.5 \cdot RSV_{13}$，$SD = 0.5 \cdot SD_{closed} + 0.5 \cdot SK$，$SKXL = SK - SK_{closed}$，$SDXL = SD - SD_{closed}$
  - $MK = \frac{15}{16} MK_{closed} + \frac{1}{16} RSV_{104}$，$MD = \frac{15}{16} MD_{closed} + \frac{1}{16} MK$，$MKXL = (MK - MK_{closed}) \times 8$，$MDXL = (MD - MD_{closed}) \times 8$

---

## 五、日常使用与运维命令

```bash
# 1. 盘后完整更新 (15:32 后，默认 32 线程)
python scripts/run_daily_update.py

# 2. 盘中同步已完结 15m 分钟线 (自动隔离日线)
python scripts/run_daily_update.py --allow-intraday

# 3. 探测并热更新通达信可用主站清单 (节点告警 <= 2 台时执行)
python scripts/probe_tdx_servers.py --cfg D:\TDX\connect.cfg --write

# 4. 按需同步标的字典 (默认 dry-run 预览；加 --apply 落库，--auto-mark-absent 标记长期摘牌股)
python scripts/sync_security_info.py --auto-mark-absent
python scripts/sync_security_info.py --apply --auto-mark-absent

# 5. 全库数据完整性体检与单元测试
python scripts/verify_full_db.py
pytest tests/ -v
```

Windows 自动定时任务可通过根目录 `enable_auto_update.bat` / `disable_auto_update.bat` 一键启停；手动运行可直接双击 `update_db.bat` 或 `update_intraday.bat`。
