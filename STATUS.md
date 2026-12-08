# Project Status
- **当前进度**：已完成盘后更新提速方案 B 的 Batch 1（`src/kdj_engine.py` 与 `src/fetcher.py` 底层加速），全量单元测试全部通过。主要改动包括 Numba `cache=True` 磁盘缓存、新增 `compute_daily_columns`/`compute_minute_columns` 消除逐列写入 DataFrame、`states_to_df` 按列直构、`parse_*_bars_to_df` 替换 `strptime`、TDX 节点池按延时剔除慢尾节点并将慢响应熔断阈值收紧至 1.0s，以及新增 `fetch_quotes_last_close` 批量行情接口。
- **已排除方案/踩坑点**：节点池延时截断需避开测试 IP 且保留 `min_active=6` 与 `min_latency_cutoff_ms=280.0` 下限，防止误杀常规子网优选节点及破坏既有单测；Windows `cmd.exe` 解析含中文及 `chcp 65001` 的 UTF-8 批处理脚本会产生字节偏移截断，`pack_code.bat` 保持纯 ASCII 英文输出。
- **下一步计划**：执行方案 B 的 Batch 2（改造 `src/updater.py`、`scripts/run_daily_update.py`、`scripts/manage_tasks.py` 并新增 `tests/test_speed_opt.py`），落地 `finance` 按需刷新、`quotes` 预筛 `xdxr`（周五全量兜底）、`minute_offset` 收紧、单连接读库与批量写库列拼接优化。
