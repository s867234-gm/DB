# Project Status
- **当前进度**：已完成 2026-12-23 全仓库 Review、P0/P1/P2 加固、通达信 2026-09 新版 7709 协议适配（零新增依赖）、深圳+乌鲁木齐双地 48 台中国电信/多线 BGP 高可用节点池扩容（44 台双区精选写入 `config/tdx_servers.json`，含 22 台西安/成都/北京 BGP/郑州/武汉节点与 18 台华南节点，实盘预检 0.63s 零异常启用 6 台 40~46ms 跨 6 个 /24 网段主站）、标的字典同步（`5,342` 只标的）及实库修复；`verify_full_db.py` 与 `pytest tests/ -v`（`41 passed`）均 100% 通过，已生成微信端离线说明手册 `docs/A_DB_Manual.html`。
- **关键加固与踩坑点**：
  - 协议升级根治节点枯竭：`src/fetcher.py` 新增幂等补丁 `apply_tdx_protocol_2026_patch()`，同步新版 42B `SetupCmd3` 握手与 K 线版本标识 `0x01007B18`（兼容新旧主站），将全网可用主站从 1~2 台恢复至 74 台（与老主站逐字段 0 误差）。
  - 节点池弹性：新增外部热配置 `config/tdx_servers.json` 与 6 项全量探活脚本 `scripts/probe_tdx_servers.py`（支持 `connect.cfg` 与跨网段精选），可用节点 `<= 2` 台时显式打 `WARNING`。
  - 新股首入防截断：`updater.py` 在 `last_d/last_m is None` 时将拉取上限设为 `800`，避免新上市标的截断首日 K 线导致 `bar_seq` 偏移。
  - 可观测与工程卫生：`run_update()` 追踪 `failed_symbols/failed_sample` 并在异常阈值时返回非零退出码；`run_daily_update.py` 自动清理 30 天前旧日志；`update_db.bat`/`update_intraday.bat` 统一 UTF-8 与 32 线程；历史迁移脚本已归档至 `scripts/archive/`。
- **下一步计划**：进入长期稳定无人值守运行阶段；如未来节点波动触发低水位告警，运行 `python scripts/probe_tdx_servers.py --cfg D:\TDX\new_tdx64\connect.cfg --write` 一键刷新热配置；建议每月按需运行一次 `scripts/sync_security_info.py` 同步新股与更名/退市。
