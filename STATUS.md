# Project Status
- **当前进度**：已完成 2026-12-23 全仓库加固、通达信 2026-09 新协议适配与深圳+乌鲁木齐双地节点池扩容，并于 **2026-12-24 全天实盘验收通过**（盘中 15m 稳定 15.4~20.7s/轮，15:32 盘后 25.82s 更新 5,331 只零失败，4 只除权股与全库一致性 100% 闭环）。已从 `config/tdx_servers.json` 剔除抖动节点 `广州双线主站7`（`116.205.183.150`），当前配置 43 台双区精选（合并内置池共 **47 台**全健康热备），避免预检被单节点超时拖至 3.6s。
- **关键加固与踩坑点**：
  - 协议升级根治节点枯竭：`src/fetcher.py` 新增幂等补丁 `apply_tdx_protocol_2026_patch()`，同步新版 42B `SetupCmd3` 握手与 K 线版本标识 `0x01007B18`（兼容新旧主站），将全网可用主站从 1~2 台恢复至 74 台（与老主站逐字段 0 误差）。
  - 节点池弹性：新增外部热配置 `config/tdx_servers.json` 与 6 项全量探活脚本 `scripts/probe_tdx_servers.py`（支持 `connect.cfg` 与跨网段精选），可用节点 `<= 2` 台时显式打 `WARNING`。
  - 新股首入防截断：`updater.py` 在 `last_d/last_m is None` 时将拉取上限设为 `800`，避免新上市标的截断首日 K 线导致 `bar_seq` 偏移。
  - 可观测与工程卫生：`run_update()` 追踪 `failed_symbols/failed_sample` 并在异常阈值时返回非零退出码；`run_daily_update.py` 自动清理 30 天前旧日志；`update_db.bat`/`update_intraday.bat` 统一 UTF-8 与 32 线程；历史迁移脚本已归档至 `scripts/archive/`。
- **下一步计划**：进入长期稳定无人值守运行阶段；如未来节点波动触发低水位告警，运行 `python scripts/probe_tdx_servers.py --cfg D:\TDX\new_tdx64\connect.cfg --write` 一键刷新热配置；建议每月按需运行一次 `scripts/sync_security_info.py` 同步新股与更名/退市。
