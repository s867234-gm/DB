# -*- coding: utf-8 -*-
"""
src/updater.py —— 幂等增量更新引擎

功能：
1. 自动比对 A_DB.duckdb 与通达信最新行情，识别待更新标的（单只读连接复用，按单标的粒度读取状态）。
2. 周一~周四使用批量行情快照预筛除权并作为盘后跨进程防漏检哨兵，按需刷新流通股本，周五全量兜底校准。
3. 还原 incremental_state，无缝衔接历史 Numba KDJ 规则 A 状态。
4. 严格连续编号 bar_seq，并计算递推 adj_factor。
5. 主线程一次性列数组拼接后按列名 (BY NAME) 原子事务提交，严格保证幂等性。
"""

import datetime
import gc
import logging
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

import duckdb
import numpy as np
import pandas as pd

from src.fetcher import (
    TdxFetcher,
    calculate_next_adj_factor,
    extract_liutongguben,
    extract_liutongguben_from_xdxr,
    get_cn_now,
    parse_daily_bars_to_df,
    parse_minute_bars_to_df,
)
from src.kdj_engine import (
    DAILY_PERIOD_NAMES,
    DAILY_SNAPSHOT_COLUMNS,
    MINUTE_PERIOD_NAMES,
    MINUTE_SNAPSHOT_COLUMNS,
    MultiCycleKDJEngine,
    PeriodState,
    restore_state_from_db,
    states_to_df,
)
from src.schema import DEFAULT_DB_PATH

logger = logging.getLogger("updater")


def to_date(val) -> Optional[datetime.date]:
    """安全将任意日期类型转为 datetime.date"""
    if val is None or pd.isnull(val):
        return None
    if isinstance(val, pd.Timestamp):
        return val.date()
    if isinstance(val, datetime.datetime):
        return val.date()
    if isinstance(val, datetime.date):
        return val
    if isinstance(val, str):
        if len(val) >= 10 and val[4] == "-" and val[7] == "-":
            return datetime.date(int(val[0:4]), int(val[5:7]), int(val[8:10]))
        return datetime.datetime.strptime(val[:10], "%Y-%m-%d").date()
    return None


def _count_weekdays_between(
    start_date: Optional[datetime.date],
    end_date: Optional[datetime.date],
    default_days: int = 10,
) -> int:
    """统计 (start_date, end_date] 区间内的工作日（周一~周五）数量，用于精准收敛拉取窗口。"""
    if start_date is None or end_date is None:
        return default_days
    delta_days = (end_date - start_date).days
    if delta_days <= 0:
        return 1
    full_weeks, rem = divmod(delta_days, 7)
    weekdays = full_weeks * 5
    start_wd = start_date.weekday()
    for offset in range(1, rem + 1):
        if (start_wd + offset) % 7 < 5:
            weekdays += 1
    return max(weekdays, 1)


def _has_share_change_in_window(
    events: Optional[List[Dict]],
    start_date_exclusive: Optional[datetime.date],
    end_date_inclusive: datetime.date,
) -> bool:
    """判断除权/股本变动事件列表中，在 (start_date_exclusive, end_date_inclusive] 区间是否存在股本变动。"""
    if not events:
        return False
    for ev in events:
        if not isinstance(ev, dict):
            continue
        try:
            ev_d = datetime.date(int(ev["year"]), int(ev["month"]), int(ev["day"]))
        except (KeyError, TypeError, ValueError):
            continue
        if (start_date_exclusive is None or ev_d > start_date_exclusive) and ev_d <= end_date_inclusive:
            if ev.get("category") != 1:
                return True
            for field in ("panhouliutong", "houliutong"):
                raw_val = ev.get(field)
                if raw_val is None:
                    continue
                try:
                    if float(raw_val) > 0.0:
                        return True
                except (TypeError, ValueError):
                    pass
    return False


class _SymbolResult(dict):
    """轻量单标的结果容器：热路径直传列字典与 PeriodState 列表，外部访问 DataFrame 键时按需惰性构造。"""

    def __getitem__(self, key):
        if key == "daily_snap" and not dict.__contains__(self, key):
            cols = dict.get(self, "daily_cols")
            val = pd.DataFrame(cols) if cols else pd.DataFrame()
            dict.__setitem__(self, key, val)
            return val
        if key == "minute_snap" and not dict.__contains__(self, key):
            cols = dict.get(self, "minute_cols")
            val = pd.DataFrame(cols) if cols else pd.DataFrame()
            dict.__setitem__(self, key, val)
            return val
        if key == "state_df" and not dict.__contains__(self, key):
            states = dict.get(self, "states_list") or []
            ts = dict.get(self, "state_updated_at")
            val = states_to_df(states, updated_at=ts) if states else pd.DataFrame()
            dict.__setitem__(self, key, val)
            return val
        return dict.__getitem__(self, key)


def _concat_col_dicts(col_dicts: List[Dict[str, Any]], columns: List[str]) -> pd.DataFrame:
    """将多个单标的列字典按列一次性 np.concatenate 拼接为大 DataFrame，消除数千次小表 pd.concat。"""
    if not col_dicts:
        return pd.DataFrame()
    if len(col_dicts) == 1:
        return pd.DataFrame(col_dicts[0])
    merged = {
        col: np.concatenate([np.asarray(d[col]) for d in col_dicts])
        for col in columns
    }
    return pd.DataFrame(merged)


class DailyUpdater:
    """A_DB.duckdb 日常增量更新引擎"""

    def __init__(
        self,
        db_path: str = DEFAULT_DB_PATH,
        fetcher: Optional[TdxFetcher] = None,
        max_workers: int = 8,
    ):
        self.db_path = db_path
        self.fetcher = fetcher or TdxFetcher()
        self.max_workers = max_workers
        self._xdxr_failed_intraday = set()
        self._xdxr_lock = threading.Lock()

    def _connect_rw(self, retries: int = 5, delay: float = 2.0) -> duckdb.DuckDBPyConnection:
        """获取 DuckDB 读写连接，遇到文件锁冲突自动重试（最多 retries 次，每次间隔 delay 秒）"""
        for i in range(retries):
            try:
                return duckdb.connect(self.db_path)
            except Exception as e:
                err_msg = str(e).lower()
                if ("lock" in err_msg or "conflict" in err_msg or "resource" in err_msg) and i < retries - 1:
                    logger.warning(f"DuckDB 读写连接锁冲突，等待 {delay}s 后重试 ({i + 1}/{retries})... 详情: {e}")
                    time.sleep(delay)
                else:
                    raise
        return duckdb.connect(self.db_path)

    def get_update_plan(
        self,
        target_date: datetime.date,
        allow_intraday: bool = False,
        daily_target_date: Optional[datetime.date] = None,
        con: Optional[duckdb.DuckDBPyConnection] = None,
    ) -> List[Dict]:
        """查询数据库，分析每只标的当前进度，生成更新计划列表（支持复用外部只读连接）。"""
        own_con = con is None
        if own_con:
            con = duckdb.connect(self.db_path, read_only=True)
            con.execute("PRAGMA threads=8;")
        try:
            # 1. 标的基本信息
            sec_df = con.execute("""
                SELECT symbol, code, sec_type, delist_date, latest_adj_factor, liutongguben
                FROM security_info
                ORDER BY symbol
            """).df()

            # 2. 当前日线最新进展 (增加 ARG_MAX(adj_factor, trade_date) 锚定日线复权因子基准)
            d_df = con.execute("""
                SELECT symbol, 
                       MAX(trade_date) AS last_d_date, 
                       MAX(bar_seq) AS last_bar_seq,
                       ARG_MAX(close, trade_date) AS last_close,
                       ARG_MAX(adj_factor, trade_date) AS last_daily_adj
                FROM daily_snapshot
                GROUP BY symbol
            """).df()

            # 3. 当前 15 分钟线最新进展 (增加 ARG_MAX(adj_factor, bar_end) 获取最新已入库分钟线复权因子)
            m_df = con.execute("""
                SELECT symbol, 
                       MAX(trading_date) AS last_m_date, 
                       ARG_MAX(slot_seq, bar_end) AS last_m_slot,
                       ARG_MAX(adj_factor, bar_end) AS last_m_adj
                FROM minute_snapshot
                GROUP BY symbol
            """).df()
        finally:
            if own_con:
                con.close()

        # 合并各表信息
        plan_df = sec_df.merge(d_df, on="symbol", how="left")
        plan_df = plan_df.merge(m_df, on="symbol", how="left")

        target_date = to_date(target_date)
        if daily_target_date is None:
            daily_target_date = target_date
        else:
            daily_target_date = to_date(daily_target_date)

        tasks = []
        for row in plan_df.itertuples(index=False):
            sym = row.symbol
            last_d = to_date(row.last_d_date)
            last_seq = int(row.last_bar_seq) if pd.notnull(row.last_bar_seq) else -1
            last_close = float(row.last_close) if pd.notnull(row.last_close) else None
            last_m = to_date(row.last_m_date)
            last_slot = int(row.last_m_slot) if pd.notnull(row.last_m_slot) else 0
            last_m_adj = float(row.last_m_adj) if pd.notnull(row.last_m_adj) else None
            latest_adj = float(row.latest_adj_factor) if pd.notnull(row.latest_adj_factor) else 1.0
            last_daily_adj = float(row.last_daily_adj) if pd.notnull(row.last_daily_adj) else None
            liutongguben = extract_liutongguben({"liutongguben": row.liutongguben})

            # 检查日线是否需要更新到 daily_target_date
            needs_daily = True
            if last_d is not None and last_d >= daily_target_date:
                needs_daily = False

            # 检查分钟线是否需要更新到 target_date
            needs_minute = True
            if last_m is not None:
                if last_m > target_date:
                    needs_minute = False
                elif last_m == target_date and last_slot >= 16:
                    needs_minute = False

            # 若标的已退市且数据已更新至退市日或之后，或当前已超过退市日 15 天（防长期停牌无效轮询），则不再产生更新任务
            delist_d = to_date(row.delist_date)
            if delist_d is not None:
                if (last_d is not None and last_d >= delist_d) or (
                    target_date > delist_d + datetime.timedelta(days=15)
                ):
                    needs_daily = False
                    needs_minute = False

            if needs_daily or needs_minute:
                tasks.append({
                    "symbol": sym,
                    "code": row.code,
                    "sec_type": row.sec_type,
                    "latest_adj_factor": latest_adj,
                    "liutongguben": liutongguben,
                    "last_daily_adj": last_daily_adj,
                    "last_d_date": last_d,
                    "last_bar_seq": last_seq,
                    "last_close": last_close,
                    "last_m_date": last_m,
                    "last_m_slot": last_slot,
                    "last_m_adj": last_m_adj,
                    "needs_daily": needs_daily,
                    "needs_minute": needs_minute,
                    "daily_target_date": daily_target_date,
                    "target_date": target_date,
                    "allow_intraday": allow_intraday,
                })

        return tasks

    def process_symbol(
        self, task: Dict, target_date: datetime.date
    ) -> Optional[Dict]:
        """单只标的拉取行情与增量计算核心逻辑。
        返回可供主线程批量写入的轻量 _SymbolResult，若无新数据则返回 None。
        """
        sym = task["symbol"]
        sec_type = task["sec_type"]
        last_d = to_date(task["last_d_date"])
        last_bar_seq = task["last_bar_seq"]
        last_m = to_date(task["last_m_date"])
        last_m_slot = task["last_m_slot"]
        last_m_adj = task.get("last_m_adj")
        latest_adj = task["latest_adj_factor"]
        last_daily_adj = task.get("last_daily_adj")
        target_date = to_date(task.get("target_date") or target_date)
        daily_target_date = to_date(task.get("daily_target_date") or target_date)
        needs_daily = task.get("needs_daily", True)
        needs_minute = task.get("needs_minute", True)
        allow_intraday = task.get("allow_intraday", False)
        is_friday_audit = bool(
            task.get("is_friday_audit", (target_date is not None and target_date.weekday() == 4))
        )
        quote_last_close = task.get("quote_last_close")
        quote_prescreen_active = bool(task.get("quote_prescreen_active", False))

        # 锚定日线复权因子基准：优先使用日线快照中最后一条真实成交日的复权因子；
        # 仅当该标的在 daily_snapshot 无记录时才回退使用 security_info.latest_adj_factor
        curr_adj = (
            float(last_daily_adj)
            if (last_daily_adj is not None and not pd.isna(last_daily_adj))
            else float(latest_adj)
        )

        # 1. 还原增量状态 (从外部注入的 states_dict 中获取，避免子线程重复连接数据库)
        states_dict = task.get("states_dict") or {}
        daily_states = {p: states_dict.get(p, PeriodState.initial(sym, p)) for p in DAILY_PERIOD_NAMES}
        minute_states = {p: states_dict.get(p, PeriodState.initial(sym, p)) for p in MINUTE_PERIOD_NAMES}

        # 按实际工作日跨度动态收敛拉取窗口，大幅减少冗余 K 线传输与解析
        # 新上市标的 (last_d / last_m 为 None) 拉满单次上限 800 根，避免截断上市初期 K 线
        if last_d is None:
            daily_offset = 800
        else:
            bdays_d = _count_weekdays_between(last_d, daily_target_date, default_days=20)
            daily_offset = min(max(bdays_d + 4, 8), 800)

        if last_m is None:
            minute_offset = 800
        elif last_m == target_date:
            minute_offset = min(max(16 - last_m_slot + 2, 4), 16)
        else:
            bdays_m = _count_weekdays_between(last_m, target_date, default_days=10)
            minute_offset = min(max(bdays_m * 16 + 8, 20), 800)

        # 2. 拉取日线增量数据（仅当 needs_daily 且过滤 <= daily_target_date，绝不入库未收盘日线）
        df_new_d = pd.DataFrame()
        if needs_daily:
            raw_d = self.fetcher.fetch_daily_bars(sym, sec_type, offset=daily_offset)
            df_new_d = parse_daily_bars_to_df(sym, raw_d, min_trade_date=last_d)
            if not df_new_d.empty:
                df_new_d = df_new_d[df_new_d["trade_date"] <= daily_target_date].reset_index(drop=True)

        # 3. 拉取 15 分钟线增量数据
        df_new_m = pd.DataFrame()
        if needs_minute:
            raw_m = self.fetcher.fetch_minute_bars(sym, sec_type, offset=minute_offset)
            df_new_m = parse_minute_bars_to_df(
                sym, raw_m, min_trade_date=last_m, min_slot_seq=last_m_slot
            )
            if not df_new_m.empty:
                cutoff_m = get_cn_now() - datetime.timedelta(seconds=10)
                df_new_m = df_new_m[
                    (df_new_m["trading_date"] <= target_date) & (df_new_m["bar_end"] <= cutoff_m)
                ].reset_index(drop=True)

        if df_new_d.empty and df_new_m.empty:
            return None

        # 4. 除权除息与 adj_factor 精确按日映射
        new_corp_actions = []
        adj_by_date: Dict[datetime.date, float] = {}
        adj_factor_changed = False
        events = None
        xdxr_skipped_by_quote = False
        xdxr_reused_intraday = False
        finance_skipped = False

        if sec_type == "STOCK":
            with self._xdxr_lock:
                xdxr_failed_prev = (sym, target_date) in self._xdxr_failed_intraday

            base_daily_adj = curr_adj
            last_m_adj_val = (
                float(last_m_adj)
                if (last_m_adj is not None and not pd.isna(last_m_adj))
                else None
            )
            intraday_adj_updated = (
                last_m_adj_val is not None and abs(last_m_adj_val - base_daily_adj) > 1e-6
            )

            db_last_close = task.get("last_close")
            has_valid_quote_pair = (
                quote_last_close is not None
                and db_last_close is not None
                and math.isfinite(quote_last_close)
                and math.isfinite(db_last_close)
                and quote_last_close > 0.0
                and db_last_close > 0.0
            )
            quote_matches_db_close = (
                has_valid_quote_pair and abs(quote_last_close - db_last_close) <= 1e-4
            )

            # 判断是否可直接复用当日盘中已算好的复权因子（免去 15:32 盘后重复拉取 5,200+ 次除权接口）
            # 跨进程防漏检哨兵：
            # 1) 同进程盘中 xdxr 失败则禁止复用；
            # 2) 周五全量校验日，仅当盘中已实际推进新因子时复用，否则强制盘后补拉 xdxr；
            # 3) 周一~周四启用 quotes 预筛且盘中未发生因子变更时，必须经交易所昨收 == 库内前收二次确认。
            reuse_verified = intraday_adj_updated or (
                not is_friday_audit
                and (quote_matches_db_close if quote_prescreen_active else True)
            )
            reuse_intraday_adj = (
                not xdxr_failed_prev
                and not df_new_d.empty
                and len(df_new_d) == 1
                and df_new_d.iloc[0]["trade_date"] == target_date
                and last_m is not None
                and last_m == target_date
                and last_m_adj_val is not None
                and reuse_verified
            )

            # 判断是否需要拉取除权事件：
            # 1) 日线有新数据推进且不能复用今日盘中因子
            # 2) 盘中模式 (allow_intraday=True) 且 分钟目标日大于日线目标日 (target_date > daily_target_date) 且有分钟线
            #    且仅限当日首次入库分钟线 (last_m is None or last_m < target_date)
            has_intraday_preview = (
                allow_intraday
                and daily_target_date is not None
                and target_date > daily_target_date
                and not df_new_m.empty
                and (last_m is None or last_m < target_date)
            )

            # 方案 B 批量行情预筛：周一~周四单日正常推进且交易所昨收严格等于库内前收（未除权）时，免调单股 xdxr
            days_since_last_d = (target_date - last_d).days if (last_d and target_date) else 999
            is_single_day_step = (
                (
                    not df_new_d.empty
                    and len(df_new_d) == 1
                    and df_new_d.iloc[0]["trade_date"] == target_date
                    and (df_new_m.empty or (df_new_m["trading_date"] == target_date).all())
                )
                or (
                    df_new_d.empty
                    and has_intraday_preview
                    and (df_new_m["trading_date"] == target_date).all()
                )
            )
            can_skip_xdxr_by_quote = (
                not is_friday_audit
                and not xdxr_failed_prev
                and is_single_day_step
                and days_since_last_d <= 4
                and quote_matches_db_close
            )

            if reuse_intraday_adj:
                xdxr_reused_intraday = True
                curr_adj = last_m_adj_val
                df_new_d["adj_factor"] = curr_adj
                if intraday_adj_updated:
                    adj_factor_changed = True
                if not df_new_m.empty:
                    df_new_m["adj_factor"] = curr_adj
            elif (not df_new_d.empty or has_intraday_preview) and can_skip_xdxr_by_quote:
                xdxr_skipped_by_quote = True
                if not df_new_d.empty:
                    df_new_d["adj_factor"] = curr_adj
                if not df_new_m.empty:
                    df_new_m["adj_factor"] = curr_adj
            elif not df_new_d.empty or has_intraday_preview:
                events = self.fetcher.fetch_xdxr_events(sym)
                if events is None:
                    logger.warning(f"{sym} 除权事件拉取失败，跳过当日盘后复用信任")
                    with self._xdxr_lock:
                        self._xdxr_failed_intraday.add((sym, target_date))
                    events_list = []
                else:
                    if xdxr_failed_prev:
                        with self._xdxr_lock:
                            self._xdxr_failed_intraday.discard((sym, target_date))
                    events_list = events

                event_by_date = {}
                for e in events_list:
                    if e.get("category") == 1:
                        d_obj = datetime.date(e["year"], e["month"], e["day"])
                        event_by_date[d_obj] = e
                sorted_events = sorted(event_by_date.items(), key=lambda x: x[0])

                # 确定前收盘价基准 (优先使用上一交易日收盘价，次选新日线第一根 open)
                prev_c = task.get("last_close")
                if prev_c is None or prev_c <= 0:
                    if not df_new_d.empty:
                        prev_c = df_new_d.iloc[0]["open"]

                # 1) 跑完截至 daily_target_date 的日线循环推进（区间匹配：覆盖停牌跨除权日场景）
                prev_d_date = last_d
                if not df_new_d.empty:
                    adj_list = []
                    for r in df_new_d.itertuples(index=False):
                        t_date = r.trade_date
                        for ev_date, ev in sorted_events:
                            if (prev_d_date is None or ev_date > prev_d_date) and ev_date <= t_date:
                                curr_adj = calculate_next_adj_factor(curr_adj, prev_c, ev)
                                adj_factor_changed = True
                                new_corp_actions.append({
                                    "symbol": sym,
                                    "event_date": ev_date,
                                    "category": 1,
                                    "cash_dividend": float(ev.get("fenhong") or 0.0) / 10.0,
                                    "bonus_share": float(ev.get("songzhuangu") or 0.0) / 10.0,
                                    "rights_share": float(ev.get("peigu") or 0.0) / 10.0,
                                    "rights_price": float(ev.get("peigujia") or 0.0),
                                })
                        adj_by_date[t_date] = curr_adj
                        adj_list.append(curr_adj)
                        prev_c = r.close
                        prev_d_date = t_date
                    df_new_d["adj_factor"] = adj_list

                    if (
                        last_m is not None
                        and last_m == target_date
                        and last_m_adj_val is not None
                        and abs(curr_adj - last_m_adj_val) > 1e-6
                    ):
                        logger.warning(
                            f"{sym} 盘后兜底校验发现盘中复权因子滞后 "
                            f"(last_m_adj={last_m_adj_val:.6f} -> curr_adj={curr_adj:.6f})，已按最新因子写入日线与标的字典"
                        )

                # 2) 盘中模式下的当日除权因子预演 (情况 A: 当日首次入库分钟线)：
                # 检查在 (daily_target_date, target_date] 期间是否存在 category == 1 的除权除息记录
                if has_intraday_preview:
                    for ev_date, ev in sorted_events:
                        if daily_target_date is None or (ev_date > daily_target_date and ev_date <= target_date):
                            if prev_c is not None and prev_c > 0:
                                intraday_adj = calculate_next_adj_factor(curr_adj, prev_c, ev)
                                curr_adj = intraday_adj
                                adj_factor_changed = True
                                new_corp_actions.append({
                                    "symbol": sym,
                                    "event_date": ev_date,
                                    "category": 1,
                                    "cash_dividend": float(ev.get("fenhong") or 0.0) / 10.0,
                                    "bonus_share": float(ev.get("songzhuangu") or 0.0) / 10.0,
                                    "rights_share": float(ev.get("peigu") or 0.0) / 10.0,
                                    "rights_price": float(ev.get("peigujia") or 0.0),
                                })
                            adj_by_date[ev_date] = curr_adj

                # 分钟线映射对应日期的复权因子
                if not df_new_m.empty:
                    df_new_m["adj_factor"] = df_new_m["trading_date"].map(
                        lambda d: adj_by_date.get(d, curr_adj)
                    )
            elif not df_new_m.empty:
                # 情况 B: 同日盘中 Slot 2~16 增量推进，免重复拉取除权接口，直接复用当日已入库分钟线的复权因子
                if last_m is not None and last_m == target_date:
                    intra_adj = (
                        last_m_adj_val
                        if last_m_adj_val is not None
                        else float(latest_adj)
                    )
                else:
                    intra_adj = curr_adj
                df_new_m["adj_factor"] = intra_adj
                curr_adj = intra_adj
        else:
            if not df_new_d.empty:
                df_new_d["adj_factor"] = 1.0
            if not df_new_m.empty:
                df_new_m["adj_factor"] = 1.0

        # 持久化写回 security_info 的最新复权因子
        if not df_new_d.empty or adj_factor_changed:
            persisted_adj = curr_adj
        elif not df_new_m.empty and last_m is not None and last_m == target_date:
            persisted_adj = (
                float(last_m_adj)
                if (last_m_adj is not None and not pd.isna(last_m_adj))
                else float(latest_adj)
            )
        else:
            persisted_adj = latest_adj

        # 4.5 个股新日线入库前按需刷新流通股本 liutongguben（缺失、周五兜底、发生除权或股本变动时拉取）
        db_ltgb = extract_liutongguben({"liutongguben": task.get("liutongguben")})
        active_ltgb = db_ltgb if sec_type == "STOCK" else None
        liutongguben_changed = False
        if sec_type == "STOCK" and not df_new_d.empty:
            max_new_d_date = df_new_d["trade_date"].iloc[-1]
            need_finance_refresh = (
                db_ltgb is None
                or is_friday_audit
                or adj_factor_changed
                or _has_share_change_in_window(events, last_d, max_new_d_date)
            )
            if need_finance_refresh:
                fin_info = self.fetcher.fetch_finance_info(sym)
                fetched_ltgb = extract_liutongguben(fin_info)
                if fetched_ltgb is None and db_ltgb is None:
                    if events is not None:
                        fetched_ltgb = extract_liutongguben_from_xdxr(events)
                    elif fin_info is None or isinstance(fin_info, dict):
                        events = self.fetcher.fetch_xdxr_events(sym)
                        fetched_ltgb = extract_liutongguben_from_xdxr(events)
                if fetched_ltgb is not None:
                    if db_ltgb is None or abs(fetched_ltgb - db_ltgb) > 1e-3:
                        liutongguben_changed = True
                    active_ltgb = fetched_ltgb
            else:
                finance_skipped = True

        # 5. 计算日线快照列字典与 turn10
        daily_cols: Optional[Dict[str, Any]] = None
        daily_rows = 0
        if not df_new_d.empty:
            df_new_d["symbol"] = sym
            df_new_d["code"] = task["code"]
            df_new_d["bar_seq"] = np.arange(
                last_bar_seq + 1, last_bar_seq + 1 + len(df_new_d), dtype=np.int32
            )
            daily_cols, daily_states = MultiCycleKDJEngine.compute_daily_columns(
                df_new_d,
                init_states=daily_states,
                prev_volumes=task.get("prev_daily_volumes"),
                liutongguben=active_ltgb,
            )
            daily_rows = len(df_new_d)

        # 6. 计算 15 分钟线快照列字典
        minute_cols: Optional[Dict[str, Any]] = None
        minute_rows = 0
        if not df_new_m.empty:
            df_new_m["symbol"] = sym
            df_new_m["code"] = task["code"]
            minute_cols, minute_states = MultiCycleKDJEngine.compute_minute_columns(
                df_new_m, cutoff_date=None, init_states=minute_states
            )
            minute_rows = len(df_new_m)

        # 7. 按需收集已发生数据推进的周期增量状态（延迟到主线程一次性转 DataFrame）
        all_updated_states: List[PeriodState] = []
        if daily_rows > 0:
            all_updated_states.extend(daily_states.values())
        if minute_rows > 0:
            all_updated_states.extend(minute_states.values())

        return _SymbolResult({
            "symbol": sym,
            "latest_adj_factor": persisted_adj,
            "adj_factor_changed": adj_factor_changed,
            "liutongguben": active_ltgb,
            "liutongguben_changed": liutongguben_changed,
            "daily_cols": daily_cols,
            "daily_rows": daily_rows,
            "minute_cols": minute_cols,
            "minute_rows": minute_rows,
            "states_list": all_updated_states,
            "state_updated_at": get_cn_now(),
            "corp_actions": new_corp_actions,
            "xdxr_skipped_by_quote": xdxr_skipped_by_quote,
            "xdxr_reused_intraday": xdxr_reused_intraday,
            "finance_skipped": finance_skipped,
        })

    def _flush_results_to_db(
        self,
        batch_results: List[Dict],
        do_checkpoint: bool = True,
    ) -> Tuple[int, int, int]:
        """将内存中聚合完成的更新结果在一个原子事务内集中写入 DuckDB。"""
        if not batch_results:
            if do_checkpoint:
                con_chk = self._connect_rw()
                try:
                    con_chk.execute("CHECKPOINT;")
                finally:
                    con_chk.close()
            return 0, 0, 0

        cn_now = get_cn_now()

        # 优先走零碎片列数组拼接路径，同时兼容旧格式 DataFrame 输入
        d_col_list = [r["daily_cols"] for r in batch_results if r.get("daily_cols")]
        if d_col_list:
            b_df_d = _concat_col_dicts(d_col_list, DAILY_SNAPSHOT_COLUMNS)
        else:
            d_list = [
                r["daily_snap"]
                for r in batch_results
                if "daily_snap" in r and not r["daily_snap"].empty
            ]
            b_df_d = pd.concat(d_list, ignore_index=True) if d_list else pd.DataFrame()

        m_col_list = [r["minute_cols"] for r in batch_results if r.get("minute_cols")]
        if m_col_list:
            b_df_m = _concat_col_dicts(m_col_list, MINUTE_SNAPSHOT_COLUMNS)
        else:
            m_list = [
                r["minute_snap"]
                for r in batch_results
                if "minute_snap" in r and not r["minute_snap"].empty
            ]
            b_df_m = pd.concat(m_list, ignore_index=True) if m_list else pd.DataFrame()

        all_states: List[PeriodState] = []
        legacy_s_list = []
        for r in batch_results:
            st_list = r.get("states_list")
            if st_list:
                all_states.extend(st_list)
            elif "state_df" in r and not r["state_df"].empty:
                legacy_s_list.append(r["state_df"])
        if all_states and not legacy_s_list:
            b_df_s = states_to_df(all_states, updated_at=cn_now)
        elif legacy_s_list and not all_states:
            b_df_s = pd.concat(legacy_s_list, ignore_index=True)
        elif all_states and legacy_s_list:
            b_df_s = pd.concat(
                [states_to_df(all_states, updated_at=cn_now)] + legacy_s_list,
                ignore_index=True,
            )
        else:
            b_df_s = pd.DataFrame()

        ca_list = []
        for r in batch_results:
            if r.get("corp_actions"):
                ca_list.extend(r["corp_actions"])
        b_df_ca = (
            pd.DataFrame(ca_list).drop_duplicates(
                subset=["symbol", "event_date", "category"], keep="last"
            )
            if ca_list
            else pd.DataFrame()
        )

        sym_cnt = len(batch_results)
        added_d = len(b_df_d)
        added_m = len(b_df_m)

        con = self._connect_rw()
        try:
            con.execute("PRAGMA threads=8;")
            con.execute("BEGIN TRANSACTION;")

            if not b_df_d.empty:
                con.register("tmp_batch_daily", b_df_d)
                con.execute(
                    "INSERT OR IGNORE INTO daily_snapshot BY NAME SELECT * FROM tmp_batch_daily"
                )
                con.unregister("tmp_batch_daily")

            if not b_df_m.empty:
                con.register("tmp_batch_minute", b_df_m)
                con.execute(
                    "INSERT OR IGNORE INTO minute_snapshot BY NAME SELECT * FROM tmp_batch_minute"
                )
                con.unregister("tmp_batch_minute")

            if not b_df_s.empty:
                con.register("tmp_batch_state", b_df_s)
                con.execute(
                    "INSERT OR REPLACE INTO incremental_state BY NAME SELECT * FROM tmp_batch_state"
                )
                con.unregister("tmp_batch_state")

            if not b_df_ca.empty:
                con.register("tmp_batch_ca", b_df_ca)
                con.execute(
                    "INSERT OR IGNORE INTO corporate_action BY NAME SELECT * FROM tmp_batch_ca"
                )
                con.unregister("tmp_batch_ca")

            adj_updates = [
                {"symbol": r["symbol"], "latest_adj_factor": r["latest_adj_factor"]}
                for r in batch_results
                if (r.get("daily_rows", 0) > 0)
                or ("daily_snap" in r and not r["daily_snap"].empty)
                or r.get("adj_factor_changed")
            ]
            if adj_updates:
                df_adj_upd = pd.DataFrame(adj_updates).drop_duplicates(
                    subset=["symbol"], keep="last"
                )
                con.register("tmp_batch_adj", df_adj_upd)
                con.execute("""
                    UPDATE security_info s
                    SET latest_adj_factor = u.latest_adj_factor, updated_at = ?
                    FROM tmp_batch_adj u
                    WHERE s.symbol = u.symbol
                """, [cn_now])
                con.unregister("tmp_batch_adj")

            ltgb_updates = [
                {"symbol": r["symbol"], "liutongguben": r["liutongguben"]}
                for r in batch_results
                if r.get("liutongguben_changed") and r.get("liutongguben") is not None
            ]
            if ltgb_updates:
                df_ltgb_upd = pd.DataFrame(ltgb_updates).drop_duplicates(
                    subset=["symbol"], keep="last"
                )
                con.register("tmp_batch_ltgb", df_ltgb_upd)
                con.execute("""
                    UPDATE security_info s
                    SET liutongguben = u.liutongguben, updated_at = ?
                    FROM tmp_batch_ltgb u
                    WHERE s.symbol = u.symbol
                """, [cn_now])
                con.unregister("tmp_batch_ltgb")

            con.execute("COMMIT;")
            if do_checkpoint:
                con.execute("CHECKPOINT;")
        except Exception as e:
            try:
                con.execute("ROLLBACK;")
            except Exception:
                pass
            logger.error(f"批量写入事务回滚: {e}")
            raise
        finally:
            con.close()

        del b_df_d, b_df_m, b_df_s, b_df_ca
        gc.collect()
        return sym_cnt, added_d, added_m

    def run_update(
        self,
        allow_intraday: bool = False,
        limit: Optional[int] = None,
        batch_size: int = 500,
    ) -> Dict:
        """执行日常增量更新主流程。"""
        total_start = time.perf_counter()
        logger.info("=== 启动日常增量更新流程 ===")

        # 0. 并发预检通达信节点池，临时屏蔽异常与慢尾节点并按 /24 子网配额与延时择优排序
        t_prescan_start = time.perf_counter()
        if isinstance(self.fetcher, TdxFetcher):
            self.fetcher.refresh_server_pool()
        t_prescan = round(time.perf_counter() - t_prescan_start, 2)

        # 1. 获取最新市场状态 (支持 get_latest_market_dates 与 get_latest_market_status 双向兼容)
        t_plan_start = time.perf_counter()
        use_market_dates = False
        if hasattr(self.fetcher, "get_latest_market_dates"):
            res_dates = self.fetcher.get_latest_market_dates(allow_intraday)
            if isinstance(res_dates, (tuple, list)) and len(res_dates) == 3:
                daily_target_date, minute_target_date, is_closed = res_dates
                use_market_dates = True

        if not use_market_dates:
            target_date, is_closed = self.fetcher.get_latest_market_status(allow_intraday)
            daily_target_date = target_date
            minute_target_date = target_date

        is_friday_audit = minute_target_date.weekday() == 4
        logger.info(
            f"市场判定: 日线目标日={daily_target_date}, 分钟目标日={minute_target_date}, "
            f"是否完整收盘={is_closed}, allow_intraday={allow_intraday}, 周五全量校验={is_friday_audit}"
        )

        # 2. 单只读连接完成更新计划分析 + 按单标的精确过滤读取增量状态与近 9 日成交量
        states_by_sym: Dict[str, Dict[str, PeriodState]] = {}
        prev_vols_by_sym: Dict[str, List[float]] = {}
        loaded_state_rows = 0
        daily_task_cnt = 0
        minute_task_cnt = 0

        con_ro = duckdb.connect(self.db_path, read_only=True)
        try:
            con_ro.execute("PRAGMA threads=8;")
            tasks = self.get_update_plan(
                target_date=minute_target_date,
                allow_intraday=allow_intraday,
                daily_target_date=daily_target_date,
                con=con_ro,
            )
            if limit is not None and limit > 0:
                tasks = tasks[:limit]

            total_tasks = len(tasks)
            if total_tasks == 0:
                t_plan_state = round(time.perf_counter() - t_plan_start, 2)
                elapsed = round(time.perf_counter() - total_start, 2)
                logger.info(
                    f"全市场标的均已是最新状态，无需更新！[预检={t_prescan:.2f}s | 计划检查={t_plan_state:.2f}s | 总耗时={elapsed:.2f}s]"
                )
                return {
                    "status": "SKIPPED_ALREADY_UP_TO_DATE",
                    "target_date": minute_target_date,
                    "symbols_updated": 0,
                    "elapsed_seconds": elapsed,
                }

            daily_task_cnt = sum(1 for t in tasks if t["needs_daily"])
            minute_task_cnt = sum(1 for t in tasks if t["needs_minute"])
            any_needs_daily = daily_task_cnt > 0

            daily_period_sql = ", ".join(f"'{p}'" for p in DAILY_PERIOD_NAMES)
            minute_period_sql = ", ".join(f"'{p}'" for p in MINUTE_PERIOD_NAMES)
            state_reqs_df = pd.DataFrame({
                "symbol": [t["symbol"] for t in tasks],
                "needs_daily": [bool(t["needs_daily"]) for t in tasks],
                "needs_minute": [bool(t["needs_minute"]) for t in tasks],
            })
            con_ro.register("tmp_state_reqs", state_reqs_df)
            st_rows = con_ro.execute(f"""
                SELECT s.symbol, s.period, s.last_closed_bucket_id, s.closed_highs_adj, s.closed_lows_adj,
                       s.sk_closed, s.sd_closed, s.mk_closed, s.md_closed, s.last_valid_rsv13, s.last_valid_rsv104,
                       s.bar_count, s.high_adj, s.low_adj, s.updated_at
                FROM incremental_state s
                JOIN tmp_state_reqs b ON s.symbol = b.symbol
                WHERE (b.needs_daily AND s.period IN ({daily_period_sql}))
                   OR (b.needs_minute AND s.period IN ({minute_period_sql}))
            """).fetchall()
            con_ro.unregister("tmp_state_reqs")
            loaded_state_rows = len(st_rows)

            if any_needs_daily:
                daily_stock_reqs = [
                    {"symbol": t["symbol"], "min_seq": max(0, int(t["last_bar_seq"]) - 8)}
                    for t in tasks
                    if t["needs_daily"] and t["sec_type"] == "STOCK" and t["last_bar_seq"] >= 0
                ]
                if daily_stock_reqs:
                    con_ro.register("tmp_vol_req", pd.DataFrame(daily_stock_reqs))
                    vol_rows = con_ro.execute("""
                        SELECT d.symbol, d.volume
                        FROM daily_snapshot d
                        JOIN tmp_vol_req r ON d.symbol = r.symbol AND d.bar_seq >= r.min_seq
                        ORDER BY d.symbol ASC, d.bar_seq ASC
                    """).fetchall()
                    con_ro.unregister("tmp_vol_req")
                    for sym_v, vol_v in vol_rows:
                        prev_vols_by_sym.setdefault(sym_v, []).append(
                            float(vol_v) if (vol_v is not None and not pd.isna(vol_v)) else np.nan
                        )

            for r in st_rows:
                st_obj = PeriodState.from_db_row(r)
                states_by_sym.setdefault(st_obj.symbol, {})[st_obj.period] = st_obj
        finally:
            con_ro.close()

        t_plan_state = round(time.perf_counter() - t_plan_start, 2)

        # 2.5 周一~周四批量拉取个股交易所昨收参考价，用于高速预筛除权标的及盘后跨进程防漏检校验
        t_quote_start = time.perf_counter()
        quote_last_close_map: Dict[str, float] = {}
        quote_prescreen_active = False
        if not is_friday_audit and hasattr(self.fetcher, "fetch_quotes_last_close"):
            quote_candidates = [
                t["symbol"]
                for t in tasks
                if t["sec_type"] == "STOCK"
                and t["last_d_date"] is not None
                and t["last_close"] is not None
                and (minute_target_date - t["last_d_date"]).days <= 4
                and (
                    t["needs_daily"]
                    or (
                        allow_intraday
                        and minute_target_date > daily_target_date
                        and (t["last_m_date"] is None or t["last_m_date"] < minute_target_date)
                    )
                )
            ]
            if quote_candidates:
                raw_quotes = self.fetcher.fetch_quotes_last_close(
                    quote_candidates,
                    max_workers=min(self.max_workers, 12),
                )
                if isinstance(raw_quotes, dict):
                    quote_last_close_map = raw_quotes
                    quote_prescreen_active = True
                    if not raw_quotes:
                        logger.warning(
                            f"批量行情快照预筛返回空结果 (候选 {len(quote_candidates)} 只)，本轮将回退逐股拉取除权接口"
                        )
        t_quote_prescreen = round(time.perf_counter() - t_quote_start, 2)

        for t in tasks:
            sym = t["symbol"]
            t["states_dict"] = states_by_sym.get(sym, {})
            t["prev_daily_volumes"] = prev_vols_by_sym.get(sym, [])
            t["is_friday_audit"] = is_friday_audit
            t["quote_last_close"] = quote_last_close_map.get(sym)
            t["quote_prescreen_active"] = quote_prescreen_active

        logger.info(
            f"本次共有 {total_tasks} 只标的需要更新 (日线 {daily_task_cnt} / 分钟线 {minute_task_cnt} | "
            f"按需读取状态 {loaded_state_rows:,} 行, 耗时 {t_plan_state:.2f}s | "
            f"行情预筛 {len(quote_last_close_map)} 只, 耗时 {t_quote_prescreen:.2f}s)"
        )

        # 3. 全量连续流式线程池拉取与 KDJ 计算（消除 500 标的同步屏障等待）
        flush_threshold = max(batch_size * 12, 6000)
        buffered_results: List[Dict] = []
        total_d_rows = 0
        total_m_rows = 0
        updated_symbols = 0
        completed_tasks = 0
        buffered_d_rows = 0
        buffered_m_rows = 0
        xdxr_skipped_cnt = 0
        xdxr_reused_cnt = 0
        finance_skipped_cnt = 0
        failed_symbols_list: List[str] = []
        write_seconds_acc = 0.0

        t_compute_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {
                executor.submit(self.process_symbol, t, minute_target_date): t
                for t in tasks
            }
            for fut in as_completed(futures):
                completed_tasks += 1
                try:
                    res = fut.result()
                    if res is not None:
                        buffered_results.append(res)
                        d_cnt = (
                            res["daily_rows"]
                            if "daily_rows" in res
                            else len(res["daily_snap"])
                        )
                        m_cnt = (
                            res["minute_rows"]
                            if "minute_rows" in res
                            else len(res["minute_snap"])
                        )
                        buffered_d_rows += d_cnt
                        buffered_m_rows += m_cnt
                        if res.get("xdxr_skipped_by_quote"):
                            xdxr_skipped_cnt += 1
                        if res.get("xdxr_reused_intraday"):
                            xdxr_reused_cnt += 1
                        if res.get("finance_skipped"):
                            finance_skipped_cnt += 1
                except Exception as e:
                    t = futures[fut]
                    failed_symbols_list.append(t["symbol"])
                    logger.error(f"{t['symbol']} 处理异常: {e}")

                if batch_size > 0 and completed_tasks % batch_size == 0:
                    logger.info(
                        f"流式进度: 已处理 {completed_tasks}/{total_tasks} 标的 | 有效更新 {updated_symbols + len(buffered_results)} 只 (日线 {total_d_rows + buffered_d_rows:,} 条, 分钟线 {total_m_rows + buffered_m_rows:,} 条)"
                    )

                if len(buffered_results) >= flush_threshold:
                    tw0 = time.perf_counter()
                    cnt, add_d, add_m = self._flush_results_to_db(
                        buffered_results, do_checkpoint=False
                    )
                    write_seconds_acc += time.perf_counter() - tw0
                    updated_symbols += cnt
                    total_d_rows += add_d
                    total_m_rows += add_m
                    buffered_results.clear()
                    buffered_d_rows = 0
                    buffered_m_rows = 0

        t_compute = max(
            0.0, round((time.perf_counter() - t_compute_start) - write_seconds_acc, 2)
        )

        # 4. 集中原子事务写库并执行唯一一次 CHECKPOINT
        if buffered_results or updated_symbols > 0:
            tw0 = time.perf_counter()
            cnt, add_d, add_m = self._flush_results_to_db(
                buffered_results, do_checkpoint=True
            )
            write_seconds_acc += time.perf_counter() - tw0
            updated_symbols += cnt
            total_d_rows += add_d
            total_m_rows += add_m
            buffered_results.clear()

        t_write = round(write_seconds_acc, 2)
        elapsed = round(time.perf_counter() - total_start, 2)
        failed_cnt = len(failed_symbols_list)
        failed_sample = failed_symbols_list[:10]
        if failed_cnt > 0:
            logger.warning(
                f"本轮存在 {failed_cnt} 只标的处理失败 (样本: {', '.join(failed_sample)})"
            )
        run_status = "FAILED" if (updated_symbols == 0 and failed_cnt > 0) else "SUCCESS"
        logger.info(
            f"=== 增量更新完成! 状态={run_status}, 标的数={updated_symbols}, 失败数={failed_cnt}, 日线={total_d_rows:,}, 分钟线={total_m_rows:,}, 总耗时={elapsed}s ==="
        )
        logger.info(
            f"阶段耗时拆解: 预检={t_prescan:.2f}s | 计划与状态读取={t_plan_state:.2f}s | 行情预筛={t_quote_prescreen:.2f}s | "
            f"网络拉取与KDJ计算={t_compute:.2f}s | DuckDB写入与Checkpoint={t_write:.2f}s | 总耗时={elapsed:.2f}s | "
            f"RPC剪枝(复用盘中xdxr={xdxr_reused_cnt}, 预筛跳过xdxr={xdxr_skipped_cnt}, 跳过finance={finance_skipped_cnt})"
        )

        return {
            "status": run_status,
            "target_date": minute_target_date,
            "symbols_updated": updated_symbols,
            "failed_symbols": failed_cnt,
            "failed_sample": failed_sample,
            "daily_rows_added": total_d_rows,
            "minute_rows_added": total_m_rows,
            "elapsed_seconds": elapsed,
        }
