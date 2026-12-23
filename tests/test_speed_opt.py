# -*- coding: utf-8 -*-
"""
tests/test_speed_opt.py —— 盘后更新提速方案 B 与 P1 加固专项单元测试
"""

import datetime
import time
from unittest.mock import MagicMock

import duckdb
import numpy as np
import pandas as pd
import pytest

from src.fetcher import TdxConnectionPool, TdxFetcher
from src.kdj_engine import (
    DAILY_PERIOD_NAMES,
    DAILY_SNAPSHOT_COLUMNS,
    MINUTE_PERIOD_NAMES,
    MINUTE_SNAPSHOT_COLUMNS,
    MultiCycleKDJEngine,
    PeriodState,
    states_to_df,
)
from src.schema import create_tables
from src.updater import DailyUpdater, _count_weekdays_between


def _seed_stock_db(db_file: str, last_date: datetime.date, last_close: float = 10.0, ltgb: float = 100_000_000.0):
    con = duckdb.connect(db_file)
    create_tables(con)
    con.execute("""
        INSERT INTO security_info (symbol, code, name, sec_type, exchange, board, latest_adj_factor, liutongguben)
        VALUES
            ('SZ000001', '000001', '平安银行', 'STOCK', 'SZSE', 'MAIN', 1.0, ?),
            ('SH600000', '600000', '浦发银行', 'STOCK', 'SSE', 'MAIN', 1.0, ?),
            ('SH000001', '000001', '上证指数', 'BROAD_INDEX', 'SSE', 'INDEX', 1.0, NULL)
    """, [ltgb, ltgb])

    for sym, code, sec_ltgb in [("SZ000001", "000001", ltgb), ("SH600000", "600000", ltgb), ("SH000001", "000001", None)]:
        df_init = pd.DataFrame([{
            "symbol": sym,
            "code": code,
            "trade_date": last_date,
            "bar_seq": 0,
            "open": last_close,
            "high": last_close + 0.2,
            "low": last_close - 0.2,
            "close": last_close,
            "volume": 1000.0,
            "amount": 10000.0,
            "adj_factor": 1.0,
        }])
        snap, st = MultiCycleKDJEngine.compute_daily_snapshot(df_init, liutongguben=sec_ltgb)
        con.register("tmp_d", snap)
        con.execute("INSERT INTO daily_snapshot BY NAME SELECT * FROM tmp_d")
        con.unregister("tmp_d")
        all_st = list(st.values()) + [PeriodState.initial(sym, p) for p in MINUTE_PERIOD_NAMES]
        con.register("tmp_s", states_to_df(all_st))
        con.execute("INSERT INTO incremental_state BY NAME SELECT * FROM tmp_s")
        con.unregister("tmp_s")
    con.close()


def test_count_weekdays_between_and_column_engines():
    """验证工作日跨度统计与 compute_*_columns 列直出接口与 snapshot 完全等价"""
    # 周五 2026-12-04 -> 周一 2026-12-07 仅 1 个工作日（不按 3 自然日放大）
    assert _count_weekdays_between(datetime.date(2026, 12, 4), datetime.date(2026, 12, 7)) == 1
    # 周一 2026-12-07 -> 周二 2026-12-08 为 1 个工作日
    assert _count_weekdays_between(datetime.date(2026, 12, 7), datetime.date(2026, 12, 8)) == 1
    # 周一 2026-12-07 -> 周五 2026-12-11 为 4 个工作日
    assert _count_weekdays_between(datetime.date(2026, 12, 7), datetime.date(2026, 12, 11)) == 4

    df_d = pd.DataFrame({
        "symbol": ["SZ000001"] * 5,
        "code": ["000001"] * 5,
        "trade_date": [datetime.date(2026, 11, 2) + datetime.timedelta(days=i) for i in range(5)],
        "bar_seq": np.arange(5, dtype=np.int32),
        "open": [10.0, 10.2, 10.4, 10.3, 10.6],
        "high": [10.3, 10.5, 10.7, 10.6, 10.9],
        "low": [9.8, 10.0, 10.2, 10.1, 10.4],
        "close": [10.2, 10.4, 10.5, 10.4, 10.8],
        "volume": [1000.0] * 5,
        "amount": [10000.0] * 5,
        "adj_factor": [1.0] * 5,
    })
    cols_d, _ = MultiCycleKDJEngine.compute_daily_columns(df_d, liutongguben=1e8)
    df_d_snap, _ = MultiCycleKDJEngine.compute_daily_snapshot(df_d, liutongguben=1e8)
    assert list(cols_d.keys()) == DAILY_SNAPSHOT_COLUMNS
    pd.testing.assert_frame_equal(pd.DataFrame(cols_d), df_d_snap)

    df_m = pd.DataFrame({
        "symbol": ["SZ000001"] * 4,
        "code": ["000001"] * 4,
        "trading_date": [datetime.date(2026, 11, 2)] * 4,
        "bar_end": [
            datetime.datetime(2026, 11, 2, 9, 45),
            datetime.datetime(2026, 11, 2, 10, 0),
            datetime.datetime(2026, 11, 2, 10, 15),
            datetime.datetime(2026, 11, 2, 10, 30),
        ],
        "slot_seq": np.array([1, 2, 3, 4], dtype=np.int32),
        "open": [10.0, 10.1, 10.2, 10.3],
        "high": [10.2, 10.3, 10.4, 10.5],
        "low": [9.9, 10.0, 10.1, 10.2],
        "close": [10.1, 10.2, 10.3, 10.4],
        "volume": [100.0] * 4,
        "amount": [1000.0] * 4,
        "adj_factor": [1.0] * 4,
    })
    cols_m, _ = MultiCycleKDJEngine.compute_minute_columns(df_m, cutoff_date=None)
    df_m_snap, _ = MultiCycleKDJEngine.compute_minute_snapshot(df_m, cutoff_date=None)
    assert list(cols_m.keys()) == MINUTE_SNAPSHOT_COLUMNS
    pd.testing.assert_frame_equal(pd.DataFrame(cols_m), df_m_snap)


def test_fetch_quotes_last_close_and_slow_node_pruning(monkeypatch):
    """测试批量行情快照接口与生产节点延时慢尾剔除"""
    servers = [
        ("139.9.50.1", 7709, "fast_1"),
        ("139.9.43.1", 7709, "fast_2"),
        ("139.9.90.1", 7709, "fast_3"),
        ("222.247.45.1", 7709, "fast_4"),
        ("103.251.85.1", 7709, "slow_tail_1"),
        ("103.251.85.2", 7709, "slow_tail_2"),
    ]

    class SpeedMockApi:
        def __init__(self, heartbeat=False):
            self.ip = None
            self.client = None

        def connect(self, ip, port, time_out=2.0):
            self.ip = ip
            self.client = object()
            return True

        def disconnect(self):
            self.client = None

        def get_security_bars(self, category, market, code, start, count):
            if category == 4 and self.ip.startswith("103.251."):
                time.sleep(0.18)
            return [{"close": 1.0}]

        def get_xdxr_info(self, market, code):
            return []

        def get_finance_info(self, market, code):
            return {"liutongguben": 100_000_000.0}

        def get_security_quotes(self, req_list):
            return [
                {"market": m, "code": c, "last_close": 12.34 if c == "000001" else 8.88}
                for m, c in req_list
            ]

    monkeypatch.setattr("src.fetcher.TdxHq_API", SpeedMockApi)
    pool = TdxConnectionPool(servers=servers)
    res = pool.probe_and_filter_servers(
        timeout=1.0, max_active=6, min_active=4, max_latency_ratio=2.0, min_latency_cutoff_ms=80.0
    )
    assert res["fallback"] is False
    assert len(pool.servers) == 4
    assert all(not s[2].startswith("slow_tail") for s in pool.servers)

    fetcher = TdxFetcher(pool=pool)
    quotes = fetcher.fetch_quotes_last_close(["SZ000001", "SH600000", "SH000001", "TDX880301"], chunk_size=1)
    assert quotes == {"SZ000001": 12.34, "SH600000": 8.88}
    pool.disconnect_thread()


def test_probe_excludes_connect_jitter_from_latency_ranking(monkeypatch):
    """测试预检按纯核心 K 线 RPC 耗时排序，剥离 TCP 握手抖动且默认收敛至 6 台节点"""
    servers = [
        ("139.9.50.1", 7709, "fast_kline_1"),
        ("139.9.43.1", 7709, "fast_kline_2"),
        ("139.9.90.1", 7709, "fast_kline_3"),
        ("222.247.45.1", 7709, "fast_kline_4"),
        ("124.232.133.1", 7709, "fast_kline_5"),
        ("148.70.31.1", 7709, "fast_kline_6"),
        ("114.28.173.1", 7709, "slow_kline_7"),
    ]

    class JitterMockApi:
        def __init__(self, heartbeat=False):
            self.ip = None
            self.client = None

        def connect(self, ip, port, time_out=2.0):
            self.ip = ip
            if ip.startswith("139.9.50."):
                # 模拟仅 TCP 握手偶发抖动，但核心 K 线极快
                time.sleep(0.12)
            self.client = object()
            return True

        def disconnect(self):
            self.client = None

        def get_security_bars(self, category, market, code, start, count):
            if category == 4 and self.ip.startswith("114.28.173."):
                time.sleep(0.15)
            return [{"close": 1.0}]

        def get_xdxr_info(self, market, code):
            return []

        def get_finance_info(self, market, code):
            return {"liutongguben": 100_000_000.0}

        def get_security_quotes(self, req_list):
            return [{"market": m, "code": c, "last_close": 10.0} for m, c in req_list]

    monkeypatch.setattr("src.fetcher.TdxHq_API", JitterMockApi)
    pool = TdxConnectionPool(servers=servers)
    res = pool.probe_and_filter_servers(timeout=1.0)
    assert res["fallback"] is False
    assert len(pool.servers) == 6
    selected_names = [s[2] for s in pool.servers]
    assert "fast_kline_1" in selected_names
    assert "slow_kline_7" not in selected_names
    pool.disconnect_thread()


def test_weekday_quote_prescreen_and_friday_full_audit(tmp_path, monkeypatch):
    """测试周一~周四 quotes 预筛跳过 xdxr/finance、遇除权必拉 xdxr，以及周五全量兜底刷新"""
    db_file = str(tmp_path / "test_scheme_b.duckdb")
    # 2026-12-07 为周一
    _seed_stock_db(db_file, last_date=datetime.date(2026, 12, 7), last_close=10.0, ltgb=100_000_000.0)

    # --- 1. 周二 (2026-12-08)：SZ000001 无除权(last_close=10.0)，SH600000 除权(last_close=9.5) ---
    d_tue = datetime.date(2026, 12, 8)
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))

    mock_fetcher = MagicMock()
    mock_fetcher.get_latest_market_dates.return_value = (d_tue, d_tue, True)
    mock_fetcher.fetch_quotes_last_close.return_value = {
        "SZ000001": 10.0,  # 与库内 last_close 一致 -> 跳过 xdxr & finance
        "SH600000": 9.5,   # 与库内 last_close 不一致 -> 必须拉 xdxr & finance
    }
    mock_fetcher.fetch_daily_bars.side_effect = lambda sym, sec_type, offset=15: [{
        "datetime": "2026-12-08",
        "open": 9.5 if sym == "SH600000" else 10.0,
        "high": 9.8 if sym == "SH600000" else 10.3,
        "low": 9.4 if sym == "SH600000" else 9.9,
        "close": 9.6 if sym == "SH600000" else 10.1,
        "vol": 200000,
        "amount": 2000000,
    }]
    mock_fetcher.fetch_minute_bars.return_value = [
        {"datetime": "2026-12-08 09:45", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "vol": 10000, "amount": 100000},
        {"datetime": "2026-12-08 15:00", "open": 10.0, "high": 10.2, "low": 9.9, "close": 10.1, "vol": 10000, "amount": 101000},
    ]
    mock_fetcher.fetch_xdxr_events.side_effect = lambda sym: (
        [{"year": 2026, "month": 12, "day": 8, "category": 1, "fenhong": 5.0, "songzhuangu": 0.0, "peigu": 0.0, "peigujia": 0.0}]
        if sym == "SH600000"
        else []
    )
    mock_fetcher.fetch_finance_info.return_value = {"liutongguben": 100_000_000.0}

    updater = DailyUpdater(db_path=db_file, fetcher=mock_fetcher, max_workers=4)
    res_tue = updater.run_update(allow_intraday=False)
    assert res_tue["status"] == "SUCCESS"
    assert res_tue["daily_rows_added"] == 3
    assert res_tue["minute_rows_added"] == 6

    # 关键断言：仅 SH600000 触发了 xdxr 与 finance，SZ000001 成功剪枝
    xdxr_syms = [c.args[0] for c in mock_fetcher.fetch_xdxr_events.call_args_list]
    fin_syms = [c.args[0] for c in mock_fetcher.fetch_finance_info.call_args_list]
    assert xdxr_syms == ["SH600000"]
    assert fin_syms == ["SH600000"]

    con = duckdb.connect(db_file, read_only=True)
    adj_600 = con.execute(
        "SELECT adj_factor FROM daily_snapshot WHERE symbol='SH600000' AND trade_date='2026-12-08'"
    ).fetchone()[0]
    adj_001 = con.execute(
        "SELECT adj_factor FROM daily_snapshot WHERE symbol='SZ000001' AND trade_date='2026-12-08'"
    ).fetchone()[0]
    con.close()
    assert pytest.approx(adj_600, 1e-6) == 10.0 / 9.5
    assert pytest.approx(adj_001, 1e-6) == 1.0

    # --- 2. 周五 (2026-12-11)：强制全量校验 xdxr 与 finance，不调 quotes 跳过 ---
    d_fri = datetime.date(2026, 12, 11)
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 11, 15, 35, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 11, 15, 35, 0))

    mock_fetcher.fetch_quotes_last_close.reset_mock()
    mock_fetcher.fetch_xdxr_events.reset_mock()
    mock_fetcher.fetch_finance_info.reset_mock()
    mock_fetcher.get_latest_market_dates.return_value = (d_fri, d_fri, True)
    mock_fetcher.fetch_daily_bars.side_effect = lambda sym, sec_type, offset=15: [{
        "datetime": "2026-12-11", "open": 10.0, "high": 10.2, "low": 9.9, "close": 10.1, "vol": 200000, "amount": 2000000
    }]
    mock_fetcher.fetch_minute_bars.return_value = []
    mock_fetcher.fetch_xdxr_events.side_effect = lambda sym: []
    mock_fetcher.fetch_finance_info.side_effect = lambda sym: (
        {"liutongguben": 120_000_000.0} if sym == "SZ000001" else {"liutongguben": 100_000_000.0}
    )

    res_fri = updater.run_update(allow_intraday=False)
    assert res_fri["status"] == "SUCCESS"
    assert mock_fetcher.fetch_quotes_last_close.call_count == 0
    assert set(c.args[0] for c in mock_fetcher.fetch_xdxr_events.call_args_list) == {"SZ000001", "SH600000"}
    assert set(c.args[0] for c in mock_fetcher.fetch_finance_info.call_args_list) == {"SZ000001", "SH600000"}

    con = duckdb.connect(db_file, read_only=True)
    ltgb_001 = con.execute("SELECT liutongguben FROM security_info WHERE symbol='SZ000001'").fetchone()[0]
    con.close()
    assert pytest.approx(ltgb_001, 1e-3) == 120_000_000.0


def test_per_symbol_on_demand_state_read(tmp_path, monkeypatch):
    """测试存在个别停牌标的时，incremental_state 严格按单标的粒度过滤读取，避免全市场误读 12 周期"""
    db_file = str(tmp_path / "test_per_sym_state.duckdb")
    _seed_stock_db(db_file, last_date=datetime.date(2026, 12, 7), last_close=10.0, ltgb=100_000_000.0)

    # 模拟 SH600000 长期停牌（日线停在 2026-12-01），导致盘中仍有 needs_daily=True
    con = duckdb.connect(db_file)
    con.execute("UPDATE daily_snapshot SET trade_date = '2026-12-01' WHERE symbol = 'SH600000'")
    con.close()

    d_prev = datetime.date(2026, 12, 7)
    d_tue = datetime.date(2026, 12, 8)
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 10, 5, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 10, 5, 0))

    mock_fetcher = MagicMock()
    mock_fetcher.get_latest_market_dates.return_value = (d_prev, d_tue, False)
    mock_fetcher.fetch_quotes_last_close.return_value = {"SZ000001": 10.0, "SH600000": 10.0}
    mock_fetcher.fetch_daily_bars.return_value = []
    mock_fetcher.fetch_minute_bars.side_effect = lambda sym, sec_type, offset=48: (
        [{"datetime": "2026-12-08 15:00", "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "vol": 10000, "amount": 100000}]
        if sym == "SZ000001"
        else []
    )
    mock_fetcher.fetch_xdxr_events.return_value = []

    updater = DailyUpdater(db_path=db_file, fetcher=mock_fetcher, max_workers=2)
    captured_intra = {}
    orig_process = updater.process_symbol

    def spy_process_intra(task, td):
        captured_intra[task["symbol"]] = set(task["states_dict"].keys())
        return orig_process(task, td)

    monkeypatch.setattr(updater, "process_symbol", spy_process_intra)
    # 盘中 15:05 模拟 SZ000001 已走完 Slot 16，验证盘中仅读 4 周期
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 5, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 5, 0))
    res_intra = updater.run_update(allow_intraday=True)
    assert res_intra["status"] == "SUCCESS"
    assert captured_intra["SZ000001"] == set(MINUTE_PERIOD_NAMES)
    assert captured_intra["SH000001"] == set(MINUTE_PERIOD_NAMES)
    assert captured_intra["SH600000"] == set(DAILY_PERIOD_NAMES) | set(MINUTE_PERIOD_NAMES)

    # 盘后 15:35：SZ000001 分钟线已达 Slot 16 (仅需日线)，SH600000 仍同时需日线+分钟线
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))
    mock_fetcher.get_latest_market_dates.return_value = (d_tue, d_tue, True)
    mock_fetcher.fetch_daily_bars.side_effect = lambda sym, sec_type, offset=15: (
        [{"datetime": "2026-12-08", "open": 10.0, "high": 10.2, "low": 9.9, "close": 10.1, "vol": 100000, "amount": 1010000}]
        if sym == "SZ000001"
        else []
    )
    mock_fetcher.fetch_minute_bars.return_value = []

    captured_post = {}

    def spy_process_post(task, td):
        captured_post[task["symbol"]] = set(task["states_dict"].keys())
        return orig_process(task, td)

    monkeypatch.setattr(updater, "process_symbol", spy_process_post)
    res_post = updater.run_update(allow_intraday=False)
    assert res_post["status"] == "SUCCESS"
    assert captured_post["SZ000001"] == set(DAILY_PERIOD_NAMES)
    assert captured_post["SH600000"] == set(DAILY_PERIOD_NAMES) | set(MINUTE_PERIOD_NAMES)


def test_cross_process_intraday_xdxr_failure_repaired_postmarket_and_friday_audit(tmp_path, monkeypatch):
    """测试跨进程（独立 DailyUpdater 实例）下：
    1) 周一~周四盘中 xdxr 拉取失败写入旧因子，盘后由 quotes 哨兵拦截并兜底补算正确复权因子；
    2) 周五盘中 xdxr 拉取失败写入旧因子，盘后不依赖内存标记强制全量兜底补算正确复权因子。
    """
    # --- 场景 A：周二 (2026-12-08) 跨进程防漏检 ---
    db_tue = str(tmp_path / "test_cross_proc_tue.duckdb")
    d_mon = datetime.date(2026, 12, 7)
    d_tue = datetime.date(2026, 12, 8)
    _seed_stock_db(db_tue, last_date=d_mon, last_close=10.0, ltgb=100_000_000.0)

    # 进程 1（盘中 10:05）：SZ000001 除权但 fetch_xdxr_events 失败返回 None，SH600000 无除权
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 10, 5, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 10, 5, 0))
    fetcher_p1 = MagicMock()
    fetcher_p1.get_latest_market_dates.return_value = (d_mon, d_tue, False)
    fetcher_p1.fetch_quotes_last_close.return_value = {"SZ000001": 9.5, "SH600000": 10.0}
    fetcher_p1.fetch_xdxr_events.return_value = None  # 模拟盘中接口失败
    fetcher_p1.fetch_daily_bars.return_value = []
    fetcher_p1.fetch_minute_bars.return_value = [
        {"datetime": "2026-12-08 09:45", "open": 9.5, "high": 9.6, "low": 9.4, "close": 9.5, "vol": 10000, "amount": 95000}
    ]

    updater_p1 = DailyUpdater(db_path=db_tue, fetcher=fetcher_p1, max_workers=2)
    res_p1 = updater_p1.run_update(allow_intraday=True)
    assert res_p1["status"] == "SUCCESS"

    con = duckdb.connect(db_tue, read_only=True)
    m_adj_p1 = con.execute(
        "SELECT adj_factor FROM minute_snapshot WHERE symbol='SZ000001' AND trading_date='2026-12-08'"
    ).fetchone()[0]
    con.close()
    assert pytest.approx(m_adj_p1, 1e-6) == 1.0  # 盘中失败导致滞后写入 1.0

    # 进程 2（盘后 15:35，全新 DailyUpdater 实例，_xdxr_failed_intraday 为空）
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))
    fetcher_p2 = MagicMock()
    fetcher_p2.get_latest_market_dates.return_value = (d_tue, d_tue, True)
    fetcher_p2.fetch_quotes_last_close.return_value = {"SZ000001": 9.5, "SH600000": 10.0}
    fetcher_p2.fetch_daily_bars.return_value = [
        {"datetime": "2026-12-08", "open": 9.5, "high": 9.8, "low": 9.4, "close": 9.6, "vol": 200000, "amount": 1920000}
    ]
    fetcher_p2.fetch_minute_bars.return_value = []
    fetcher_p2.fetch_xdxr_events.side_effect = lambda sym: (
        [{"year": 2026, "month": 12, "day": 8, "category": 1, "fenhong": 5.0, "songzhuangu": 0.0, "peigu": 0.0, "peigujia": 0.0}]
        if sym == "SZ000001"
        else []
    )
    fetcher_p2.fetch_finance_info.return_value = {"liutongguben": 100_000_000.0}

    updater_p2 = DailyUpdater(db_path=db_tue, fetcher=fetcher_p2, max_workers=2)
    res_p2 = updater_p2.run_update(allow_intraday=False)
    assert res_p2["status"] == "SUCCESS"
    # 关键断言：SZ000001 被 quotes 哨兵拦截并补拉 xdxr，SH600000 经 quotes 确认后免调 xdxr
    assert [c.args[0] for c in fetcher_p2.fetch_xdxr_events.call_args_list] == ["SZ000001"]

    con = duckdb.connect(db_tue, read_only=True)
    d_adj_p2 = con.execute(
        "SELECT adj_factor FROM daily_snapshot WHERE symbol='SZ000001' AND trade_date='2026-12-08'"
    ).fetchone()[0]
    sec_adj_p2 = con.execute(
        "SELECT latest_adj_factor FROM security_info WHERE symbol='SZ000001'"
    ).fetchone()[0]
    con.close()
    assert pytest.approx(d_adj_p2, 1e-6) == 10.0 / 9.5
    assert pytest.approx(sec_adj_p2, 1e-6) == 10.0 / 9.5

    # --- 场景 B：周五 (2026-12-11) 跨进程兜底审计 ---
    db_fri = str(tmp_path / "test_cross_proc_fri.duckdb")
    d_thu = datetime.date(2026, 12, 10)
    d_fri = datetime.date(2026, 12, 11)
    _seed_stock_db(db_fri, last_date=d_thu, last_close=10.0, ltgb=100_000_000.0)

    # 进程 1（周五盘中 10:05）：fetch_xdxr_events 失败返回 None
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 11, 10, 5, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 11, 10, 5, 0))
    fetcher_f1 = MagicMock()
    fetcher_f1.get_latest_market_dates.return_value = (d_thu, d_fri, False)
    fetcher_f1.fetch_xdxr_events.return_value = None
    fetcher_f1.fetch_daily_bars.return_value = []
    fetcher_f1.fetch_minute_bars.return_value = [
        {"datetime": "2026-12-11 09:45", "open": 9.5, "high": 9.6, "low": 9.4, "close": 9.5, "vol": 10000, "amount": 95000}
    ]
    DailyUpdater(db_path=db_fri, fetcher=fetcher_f1, max_workers=2).run_update(allow_intraday=True)

    # 进程 2（周五盘后 15:35，全新实例）：强制兜底校验 xdxr 并修正日线复权因子
    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 11, 15, 35, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 11, 15, 35, 0))
    fetcher_f2 = MagicMock()
    fetcher_f2.get_latest_market_dates.return_value = (d_fri, d_fri, True)
    fetcher_f2.fetch_daily_bars.return_value = [
        {"datetime": "2026-12-11", "open": 9.5, "high": 9.8, "low": 9.4, "close": 9.6, "vol": 200000, "amount": 1920000}
    ]
    fetcher_f2.fetch_minute_bars.return_value = []
    fetcher_f2.fetch_xdxr_events.side_effect = lambda sym: (
        [{"year": 2026, "month": 12, "day": 11, "category": 1, "fenhong": 5.0, "songzhuangu": 0.0, "peigu": 0.0, "peigujia": 0.0}]
        if sym == "SZ000001"
        else []
    )
    fetcher_f2.fetch_finance_info.return_value = {"liutongguben": 100_000_000.0}

    res_f2 = DailyUpdater(db_path=db_fri, fetcher=fetcher_f2, max_workers=2).run_update(allow_intraday=False)
    assert res_f2["status"] == "SUCCESS"
    assert fetcher_f2.fetch_quotes_last_close.call_count == 0
    assert set(c.args[0] for c in fetcher_f2.fetch_xdxr_events.call_args_list) == {"SZ000001", "SH600000"}

    con = duckdb.connect(db_fri, read_only=True)
    d_adj_f2 = con.execute(
        "SELECT adj_factor FROM daily_snapshot WHERE symbol='SZ000001' AND trade_date='2026-12-11'"
    ).fetchone()[0]
    con.close()
    assert pytest.approx(d_adj_f2, 1e-6) == 10.0 / 9.5


def test_external_server_config_and_low_pool_warning(tmp_path, monkeypatch, caplog):
    """验证外部热配置 tdx_servers.json 加载、去重合并及可用节点 <=2 台时的低水位告警。"""
    import json
    import logging
    from src.fetcher import load_external_servers, merge_server_lists

    cfg_file = tmp_path / "tdx_servers.json"
    cfg_file.write_text(
        json.dumps(
            {
                "servers": [
                    {"host": "11.22.33.44", "port": 7709, "name": "外部节点1"},
                    ["11.22.33.44", 7709, "重复应忽略"],
                    ["11.22.33.55", 7709, "外部节点2"],
                ]
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    loaded = load_external_servers(str(cfg_file))
    assert loaded == [("11.22.33.44", 7709, "外部节点1"), ("11.22.33.55", 7709, "外部节点2")]

    merged = merge_server_lists(loaded, [("11.22.33.55", 7709, "旧名"), ("11.22.33.66", 7709, "内置3")])
    assert len(merged) == 3
    assert merged[1][2] == "外部节点2"

    class _MockApiLow:
        def __init__(self, heartbeat=False):
            self.ip = None
            self.client = None

        def connect(self, ip, port, time_out=1.2):
            self.ip = ip
            return ip == "11.22.33.44"

        def get_security_bars(self, cat, mkt, code, start, count):
            return [{"open": 10.0, "high": 10.2, "low": 9.9, "close": 10.1}]

        def get_xdxr_info(self, mkt, code):
            return []

        def get_finance_info(self, mkt, code):
            return {"liutongguben": 1e8}

        def get_security_quotes(self, pairs):
            return [{"market": 0, "code": "000001", "last_close": 10.0}]

        def disconnect(self):
            pass

    monkeypatch.setattr("src.fetcher.TdxHq_API", _MockApiLow)
    pool = TdxConnectionPool(servers=None, config_path=str(cfg_file))
    with caplog.at_level(logging.WARNING, logger="fetcher"):
        res = pool.probe_and_filter_servers(timeout=1.0)
    assert len(res["active"]) == 1
    assert any("可用节点数偏低" in rec.message for rec in caplog.records)


def test_updater_tracks_failed_symbols_and_empty_quotes_warning(tmp_path, monkeypatch, caplog):
    """验证单标的异常被计入 failed_symbols / failed_sample，全败返回 FAILED，空预筛触发 WARNING。"""
    import logging

    db_path = str(tmp_path / "test_fail_obs.duckdb")
    d0 = datetime.date(2026, 12, 7)
    d1 = datetime.date(2026, 12, 8)
    _seed_stock_db(db_path, last_date=d0, last_close=10.0, ltgb=100_000_000.0)

    monkeypatch.setattr("src.fetcher.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))
    monkeypatch.setattr("src.updater.get_cn_now", lambda: datetime.datetime(2026, 12, 8, 15, 35, 0))

    fetcher = MagicMock()
    fetcher.get_latest_market_dates.return_value = (d1, d1, True)
    fetcher.fetch_quotes_last_close.return_value = {}
    fetcher.fetch_daily_bars.side_effect = lambda sym, sec_type, offset=15: (
        (_ for _ in ()).throw(RuntimeError("boom"))
        if sym == "SZ000001"
        else [{"datetime": "2026-12-08", "open": 10.0, "high": 10.3, "low": 9.9, "close": 10.2, "vol": 100000, "amount": 1020000}]
    )
    fetcher.fetch_minute_bars.return_value = []
    fetcher.fetch_xdxr_events.return_value = []
    fetcher.fetch_finance_info.return_value = {"liutongguben": 100_000_000.0}

    with caplog.at_level(logging.WARNING, logger="updater"):
        res_partial = DailyUpdater(db_path=db_path, fetcher=fetcher, max_workers=2).run_update(allow_intraday=False)
    assert res_partial["status"] == "SUCCESS"
    assert res_partial["symbols_updated"] == 2
    assert res_partial["failed_symbols"] == 1
    assert res_partial["failed_sample"] == ["SZ000001"]
    assert any("批量行情快照预筛返回空结果" in rec.message for rec in caplog.records)
    assert any("标的处理失败" in rec.message for rec in caplog.records)

    # 全败场景应返回 FAILED (只剩 SZ000001 未更新到 d1)
    fetcher_all_fail = MagicMock()
    fetcher_all_fail.get_latest_market_dates.return_value = (d1, d1, True)
    fetcher_all_fail.fetch_quotes_last_close.return_value = {"SZ000001": 10.0}
    fetcher_all_fail.fetch_daily_bars.side_effect = RuntimeError("total_down")
    fetcher_all_fail.fetch_minute_bars.return_value = []
    res_fail = DailyUpdater(db_path=db_path, fetcher=fetcher_all_fail, max_workers=2).run_update(allow_intraday=False)
    assert res_fail["status"] == "FAILED"
    assert res_fail["failed_symbols"] == 1


def test_cleanup_old_logs_and_sync_helpers(tmp_path):
    """验证日志自动轮转及标的字典分类/简称清洗辅助函数。"""
    from scripts.run_daily_update import cleanup_old_logs
    from scripts.sync_security_info import classify_a_share, normalize_stock_name

    old_date = (datetime.date.today() - datetime.timedelta(days=45)).strftime("%Y%m%d")
    new_date = datetime.date.today().strftime("%Y%m%d")
    old_file = tmp_path / f"update_{old_date}.log"
    new_file = tmp_path / f"update_{new_date}.log"
    other_file = tmp_path / "keep_me.log"
    old_file.write_text("old", encoding="utf-8")
    new_file.write_text("new", encoding="utf-8")
    other_file.write_text("other", encoding="utf-8")

    removed = cleanup_old_logs(str(tmp_path), keep_days=30)
    assert removed == 1
    assert not old_file.exists()
    assert new_file.exists()
    assert other_file.exists()

    assert classify_a_share(1, "600000") == ("SH600000", "SSE", "MAIN")
    assert classify_a_share(1, "688001") == ("SH688001", "SSE", "STAR")
    assert classify_a_share(0, "302132") == ("SZ302132", "SZSE", "CHINEXT")
    assert classify_a_share(0, "000001") == ("SZ000001", "SZSE", "MAIN")
    assert classify_a_share(0, "399001") is None
    assert classify_a_share(1, "880301") is None
    assert normalize_stock_name("XD上港集") == "上港集"
    assert normalize_stock_name("*ST联创") == "*ST联创"


def test_tdx_protocol_2026_patch_packets():
    """验证 2026-09 通达信新协议补丁正确更新 SetupCmd3 与 K 线版本标识 0x01007B18。"""
    import struct
    from pytdx.parser import get_index_bars, get_security_bars, setup_commands
    from src.fetcher import TDX_PROTOCOL_2026_SETUP3_HEX, TDX_PROTOCOL_2026_VERSION_FLAG, apply_tdx_protocol_2026_patch

    apply_tdx_protocol_2026_patch()

    s3 = setup_commands.SetupCmd3(None)
    s3.setup()
    assert bytes(s3.send_pkg) == bytes.fromhex(TDX_PROTOCOL_2026_SETUP3_HEX)
    assert len(s3.send_pkg) == 42

    for cls in (get_security_bars.GetSecurityBarsCmd, get_index_bars.GetIndexBarsCmd):
        cmd = cls(None)
        cmd.setParams(4, 0, "000001", 0, 5)
        unpacked = struct.unpack("<HIHHHH6sHHHHIIH", cmd.send_pkg)
        assert unpacked[0] == 0x10C
        assert unpacked[1] == TDX_PROTOCOL_2026_VERSION_FLAG
        assert unpacked[5] == 0
        assert unpacked[6] == b"000001"
        assert unpacked[7] == 4
        assert unpacked[10] == 5


