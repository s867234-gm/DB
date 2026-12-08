# -*- coding: utf-8 -*-
"""
tests/test_speed_opt.py —— 盘后更新提速方案 B 专项单元测试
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
    DAILY_SNAPSHOT_COLUMNS,
    MINUTE_SNAPSHOT_COLUMNS,
    MultiCycleKDJEngine,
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
        con.register("tmp_s", states_to_df(list(st.values())))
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
