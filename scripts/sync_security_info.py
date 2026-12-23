# -*- coding: utf-8 -*-
"""
scripts/sync_security_info.py —— 按需标的字典同步与维护工具

功能（不侵入日常增量主链路，按需人工或月度执行）:
1. 从通达信获取沪深全部在市 A 股代码表（严格排除北交所/基金/债券/指数）。
2. 自动同步股票简称变更（如新戴帽 ST/*ST、摘帽、修复异常简称，自动清洗临时 XD/XR/DR 前缀）。
3. 检测并纳入新上市沪深 A 股（同时初始化 incremental_state 12 周期锚点，后续增量更新自动补齐行情）。
4. 审计库内在市但已从通达信摘牌的标的；支持 --auto-mark-absent 自动回填长期摘牌股的 delist_date，
   或 --mark-delisted SYMBOL=YYYY-MM-DD 显式指定退市日，消除每日无效轮询。

用法:
    python scripts/sync_security_info.py                                  # 默认 --dry-run 仅预览差异
    python scripts/sync_security_info.py --apply                          # 应用更名与新股入库
    python scripts/sync_security_info.py --apply --auto-mark-absent       # 同时回填长期摘牌股 delist_date
"""

import argparse
import datetime
import os
import re
import sys
from typing import Dict, List, Optional, Tuple

import duckdb
import pandas as pd

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.fetcher import TdxConnectionPool, get_cn_now
from src.kdj_engine import DAILY_PERIOD_NAMES, MINUTE_PERIOD_NAMES, PeriodState, states_to_df
from src.lock import SingleInstanceLock
from src.schema import DEFAULT_DB_PATH

SH_STOCK_PREFIXES = ("600", "601", "603", "605", "688", "689")
SZ_STOCK_PREFIXES = ("000", "001", "002", "003", "300", "301", "302")


def classify_a_share(market: int, code: str) -> Optional[Tuple[str, str, str]]:
    """判定是否为标准沪深 A 股并返回 (symbol, exchange, board)；非沪深 A 股返回 None。"""
    c = str(code or "").strip()
    if len(c) != 6 or not c.isdigit():
        return None
    if market == 1 and c.startswith(SH_STOCK_PREFIXES):
        board = "STAR" if c.startswith(("688", "689")) else "MAIN"
        return f"SH{c}", "SSE", board
    if market == 0 and c.startswith(SZ_STOCK_PREFIXES):
        board = "CHINEXT" if c.startswith(("300", "301", "302")) else "MAIN"
        return f"SZ{c}", "SZSE", board
    return None


def normalize_stock_name(raw_name: str) -> str:
    """清洗通达信除权日临时前缀 (XD/XR/DR)，保留 ST/*ST/N/C 等有效标识。"""
    name = str(raw_name or "").strip().replace("\x00", "")
    # 仅剥离前导 XD / XR / DR 除权除息临时前缀
    cleaned = re.sub(r"^(?:XD|XR|DR)", "", name)
    return cleaned.strip() or name


def fetch_tdx_stock_catalog() -> Dict[str, Dict]:
    """从通达信高可用节点池拉取当前沪深全部在市 A 股清单。"""
    pool = TdxConnectionPool.get_instance()
    pool.probe_and_filter_servers()
    api = pool.get_client()

    catalog: Dict[str, Dict] = {}
    for market in (1, 0):
        cnt = api.get_security_count(market)
        if not cnt or cnt <= 0:
            raise RuntimeError(f"无法获取通达信市场 {market} 证券总数")
        for start in range(0, cnt, 1000):
            rows = api.get_security_list(market, start) or []
            for r in rows:
                code = str(r.get("code") or "").strip()
                cls = classify_a_share(market, code)
                if cls is None:
                    continue
                symbol, exchange, board = cls
                catalog[symbol] = {
                    "symbol": symbol,
                    "code": code,
                    "name": normalize_stock_name(r.get("name") or ""),
                    "sec_type": "STOCK",
                    "exchange": exchange,
                    "board": board,
                }
    pool.disconnect_thread()
    return catalog


def sync_security_info(
    db_path: str = DEFAULT_DB_PATH,
    apply: bool = False,
    auto_mark_absent: bool = False,
    absent_grace_days: int = 30,
    explicit_delisted: Optional[Dict[str, datetime.date]] = None,
) -> Dict:
    """执行标的字典差异分析与可选落库同步。"""
    catalog = fetch_tdx_stock_catalog()
    today = get_cn_now().date()
    explicit_delisted = explicit_delisted or {}

    con_ro = duckdb.connect(db_path, read_only=True)
    try:
        db_stocks = con_ro.execute("""
            SELECT s.symbol, s.code, s.name, s.delist_date, m.last_d
            FROM security_info s
            LEFT JOIN (
                SELECT symbol, MAX(trade_date) AS last_d
                FROM daily_snapshot
                GROUP BY symbol
            ) m ON s.symbol = m.symbol
            WHERE s.sec_type = 'STOCK'
        """).fetchall()
    finally:
        con_ro.close()

    db_map = {
        r[0]: {"code": r[1], "name": r[2], "delist_date": r[3], "last_d": r[4]}
        for r in db_stocks
    }

    # 1. 新上市沪深 A 股
    new_symbols = sorted(set(catalog.keys()) - set(db_map.keys()))
    new_records = [catalog[s] for s in new_symbols]

    # 2. 简称变更（含修复异常简称、新戴帽 ST/*ST、摘帽、清除历史 XD 前缀）
    renamed_records: List[Tuple[str, str, str]] = []
    for sym in sorted(set(catalog.keys()) & set(db_map.keys())):
        old_name = (db_map[sym]["name"] or "").strip()
        new_name = catalog[sym]["name"]
        if new_name and old_name != new_name:
            renamed_records.append((sym, old_name, new_name))

    # 3. 退市/摘牌审计（库内 delist_date IS NULL 但 TDX 列表中已不存在）
    absent_records: List[Tuple[str, str, Optional[datetime.date]]] = []
    delist_updates: Dict[str, datetime.date] = dict(explicit_delisted)
    for sym, info in sorted(db_map.items()):
        if info["delist_date"] is not None:
            continue
        if sym not in catalog:
            last_d = info["last_d"]
            absent_records.append((sym, info["name"] or "", last_d))
            if auto_mark_absent and sym not in delist_updates:
                if last_d is not None and (today - last_d).days >= absent_grace_days:
                    delist_updates[sym] = last_d

    print("=" * 70)
    print(f"标的字典同步核验 | 模式: {'APPLY 落库' if apply else 'DRY-RUN 仅预览'}")
    print(f"  TDX 在市沪深 A 股: {len(catalog):,} 只 | DB 当前 STOCK: {len(db_map):,} 只")
    print(f"  1) 新上市待纳入: {len(new_records)} 只")
    for r in new_records[:20]:
        print(f"     + {r['symbol']} ({r['name']}, {r['exchange']}/{r['board']})")
    print(f"  2) 证券简称待更新: {len(renamed_records)} 只")
    for sym, old_n, new_n in renamed_records[:20]:
        print(f"     ~ {sym}: {old_n!r} -> {new_n!r}")
    if len(renamed_records) > 20:
        print(f"     ... 其余 {len(renamed_records) - 20} 只略")
    print(f"  3) 库内在市但 TDX 已摘牌: {len(absent_records)} 只")
    for sym, old_n, last_d in absent_records:
        mark_tag = f" [将标记 delist_date={delist_updates[sym]}]" if sym in delist_updates else ""
        print(f"     ! {sym} ({old_n}) 最后日线={last_d}{mark_tag}")
    print("=" * 70)

    if not apply:
        return {
            "applied": False,
            "new_count": len(new_records),
            "renamed_count": len(renamed_records),
            "absent_count": len(absent_records),
            "delist_marked": len(delist_updates),
        }

    cn_now = get_cn_now()
    con = duckdb.connect(db_path)
    try:
        con.execute("BEGIN TRANSACTION;")

        if new_records:
            df_new = pd.DataFrame(
                [
                    {
                        "symbol": r["symbol"],
                        "code": r["code"],
                        "name": r["name"],
                        "sec_type": "STOCK",
                        "exchange": r["exchange"],
                        "board": r["board"],
                        "list_date": None,
                        "delist_date": None,
                        "latest_adj_factor": 1.0,
                        "liutongguben": None,
                        "updated_at": cn_now,
                    }
                    for r in new_records
                ]
            )
            con.register("tmp_new_sec", df_new)
            con.execute("INSERT OR IGNORE INTO security_info BY NAME SELECT * FROM tmp_new_sec")
            con.unregister("tmp_new_sec")

            init_states: List[PeriodState] = []
            for r in new_records:
                for p in DAILY_PERIOD_NAMES + MINUTE_PERIOD_NAMES:
                    init_states.append(PeriodState.initial(r["symbol"], p))
            df_st = states_to_df(init_states, updated_at=cn_now)
            con.register("tmp_new_st", df_st)
            con.execute("INSERT OR IGNORE INTO incremental_state BY NAME SELECT * FROM tmp_new_st")
            con.unregister("tmp_new_st")

        if renamed_records:
            df_ren = pd.DataFrame(
                [{"symbol": sym, "name": new_n} for sym, _, new_n in renamed_records]
            )
            con.register("tmp_ren", df_ren)
            con.execute(
                """
                UPDATE security_info s
                SET name = u.name, updated_at = ?
                FROM tmp_ren u
                WHERE s.symbol = u.symbol
                """,
                [cn_now],
            )
            con.unregister("tmp_ren")

        if delist_updates:
            df_del = pd.DataFrame(
                [{"symbol": sym, "delist_date": dd} for sym, dd in delist_updates.items()]
            )
            con.register("tmp_del", df_del)
            con.execute(
                """
                UPDATE security_info s
                SET delist_date = u.delist_date, updated_at = ?
                FROM tmp_del u
                WHERE s.symbol = u.symbol
                """,
                [cn_now],
            )
            con.unregister("tmp_del")

        con.execute("COMMIT;")
        con.execute("CHECKPOINT;")
        print(
            f"[成功] 标的字典同步已提交: 新增 {len(new_records)} 只, 更名 {len(renamed_records)} 只, 标记退市 {len(delist_updates)} 只"
        )
    except Exception:
        try:
            con.execute("ROLLBACK;")
        except Exception:
            pass
        raise
    finally:
        con.close()

    return {
        "applied": True,
        "new_count": len(new_records),
        "renamed_count": len(renamed_records),
        "absent_count": len(absent_records),
        "delist_marked": len(delist_updates),
    }


def main():
    parser = argparse.ArgumentParser(description="A_DB 标的字典按需同步工具")
    parser.add_argument("--db-path", type=str, default=DEFAULT_DB_PATH, help="DuckDB 文件路径")
    parser.add_argument("--apply", action="store_true", help="实际写入数据库（默认仅预览差异）")
    parser.add_argument(
        "--auto-mark-absent",
        action="store_true",
        help="将 TDX 已摘牌且超过 30 天无日线行情的标的自动回填 delist_date=最后交易日",
    )
    parser.add_argument("--absent-grace-days", type=int, default=30, help="摘牌宽限自然日数 (默认 30)")
    parser.add_argument(
        "--mark-delisted",
        action="append",
        default=[],
        help="手动标记退市，格式 SYMBOL=YYYY-MM-DD（可多次传入）",
    )
    args = parser.parse_args()

    explicit_delisted: Dict[str, datetime.date] = {}
    for item in args.mark_delisted:
        if "=" not in item:
            raise ValueError(f"无效的 --mark-delisted 参数: {item}，应为 SYMBOL=YYYY-MM-DD")
        sym, d_str = item.split("=", 1)
        explicit_delisted[sym.strip().upper()] = datetime.date.fromisoformat(d_str.strip())

    if args.apply:
        lock_file = os.path.join(PROJECT_ROOT, "logs", "update.lock")
        lock = SingleInstanceLock(lock_file)
        if not lock.acquire():
            print("[警告] 检测到已有更新进程正在运行，请稍后再执行标的字典同步。")
            sys.exit(1)
        try:
            sync_security_info(
                db_path=args.db_path,
                apply=True,
                auto_mark_absent=args.auto_mark_absent,
                absent_grace_days=args.absent_grace_days,
                explicit_delisted=explicit_delisted,
            )
        finally:
            lock.release()
    else:
        sync_security_info(
            db_path=args.db_path,
            apply=False,
            auto_mark_absent=args.auto_mark_absent,
            absent_grace_days=args.absent_grace_days,
            explicit_delisted=explicit_delisted,
        )


if __name__ == "__main__":
    main()
