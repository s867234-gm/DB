# -*- coding: utf-8 -*-
r"""
scripts/probe_tdx_servers.py —— 通达信主站全量 6 项探活与热配置生成工具

用法:
    python scripts/probe_tdx_servers.py                                    # 探测内置与第三方库候选节点
    python scripts/probe_tdx_servers.py --cfg D:\TDX\new_tdx64\connect.cfg # 额外解析本地通达信 connect.cfg
    python scripts/probe_tdx_servers.py --add 1.2.3.4:7709                 # 额外添加自定义 IP:PORT
    python scripts/probe_tdx_servers.py --write                            # 将验证通过的节点写入 config/tdx_servers.json
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime
import json
import math
import os
import re
import sys
import time
from typing import Dict, List, Optional, Tuple

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from pytdx.hq import TdxHq_API

from src.fetcher import BACKUP_SERVERS, DEFAULT_SERVERS_CONFIG_PATH, load_external_servers


def parse_connect_cfg(cfg_path: str) -> List[Tuple[str, int, str]]:
    """从通达信客户端 connect.cfg 中提取 [HQHOST] 节点清单。"""
    if not cfg_path or not os.path.exists(cfg_path):
        return []
    text = ""
    for enc in ("gbk", "utf-8", "latin-1"):
        try:
            with open(cfg_path, "r", encoding=enc) as f:
                text = f.read()
            break
        except UnicodeDecodeError:
            continue
    if not text:
        return []

    in_hq = False
    names: Dict[str, str] = {}
    ips: Dict[str, str] = {}
    ports: Dict[str, int] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            in_hq = line.upper() == "[HQHOST]"
            continue
        if not in_hq or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip()
        m_name = re.match(r"^HostName(\d+)$", k, re.IGNORECASE)
        m_ip = re.match(r"^IPAddress(\d+)$", k, re.IGNORECASE)
        m_port = re.match(r"^Port(\d+)$", k, re.IGNORECASE)
        if m_name:
            names[m_name.group(1)] = v
        elif m_ip:
            ips[m_ip.group(1)] = v
        elif m_port:
            try:
                ports[m_port.group(1)] = int(v)
            except ValueError:
                pass

    out: List[Tuple[str, int, str]] = []
    for idx, ip in ips.items():
        port = ports.get(idx, 7709)
        if port in (7709, 7719) and re.match(r"^\d+\.\d+\.\d+\.\d+$", ip):
            out.append((ip, port, names.get(idx) or f"TDX-{ip}"))
    return out


def collect_candidates(
    cfg_paths: Optional[List[str]] = None,
    extra_addrs: Optional[List[str]] = None,
) -> List[Tuple[str, int, str]]:
    """汇总去重候选主站清单：外部热配置 + 内置池 + connect.cfg + pytdx/mootdx 内置列表 + 手动追加。"""
    candidates: List[Tuple[str, int, str]] = []
    seen = set()

    def _add(ip: str, port: int, name: str):
        key = (ip.strip(), int(port))
        if key[0] and key[1] in (7709, 7719) and key not in seen:
            seen.add(key)
            candidates.append((key[0], key[1], name.strip() or f"TDX-{key[0]}"))

    for srv in load_external_servers():
        _add(srv[0], srv[1], srv[2])

    for srv in BACKUP_SERVERS:
        _add(srv[0], srv[1], srv[2])

    for addr in extra_addrs or []:
        addr = addr.strip()
        if not addr:
            continue
        if ":" in addr:
            ip, p_str = addr.split(":", 1)
            try:
                _add(ip, int(p_str), f"手动-{ip}")
            except ValueError:
                pass
        else:
            _add(addr, 7709, f"手动-{addr}")

    for cfg in cfg_paths or []:
        for ip, port, name in parse_connect_cfg(cfg):
            _add(ip, port, name)

    try:
        from pytdx.config.hosts import hq_hosts

        for name, ip, port in hq_hosts:
            _add(ip, int(port), str(name))
    except Exception:
        pass

    try:
        import mootdx.consts as mc

        for name, ip, port in getattr(mc, "HQ_HOSTS", []):
            _add(ip, int(port), str(name))
    except Exception:
        pass

    return candidates


def probe_server(server: Tuple[str, int, str], timeout: float = 1.5) -> Dict:
    """执行 6 项生产接口全检（日线/双市场15m/除权/财务/快照/880行业指数）。"""
    ip, port, name = server
    api = TdxHq_API(heartbeat=False)
    t0 = time.perf_counter()
    try:
        if not api.connect(ip, port, time_out=timeout):
            return {"server": server, "ok": False, "latency_ms": 9999.0, "reason": "connect_fail"}
        sock = getattr(api, "client", None)
        if sock is not None and hasattr(sock, "settimeout"):
            sock.settimeout(timeout)

        t_k = time.perf_counter()
        d = api.get_security_bars(4, 0, "000001", 0, 1)
        if not d:
            return {"server": server, "ok": False, "latency_ms": 9999.0, "reason": "daily_empty"}
        m_sz = api.get_security_bars(1, 0, "000001", 0, 1)
        m_sh = api.get_security_bars(1, 1, "600519", 0, 1)
        kline_ms = round((time.perf_counter() - t_k) * 1000.0, 1)
        if not m_sz or not m_sh:
            return {"server": server, "ok": False, "latency_ms": kline_ms, "reason": "min15_empty"}

        xd = api.get_xdxr_info(0, "000001")
        if xd is None:
            return {"server": server, "ok": False, "latency_ms": kline_ms, "reason": "xdxr_none"}

        fin = api.get_finance_info(0, "000001")
        try:
            ltgb = float(fin.get("liutongguben") or 0) if isinstance(fin, dict) else 0.0
        except (TypeError, ValueError):
            ltgb = 0.0
        if not math.isfinite(ltgb) or ltgb <= 0:
            return {"server": server, "ok": False, "latency_ms": kline_ms, "reason": "finance_invalid"}

        quotes = api.get_security_quotes([(0, "000001")])
        if not quotes:
            return {"server": server, "ok": False, "latency_ms": kline_ms, "reason": "quotes_empty"}

        idx = api.get_index_bars(4, 1, "880301", 0, 1)
        if not idx:
            return {"server": server, "ok": False, "latency_ms": kline_ms, "reason": "tdx_idx_empty"}

        return {"server": server, "ok": True, "latency_ms": kline_ms, "reason": "ok"}
    except Exception as e:
        return {
            "server": server,
            "ok": False,
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 1),
            "reason": f"error:{type(e).__name__}",
        }
    finally:
        try:
            api.disconnect()
        except Exception:
            pass


def select_diverse_servers(
    healthy: List[Dict], max_save: int = 28, max_per_subnet: int = 2
) -> List[Dict]:
    """按延时升序与 /24 网段多样性精选至多 max_save 台优质节点，兼顾高可用与 0.3s 级快速预检。"""
    if max_save <= 0 or len(healthy) <= max_save:
        return list(healthy)
    selected: List[Dict] = []
    seen = set()
    subnet_cnt: Dict[str, int] = {}

    def _sub24(ip: str) -> str:
        parts = ip.split(".")
        return ".".join(parts[:3]) if len(parts) == 4 else ip

    for r in healthy:
        if len(selected) >= max_save:
            break
        sub = _sub24(r["server"][0])
        if max_per_subnet <= 0 or subnet_cnt.get(sub, 0) < max_per_subnet:
            selected.append(r)
            seen.add(r["server"])
            subnet_cnt[sub] = subnet_cnt.get(sub, 0) + 1

    if len(selected) < max_save:
        for r in healthy:
            if len(selected) >= max_save:
                break
            if r["server"] not in seen:
                selected.append(r)
                seen.add(r["server"])
    return selected


def main():
    parser = argparse.ArgumentParser(description="通达信主站 6 项全量探活与热配置生成工具")
    parser.add_argument("--cfg", action="append", default=[], help="通达信客户端 connect.cfg 路径（可多次传入）")
    parser.add_argument("--add", action="append", default=[], help="额外探测的 ip:port（可多次传入）")
    parser.add_argument("--timeout", type=float, default=1.5, help="单节点超时时间秒 (默认 1.5)")
    parser.add_argument("--workers", type=int, default=32, help="并发探活线程数 (默认 32)")
    parser.add_argument("--max-save", type=int, default=48, help="写入配置的最大优选节点数 (默认 48，0 表示不限制)")
    parser.add_argument("--max-per-subnet", type=int, default=2, help="同 /24 子网优先保留上限 (默认 2)")
    parser.add_argument("--write", action="store_true", help="将通过校验的节点写入 config/tdx_servers.json")
    parser.add_argument("--output", type=str, default=DEFAULT_SERVERS_CONFIG_PATH, help="输出 JSON 路径")
    args = parser.parse_args()

    candidates = collect_candidates(cfg_paths=args.cfg, extra_addrs=args.add)
    print(f"开始探测 {len(candidates)} 台通达信候选主站 (6 项完整接口校验)...")

    results = []
    with ThreadPoolExecutor(max_workers=min(args.workers, max(1, len(candidates)))) as ex:
        futs = [ex.submit(probe_server, srv, args.timeout) for srv in candidates]
        for fut in as_completed(futs):
            results.append(fut.result())

    healthy = sorted([r for r in results if r["ok"]], key=lambda x: x["latency_ms"])
    chosen = select_diverse_servers(
        healthy, max_save=args.max_save, max_per_subnet=args.max_per_subnet
    )
    print(f"探测完成: 总通过 {len(healthy)} / {len(candidates)} 台 | 跨网段精选 {len(chosen)} 台")
    for r in chosen:
        ip, port, name = r["server"]
        print(f"  [OK] {r['latency_ms']:6.1f}ms  {ip:16s}:{port}  {name}")

    if args.write:
        if not chosen:
            print("[警告] 无可用节点通过校验，未覆盖配置文件。")
            sys.exit(1)
        payload = {
            "updated_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "total_healthy_found": len(healthy),
            "servers": [
                {
                    "host": r["server"][0],
                    "port": r["server"][1],
                    "name": r["server"][2],
                    "latency_ms": r["latency_ms"],
                }
                for r in chosen
            ],
        }
        os.makedirs(os.path.dirname(args.output), exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        print(f"已写入 {len(chosen)} 台精选节点至: {args.output}")


if __name__ == "__main__":
    main()
