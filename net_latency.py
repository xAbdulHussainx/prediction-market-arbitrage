"""
How fast is this computer's connection to the two exchanges?  (No keys, no orders, nothing is placed.)

    python net_latency.py                 # Kalshi + Polymarket US, 40 samples each
    python net_latency.py --n 100

For each exchange it measures, with fresh connections:
  * DNS lookup
  * TCP connect time  - this is the network round trip (the cleanest number to compare two places)
  * TLS handshake     - extra time to set up the encrypted connection
and, on ONE kept-alive connection (how the trading code talks), the time for a small public request.
It also prints the IP address each name resolves to.

Run it on your laptop, then on a cloud server, and compare the TCP connect numbers:
  under ~3 ms  : you are in (or right next to) the same data centre
  5 - 20 ms    : same region / nearby
  30 - 60 ms   : like a home connection to Virginia
"""

import argparse
import socket
import ssl
import statistics
import time
from urllib.parse import urlparse

import requests

TARGETS = {
    "Kalshi API": "https://external-api.kalshi.com/trade-api/v2/markets?limit=1",
    "Polymarket US API": "https://api.polymarket.us/",
    "Polymarket US data": "https://gateway.polymarket.us/v1/markets?limit=1",
}


def _stats(xs):
    if not xs:
        return None
    s = sorted(xs)
    return {"n": len(s), "min": s[0], "median": statistics.median(s), "p90": s[min(len(s) - 1, int(round(0.9 * (len(s) - 1))))], "max": s[-1]}


def measure(url, n=40, verify=True, timeout=5.0, pause=0.05):
    u = urlparse(url)
    host = u.hostname
    port = u.port or (443 if u.scheme == "https" else 80)
    out = {"url": url, "host": host, "ip": None, "dns": [], "tcp": [], "tls": [], "http": [], "http_status": None, "errors": 0}
    ctx = None
    if u.scheme == "https":
        ctx = ssl.create_default_context() if verify else ssl._create_unverified_context()
    for _ in range(n):
        try:
            t0 = time.perf_counter()
            infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
            t1 = time.perf_counter()
            addr = infos[0][4]
            out["ip"] = addr[0]
            s = socket.socket(infos[0][0], socket.SOCK_STREAM)
            s.settimeout(timeout)
            t2 = time.perf_counter()
            s.connect(addr)
            t3 = time.perf_counter()
            out["dns"].append((t1 - t0) * 1000)
            out["tcp"].append((t3 - t2) * 1000)
            if ctx is not None:
                w = ctx.wrap_socket(s, server_hostname=host)
                t4 = time.perf_counter()
                out["tls"].append((t4 - t3) * 1000)
                w.close()
            else:
                s.close()
        except Exception:  # noqa: BLE001
            out["errors"] += 1
        time.sleep(pause)
    sess = requests.Session()
    sess.verify = verify
    for i in range(n + 1):
        try:
            t0 = time.perf_counter()
            r = sess.get(url, timeout=timeout, verify=verify)
            dt = (time.perf_counter() - t0) * 1000
            out["http_status"] = r.status_code
            if i > 0:                                  # the first request also pays for the connection setup
                out["http"].append(dt)
        except Exception:  # noqa: BLE001
            out["errors"] += 1
        time.sleep(pause)
    try:
        out["rdns"] = socket.gethostbyaddr(out["ip"])[0] if out["ip"] else None
    except Exception:  # noqa: BLE001
        out["rdns"] = None
    return out


def verdict(tcp_median):
    if tcp_median is None:
        return "could not connect"
    if tcp_median < 3:
        return "same data centre / right next door"
    if tcp_median < 20:
        return "same region / nearby"
    if tcp_median < 35:
        return "same part of the country"
    return "far - like a home connection"


def report(results):
    lines = []
    for name, r in results.items():
        t = _stats(r["tcp"])
        lines.append(f"\n{name}  ({r['host']} -> {r['ip']}{' = ' + r['rdns'] if r.get('rdns') else ''})")
        for label, key in (("DNS lookup", "dns"), ("TCP connect (network round trip)", "tcp"), ("TLS handshake (extra)", "tls"), ("small request on a kept connection", "http")):
            s = _stats(r[key])
            if s:
                lines.append(f"  {label:<36} median {s['median']:7.1f} ms | 90th {s['p90']:7.1f} | best {s['min']:7.1f} | worst {s['max']:7.1f}  (n={s['n']})")
        lines.append(f"  -> {verdict(t['median'] if t else None)}" + (f"   [{r['errors']} errors]" if r["errors"] else ""))
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="Measure the network speed to the exchanges (no keys, no orders)")
    ap.add_argument("--n", type=int, default=40)
    ap.add_argument("--url", action="append", help="add or replace targets: NAME=URL (repeatable)")
    a = ap.parse_args()
    targets = dict(TARGETS)
    if a.url:
        targets = {}
        for item in a.url:
            k, _, v = item.partition("=")
            targets[k] = v
    print(f"Measuring {len(targets)} target(s), {a.n} samples each (about {int(len(targets) * a.n * 0.2)} seconds)...")
    res = {name: measure(url, a.n) for name, url in targets.items()}
    print(report(res))
    print("\nRun this on another machine (for example a cloud server) and compare the TCP connect lines.")


if __name__ == "__main__":
    main()
