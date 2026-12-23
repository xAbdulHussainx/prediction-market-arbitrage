
import asyncio
import logging
import os
import shutil
import signal
import sys
import time
from dataclasses import replace
from datetime import datetime

from dotenv import load_dotenv

import config
import crypto_markets
import crypto_markets_us
import kalshi_feed
import live_exec
import live_trader
import polymarket_feed
import polymarket_us_feed
from paper import PaperConfig, PaperTrader
from price_cache import PriceCache
from recorder import TickRecorder
from signals import MoveDetector, canonical_labels, valid_mid

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("main")

MIN_FREE_GB = 0.5          # stop recording below this much free disk
WARN_FREE_GB = 2.0         # warn at startup below this

MOVE_ALERTS = os.getenv("MOVE_ALERTS", "1") != "0"
PAPER_ON = os.getenv("PAPER_TRADING", "1") != "0"
LIVE = "--live" in sys.argv                       # REAL ORDERS (needs --crypto-us and --i-understand-real-money)
REAL_MONEY_OK = "--i-understand-real-money" in sys.argv
DRY_RUN_LIVE = "--dry-run-live" in sys.argv        # build (but never send) the real orders for each paper signal
CRYPTO_US = "--crypto-us" in sys.argv or os.getenv("CRYPTO_VENUE", "").lower() == "us"   # Polymarket US instead of the global site
CRYPTO = "--crypto" in sys.argv or os.getenv("CRYPTO", "0") == "1" or CRYPTO_US
CRYPTO_ASSETS = tuple(a.strip() for a in os.getenv("CRYPTO_ASSETS", "btc,eth,sol,xrp").split(",") if a.strip())
CRYPTO_HORIZONS = tuple(h.strip() for h in os.getenv("CRYPTO_HORIZONS", "15m,1h,1d").split(",") if h.strip())
ROLL_EVERY_S = 20          # how often crypto mode looks for newly opened windows

NAMES = {"kalshi": "Kalshi", "kalshi_book": "Kalshi order book", "polymarket": "Polymarket"}
DETECT_PLATFORMS = ("kalshi_book", "polymarket")   # the REAL-TIME Kalshi book drives the alerts (not the delayed ticker)
SHORT = {"kalshi_book": "Kalshi", "polymarket": "Polymarket"}


class _Shutdown(Exception):
    """Raised by the Ctrl+C watcher once every trade in flight has finished."""


def meta_for(e):
    """What the paper trader needs to know about one market-map entry."""
    return {"sport": e.get("sport", "tennis"), "poly_delay_s": e.get("poly_delay_s"),
            "fee_kind": e.get("fee_kind", "flat"), "close_ts": e.get("close_ts"),
            "k_id": e.get("k_id", ""), "p_id": e.get("p_id", ""), "p_slug": e.get("polymarket_slug", "")}


def build_move_logger(price_cache):
    """Alert on a 5+ point move, using Kalshi's REAL-TIME order book, and say whether
    the other platform has already caught up (no gap) or still shows the old price (GAP)."""
    def log_move(ev):
        other = "polymarket" if ev["platform"] == "kalshi_book" else "kalshi_book"
        q = price_cache.peek(ev["label"], other)
        other_mid = valid_mid(q["bid"], q["ask"]) if q else None
        if other_mid is None:
            other_txt = f"{SHORT[other]}: no usable price"
        else:
            gap = abs(other_mid - ev["to"])
            verdict = "no gap" if gap < 0.015 else f"GAP {gap * 100:.1f} pts"
            other_txt = (f"{SHORT[other]} at {other_mid:.3f} "
                         f"(changed {ev['ts'] - q['ts']:.1f}s ago) -> {verdict}")
        log.info("MOVE [%s] %s %.3f -> %.3f (%+.1f pts in %.0fs) | %s",
                 ev["label"], SHORT[ev["platform"]], ev["from"], ev["to"],
                 ev["move"] * 100, ev["secs"], other_txt)
    return log_move


async def report_progress(recorder, price_cache, paper=None, first_check_s=45, every_s=60):
    """Once a minute: show what's flowing, and shout if a feed has gone quiet
    or the disk is filling up."""
    prev = dict(price_cache.msg_counts)
    quiet = {p: 0 for p in prev}
    await asyncio.sleep(first_check_s)
    while True:
        cur = dict(price_cache.msg_counts)
        free_gb = shutil.disk_usage(recorder.directory).free / 1e9
        h = price_cache.health
        log.info("data msgs: kalshi=%d kalshi_book=%d polymarket=%d | rows=%d trades=%d | disk free %.1f GB",
                 cur["kalshi"], cur["kalshi_book"], cur["polymarket"],
                 recorder.rows, recorder.trade_rows, free_gb)
        log.info("self-checks: polymarket book mismatches %d/%d | kalshi book vs ticker mismatches %d/%d | "
                 "kalshi seq gaps %d",
                 h["poly_book_mismatch"], h["poly_book_checks"],
                 h["kalshi_book_mismatch"], h["kalshi_book_checks"], h["kalshi_seq_gaps"])

        if paper is not None:
            s = paper.summary()
            log.info("PAPER: signals=%d both-legs=%d one-leg=%d no-fill=%d open=%d | NET P&L $%.2f (fees $%.2f)",
                     s["signals"], s["paired"] + s["partial"], s["one_leg"], s["no_fill"], s["open"],
                     s["pnl"], s["fees"])

        for p in cur:
            quiet[p] = quiet[p] + 1 if cur[p] == prev[p] else 0
            if cur[p] == 0:
                log.error("NO DATA EVER RECEIVED from %s - check credentials / "
                          "connection (see the lines above)", NAMES[p])
            elif quiet[p] >= 3:
                log.warning("%s has sent nothing for ~%d min - quiet market or stalled feed",
                            NAMES[p], quiet[p])

        if free_gb < MIN_FREE_GB and not recorder.disabled:
            recorder.disabled = True
            log.error("Disk almost full (%.2f GB free) - RECORDING STOPPED to protect "
                      "your computer. Free up space and restart.", free_gb)

        prev = cur
        await asyncio.sleep(every_s)


async def main():
    if LIVE:
        if not CRYPTO_US:
            log.error("--live needs --crypto-us")
            return
        if DRY_RUN_LIVE:
            log.error("choose either --dry-run-live or --live, not both")
            return
        if not REAL_MONEY_OK:
            log.error("--live places REAL orders with REAL money. Add --i-understand-real-money to confirm you want that.")
            return
    crypto_cache = {}

    def discover_sync(t):
        if CRYPTO_US:
            return crypto_markets_us.discover(t, CRYPTO_ASSETS, crypto_cache)
        return crypto_markets.discover(t, CRYPTO_ASSETS, CRYPTO_HORIZONS, crypto_cache)

    if CRYPTO_US:
        polymarket_us_feed.load_credentials()            # stop right away, with a clear message, if the key is missing
        NAMES["polymarket"] = "Polymarket US"
    if CRYPTO:
        market_map, notes = await asyncio.to_thread(discover_sync, time.time())
        for n in notes:
            log.info("crypto: %s", n)
        log.info("CRYPTO MODE (%s): %d window(s) paired right now; new ones are added as they open",
                 "Polymarket US" if CRYPTO_US else "global Polymarket", len(market_map))
    else:
        market_map = config.MARKET_MAP
        if any(e["kalshi_ticker"].startswith("REPLACE") for e in market_map):
            log.error("config.MARKET_MAP still has placeholder values - run "
                      "discover_tennis.py first.")
            return

    file_prefix = "us_" if CRYPTO_US else ""
    recorder = TickRecorder(prefix=file_prefix)
    free_gb = shutil.disk_usage(recorder.directory).free / 1e9
    if free_gb < WARN_FREE_GB:
        log.warning("Only %.1f GB of disk free - a long run may not fit.", free_gb)

    labels = [m["label"] for m in market_map]
    watched = canonical_labels(labels)
    log.info("watching %d entries (%d matches); recording to %s and %s",
             len(labels), len(watched), recorder.path, recorder.trades_path)

    detector = MoveDetector()
    price_cache = None

    paper = None
    if PAPER_ON:
        meta = {e["label"]: meta_for(e) for e in market_map}
        cfg = PaperConfig(mode=os.getenv("PAPER_MODE", "poly_first"),
                          poly_fee_rate=float(os.getenv("PAPER_POLY_FEE", "0.0695")),
                          poly_crypto_fee_rate=float(os.getenv("PAPER_CRYPTO_FEE", "0.0695")),
                          max_contracts=int(os.getenv("PAPER_MAX_CONTRACTS", "50")),
                          kalshi_lat_s=float(os.getenv("PAPER_KALSHI_LAT", "0.15")),     # order round trips; measure with latency_probe.py
                          poly_lat_s=float(os.getenv("PAPER_POLY_LAT", "0.20")),
                          # crypto books update constantly: a platform that goes quiet for 5s, or a quote
                          # older than 20s, is stale data - never trade against it
                          feed_stall_s=5.0 if CRYPTO else 0.0,
                          min_rate_frac=0.15 if CRYPTO else 0.0,
                          max_quote_age_s=20.0 if CRYPTO else 120.0,
                          decision_s=float(os.getenv("PAPER_DECISION", "0.02" if LIVE else "0.05")))
        paper_path = os.path.join(recorder.directory, "paper_trades_" + file_prefix + datetime.now().strftime("%Y%m%d_%H%M%S") + ".csv")
        paper = PaperTrader(cfg, meta=meta, out_path=paper_path)
        paper.canon = watched
        paper.on_log = log.info
        log.info("PAPER TRADING ON (mode %s, Polymarket fee %.4f) -> %s", cfg.mode, cfg.poly_fee_rate, paper_path)

    dry = None
    if DRY_RUN_LIVE:
        if not CRYPTO_US or paper is None:
            log.error("--dry-run-live needs --crypto-us (and paper trading on).")
            return
        preview_client = None
        try:
            key_id, secret = polymarket_us_feed.load_credentials()
            preview_client = live_trader.PreviewClient(key_id, secret)
        except SystemExit as e:
            log.warning("%s - continuing WITHOUT Polymarket previews", e)
        stamp = os.path.basename(paper_path).replace("paper_trades_", "").replace(".csv", "")
        dry = live_trader.DryRun(lambda: price_cache.entries, live_trader.LiveConfig(), out_dir=recorder.directory,
                                 stamp=stamp, preview_client=preview_client, on_log=log.info)
        paper.on_signal = dry.on_signal
        log.info("LIVE DRY RUN ON: orders are built and checked but NEVER sent (max %d contracts, one trade at a time). Plans -> %s",
                 dry.cfg.max_contracts, dry.plan_path)

    def on_tick(label, platform, bid, ask, ts, exch_ts=None, bid_size=None, ask_size=None):
        recorder.record(label, platform, bid, ask, ts, exch_ts, bid_size, ask_size)
        if paper is not None:
            paper.on_quote(label, platform, bid, ask, ts, bid_size, ask_size)
        if MOVE_ALERTS and platform in DETECT_PLATFORMS and label in watched:
            ev = detector.update(label, platform, bid, ask, ts)
            if ev:
                log_move(ev)

    price_cache = PriceCache(market_map, on_tick=on_tick,
                             on_reconnect=detector.reset_platform,
                             on_trade=recorder.record_trade)
    log_move = build_move_logger(price_cache)

    async def paper_clock():
        # keeps simulated fills on time even when no new prices arrive
        while True:
            await asyncio.sleep(0.025)
            paper.advance_to(time.time())

    async def roll_crypto():
        # Crypto windows expire every 15 minutes: keep adding the newly opened ones, drop old ones.
        while True:
            await asyncio.sleep(ROLL_EVERY_S)
            try:
                entries, _ = await asyncio.to_thread(discover_sync, time.time())
            except Exception as e:  # noqa: BLE001
                log.warning("crypto discovery failed (%s: %s) - will retry", type(e).__name__, e)
                continue
            entries = [e for e in entries if e.get("close_ts", 0) > time.time()]   # never (re)add a window that has already closed
            new = price_cache.add_markets(entries)
            for e in entries:
                if e["label"] in new:
                    watched.add(e["label"])
                    if paper is not None:
                        paper.meta[e["label"]] = meta_for(e)
            if new and dry is not None:
                await maybe_calibrate()
            if new:
                log.info("CRYPTO: %d new window(s): %s", len(new),
                         ", ".join(sorted(l.split(" | ")[0] for l in new)[:6]))
            now = time.time()
            old = [l for l, e in list(price_cache.entries.items())
                   if e.get("close_ts") and e["close_ts"] < now - 300]
            if old:
                price_cache.remove_markets(old)
                for l in old:
                    watched.discard(l)
                    if paper is not None:
                        paper.meta.pop(l, None)

    live = None
    if LIVE:
        if paper is None:
            log.error("--live needs paper trading on (it supplies the signals)")
            return
        kid = os.getenv("KALSHI_KEY_ID", "").strip().strip('"').strip("'")
        kpath = os.getenv("KALSHI_PRIVATE_KEY_PATH", "").strip().strip('"').strip("'")
        if kpath and not os.path.isabs(kpath):
            kpath = os.path.join(os.path.dirname(os.path.abspath(__file__)), kpath)
        if not kid or not kpath:
            log.error("Kalshi credentials missing: set KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_PATH in .env")
            return
        pm_key, pm_secret = polymarket_us_feed.load_credentials()
        stamp = os.path.basename(paper_path).replace("paper_trades_", "").replace(".csv", "")
        ecfg = live_exec.ExecConfig()
        live = live_exec.LiveExecutor(lambda: price_cache.entries, live_exec.KalshiLive(kid, kpath, timeout=ecfg.http_timeout_s),
                                      live_exec.PolymarketLive(pm_key, pm_secret, timeout=ecfg.http_timeout_s, max_block_s=ecfg.pm_max_block_s),
                                      ecfg, out_dir=recorder.directory, stamp=stamp, on_log=log.info)
        live.ready = False                                   # no trade until the start-up checks below have passed
        paper.on_signal = live.on_signal

    async def live_preflight():
        import latency_probe
        slug, shard = None, 2
        poll = float(os.getenv("LIVE_PREFLIGHT_POLL_S", "5"))
        for attempt in range(int(420 / poll)):               # wait up to ~7 minutes: a new 15-minute window opens at least that often
            for e in price_cache.entries.values():
                if e.get("close_ts", 0) - time.time() >= 90 and e.get("polymarket_slug"):
                    slug, shard = e["polymarket_slug"], e.get("k_shard") or 2
                    break
            if slug:
                break
            if attempt % max(1, int(30 / poll)) == 0:
                log.info("LIVE start-up: waiting for the next 15-minute window to open (every current window is about to close) ...")
            entries, _ = await asyncio.to_thread(discover_sync, time.time())
            price_cache.add_markets(entries)
            await asyncio.sleep(poll)
        if not slug:
            log.error("LIVE REFUSED: no open market with time left to run the start-up check on")
            return False
        pm_key, pm_secret = polymarket_us_feed.load_credentials()
        res = await asyncio.to_thread(live_trader.calibrate_short_price, live_trader.PreviewClient(pm_key, pm_secret).preview, slug)
        if res["semantics"] != "long_side_price":
            log.error("LIVE REFUSED: the exchange's preview did not confirm the Polymarket price convention: %s", res["detail"])
            return False
        log.info("LIVE CHECK OK (Polymarket price convention): %s", res["detail"])
        kc = latency_probe.KalshiClient("prod", live.kalshi.key_id, live.kalshi.key_path_used)
        funds = await asyncio.to_thread(kc.shard_has_funds, shard)
        if funds is False:
            log.error("LIVE REFUSED: your Kalshi account has no balance on shard %s (the crypto markets). Move funds there first "
                      "(kalshi.com/account/exchange-indexes).", shard)
            return False
        if funds is None:
            log.warning("LIVE: could not read your Kalshi shard balance - continuing; orders will be refused if it is empty")
        else:
            log.info("LIVE CHECK OK: Kalshi shard %s has funds", shard)
        c = live.cfg
        log.info("=" * 100)
        log.info("LIVE TRADING IS ON - REAL ORDERS, REAL MONEY, FULLY AUTOMATIC")
        log.info("  up to %d contracts per trade | %d trades at once | up to $%.0f tied up per platform | stops at -$%.2f session loss",
                 c.max_contracts, c.max_concurrent, c.max_cash_per_platform, c.loss_limit)
        log.info("  KILL SWITCH: create a file named %s in this folder (touch %s) -> no new trades; delete it to resume", c.stop_file, c.stop_file)
        log.info("  Ctrl+C: finishes the trades in flight, then exits. Orders are immediate-or-cancel: nothing rests on any book.")
        log.info("  Hedged pairs stay open until their 15-minute window settles on both exchanges.")
        log.info("  logs: %s and %s", live.trades_path, live.orders_path)
        log.info("=" * 100)
        await live.prewarm()                                 # open the connections before the first signal
        live.ready = True
        return True

    async def live_status():
        while True:
            await asyncio.sleep(30)
            log.info(live.status_line())

    stop_event = asyncio.Event()

    async def watch_shutdown():
        await stop_event.wait()
        live.shutdown = True
        log.warning("Ctrl+C: no new trades; waiting for trades in flight to finish ...")
        done = await live.drain(120)
        log.info(live.status_line())
        if not done:
            log.error("some trades were still running after 120 s - CHECK YOUR POSITIONS")
        raise _Shutdown()

    async def maybe_calibrate():
        # Check Polymarket US's short-side price convention with the exchange's preview endpoint BEFORE any plan is
        # made. Retries (a market near its close may refuse a preview) a few times, a minute apart.
        if dry is None or dry.preview_client is None or dry.verified or dry.calib_attempts >= 5:
            return
        if time.time() - dry.calib_last < 60:
            return
        for e in price_cache.entries.values():
            if e.get("close_ts", 0) - time.time() >= 300 and e.get("polymarket_slug"):
                await asyncio.to_thread(dry.calibrate, e["polymarket_slug"])
                return

    async def dry_status():
        while True:
            for _ in range(60):
                await asyncio.sleep(1)
                await maybe_calibrate()
            log.info(dry.status_line())

    if dry is not None:
        await maybe_calibrate()                           # first thing, before the feeds start

    poly_feed = polymarket_us_feed.run if CRYPTO_US else polymarket_feed.run
    if live is not None:
        if not await live_preflight():
            recorder.close()
            return
        loop = asyncio.get_running_loop()

        def _on_sigint():
            if stop_event.is_set():
                raise KeyboardInterrupt                      # a second Ctrl+C really does quit immediately
            stop_event.set()
        loop.add_signal_handler(signal.SIGINT, _on_sigint)
    tasks = [kalshi_feed.run(price_cache), poly_feed(price_cache),
             recorder.run_flusher(), report_progress(recorder, price_cache, paper)]
    if paper is not None:
        tasks.append(paper_clock())
    if CRYPTO:
        tasks.append(roll_crypto())
    if dry is not None:
        tasks.append(dry_status())
    if live is not None:
        tasks.append(live_status())
        tasks.append(live.keepalive())
        tasks.append(watch_shutdown())
    try:
        await asyncio.gather(*tasks)
    except _Shutdown:
        log.info("Stopped cleanly. Hedged positions stay open until their windows settle; nothing is resting on any book.")
    finally:
        if paper is not None:
            paper.close(time.time())
            s = paper.summary()
            log.info("PAPER FINAL: signals=%d both-legs=%d one-leg=%d no-fill=%d | NET P&L $%.2f (fees $%.2f)",
                     s["signals"], s["paired"] + s["partial"], s["one_leg"], s["no_fill"], s["pnl"], s["fees"])
            log.info("Run  python paper_report.py  for the full P&L report.")
            if CRYPTO:
                log.info("Crypto P&L is ASSUMED until the windows have closed - then run  python settle_paper.py")
        recorder.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
