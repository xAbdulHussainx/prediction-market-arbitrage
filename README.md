# Kalshi <-> Polymarket Arb Bot - Ingestion Layer (Step 1)

This is the data-ingestion layer only: two WebSocket feeds that pull live
prices from Kalshi and Polymarket into one shared, normalized price cache,
plus a rough spread alert to prove data is flowing correctly. It does not
place any orders, real or simulated - that's the next layer to build.

## Setup

1. Create a virtual environment and install dependencies:
   ```
   python3 -m venv venv
   source venv/bin/activate        # Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```
   Tested against Python 3.10+.

2. Get a Kalshi API key (free):
   - Create an account at kalshi.com
   - Go to Account -> API Keys, generate a new key
   - Download the RSA private key file it gives you and save it in this
     folder (e.g. `kalshi_private_key.pem`)

3. Copy `.env.example` to `.env` and fill in:
   - `KALSHI_KEY_ID` - the key ID from step 2
   - `KALSHI_PRIVATE_KEY_PATH` - path to the .pem file from step 2
   - Leave `KALSHI_ENV=prod` unless you want Kalshi's sandbox (fewer live markets)

   Polymarket needs no credentials for market data - nothing to add there.

4. Fill in `config.py`'s `MARKET_MAP` with at least one real pair:
   - `kalshi_ticker`: a live Kalshi market ticker (find these via the
     Kalshi site or REST API)
   - `polymarket_token_id`: the corresponding YES token ID on Polymarket
     (find these via Polymarket's Gamma API or the market's page source)

   **Only map pairs you've personally verified resolve on identical
   criteria.** This file is the single most important thing to get right -
   see the earlier discussion on resolution-mismatch risk. Don't use the
   placeholder row for anything but a syntax reference.

5. Run it:
   ```
   python main.py
   ```

   You should see log lines as both feeds connect and subscribe, and a
   `SPREAD` log line any time the naive threshold in `main.py` is crossed.

## What's here

- `config.py` - WS endpoints, credentials loading, and the market map
- `kalshi_auth.py` - RSA-PSS request signing Kalshi requires at connection time
- `kalshi_feed.py` - Kalshi WS client (ticker channel), auto-reconnects with backoff
- `polymarket_feed.py` - Polymarket WS client (market channel), handles the
  required PING heartbeat, auto-reconnects with backoff
- `price_cache.py` - shared async-safe store both feeds write into, with a
  callback hook fired once both sides of a pair have data
- `main.py` - wires it together and logs a rough spread alert

## What's deliberately not here yet

- Real signal/fee logic (`SPREAD_ALERT_THRESHOLD` in `main.py` is a naive
  eyeball number, not the real fee-aware breakeven math)
- Simulated fills / paper P&L tracking
- Order execution of any kind (paper or real)
- Persistent storage of signals (currently just logs to stdout)

## Troubleshooting

- **Kalshi won't connect / auth errors**: double check the private key
  file matches the key ID, and that the key hasn't been revoked in the
  Kalshi dashboard.
- **No data for a pair**: confirm the Kalshi ticker and Polymarket token
  ID are both still live/open markets - closed or resolved markets won't
  stream ticker updates.
- **Frequent reconnects**: normal occasionally; if it's constant, check
  your network can reach `external-api-ws.kalshi.com` and
  `ws-subscriptions-clob.polymarket.com` (some corporate/VPN networks block
  WebSocket upgrades).

## Tennis workflow (automatic pairing + overnight recording)

```
python discover_tennis.py --dry-run     # preview: how many matches pair up
python discover_tennis.py --limit 10    # start small, write 10 matches to market_map.json
python main.py                          # streams both feeds, records to data/ticks_*.csv
```

- `discover_tennis.py` pulls every open ATP/WTA/challenger singles match from
  Kalshi and Polymarket, pairs them by player names and date (+/- 1 day), and
  writes only confident pairs. Ambiguous ones go to `tennis_review.json` -
  nothing is guessed.
- Each player becomes one map entry: Kalshi "<Player> wins" is paired with the
  Polymarket token whose outcome name is that same player.
- Re-run it before each session; the map only holds matches that were open when
  you ran it. Finished matches simply stop updating.
- `data/ticks_*.csv` columns: recv_ts, platform, label, bid, ask. recv_ts is
  your machine's clock, so lag between platforms is measured on one clock.
- Keep the Mac awake: `caffeinate -i python main.py`

## Signal, report, and safety (updated)

- **Signal:** a sudden move of 5+ percentage points on one platform's mid price
  within 20 seconds (`signals.py`: MOVE_THRESHOLD / MOVE_WINDOW_S). The live alert
  also prints where the other platform is at that moment.
- **Report:** `python report.py` after a run - who moved first, median lag, longest lags,
  and any pair where the platforms disagree by >10 points (likely mis-paired).
- **Safety:** a feed error never stops the other feed; a once-a-minute line shows data
  received per platform and free disk; recording stops itself below 0.5 GB free.

## Recorder v2 (exchange timestamps, sizes, real-time Kalshi book, trades)

`data/ticks_*.csv` columns: recv_ts, platform, label, bid, ask, **exch_ts, bid_size, ask_size**
(first five unchanged). `platform` is now one of:
- `kalshi`       - ticker channel (batched ~1s, no sizes) - drives the live alerts
- `kalshi_book`  - real-time order-book feed WITH sizes (new, recorded for comparison)
- `polymarket`   - prices as before, plus sizes from a locally kept book

`data/trades_*.csv`: recv_ts, platform, label, side, price, size, exch_ts - trades that
actually executed (Kalshi `trade` channel, Polymarket `last_trade_price`).

exch_ts is the exchange's own clock; recv_ts is your computer's. The gap between them
is network delay plus any clock difference, so compare it between platforms rather than
reading it as an absolute.

The once-a-minute log shows self-checks: Polymarket book mismatches, Kalshi book vs
ticker mismatches, and Kalshi sequence gaps. Low numbers = my book-keeping matches
the exchanges.

## Paper trading (no real orders are ever sent)

Today's workflow:
```
python discover_tennis.py --replace     # tennis matches (also records each market's secondsDelay)
python discover_nba.py                  # NBA games, merged into the same market_map.json
caffeinate -dims python main.py         # streams, records, and paper-trades
python paper_report.py                  # P&L report (after Ctrl+C)
```
`main.py` simulates the gap strategy (see the top of `paper.py` for the exact rules): when a
gap bigger than both fees opens, it "sends" both legs, each arriving after its own delay
(Polymarket's leg also waits that market's `secondsDelay`), fills only what is still there at
that moment, and closes out any unhedged leftover on Kalshi. Every simulated trade is written
to `data/paper_trades_*.csv`.

Replay a recording instantly (no waiting):
```
python replay_paper.py data/ticks_X.csv --sweep           # delay 0/1/3s x order mode
python replay_paper.py data/ticks_X.csv --poly-delay 0    # what if Polymarket had no delay
python replay_paper.py data/ticks_X.csv --poly-fee 0      # what if Polymarket charged nothing
```
Environment settings: PAPER_TRADING=0 (off), PAPER_MODE=poly_first|simultaneous,
PAPER_POLY_FEE=0.0695, PAPER_MAX_CONTRACTS=50, MOVE_ALERTS=1.

## Crypto paper trading (15-minute up/down windows)

```
python crypto_markets.py                  # preview which windows would be paired right now
caffeinate -dims python main.py --crypto  # paper-trade crypto (tennis/NBA are NOT touched)
python settle_paper.py                    # a few windows later: check the REAL results
python paper_report.py                    # P&L report
```
`python main.py` without `--crypto` still runs tennis/NBA exactly as before.

- Kalshi `KX{ASSET}15M` ("price up in next 15 mins?") is paired with Polymarket
  `{asset}-updown-15m-{start}` - the same question on both. New windows open every 15 minutes
  and are picked up automatically (every ~20s). Hourly/daily are paired ONLY if Kalshi lists an
  up/down market ending at exactly the same moment with the same length; otherwise they are
  skipped and the startup log says why (Kalshi's are mostly fixed-price "above $X" ladders).
- Kalshi settles on a 60-second average of the CF Benchmarks index; Polymarket on Chainlink.
  A "hedged" crypto pair is therefore NOT guaranteed - `settle_paper.py` recomputes P&L from
  both platforms' actual results and reports any window where they disagreed.
- Fees: Kalshi's standard formula; Polymarket crypto taker fee assumed 0.25 x (p(1-p))^2 per
  contract (about 1.56c at 50c, unconfirmed). Change with PAPER_CRYPTO_FEE.
- Polymarket's crypto taker hold is assumed 0.25s (reported 50-250ms).
- Settings: CRYPTO_ASSETS=btc,eth,sol,xrp  CRYPTO_HORIZONS=15m,1h,1d  PAPER_MODE  PAPER_MAX_CONTRACTS

## Readable list of the trades the bot made

`python settle_paper.py data/paper_trades_<stamp>.csv` now also writes `..._settled_tradelog.csv`
(or run `python trade_log.py <file>` any time). One row per EXECUTED trade (not the signals that
never filled): Kalshi action/contracts/price, Polymarket action/contracts/price, the gap, anything
closed out, how it ended, each platform's real result, fees, and profit/loss. `paper_report.py`
on a settled file shows both the assumed and the REAL P&L.

## Fee settings

Polymarket US (the exchange you can trade from the US): taker fee = 0.0695 x contracts x p x (1 - p) for both
sports and crypto, rounded to the nearest cent (banker's rounding); makers pay nothing without a rebate tier.
The global polymarket.com site differs (sports 0.05, crypto 0.07). Kalshi: 0.07 x p x (1 - p), rounded up to
the cent per order. Override with PAPER_POLY_FEE / PAPER_CRYPTO_FEE.

## Feed-rate guard (crypto)

Polymarket's feed sometimes slows to a fraction of its normal update rate for minutes. Quotes from those
periods look fresh but are not reliable, and 26-41% of one run's profit came from trading during them.
Crypto mode now treats a platform as degraded when its updates in the last 10 s fall below 15% of its
normal rate (min_rate_frac): no new signals, and orders fail. replay_paper.py uses the same guard.

## Order-speed probe

`python latency_probe.py --platform kalshi` places a post-only $0.01 order on Kalshi DEMO and cancels it,
~20 times, and reports the round-trip times. `--env prod` / `--platform polymarket` use live accounts and
need `--yes-real-orders` (the orders cannot fill). Credentials go in .env (see .env.example).

## Polymarket US recorder (the exchange you can trade from the US)

```
python crypto_markets_us.py                  # preview which US / Kalshi 15-minute windows pair up (no key needed)
caffeinate -dims python main.py --crypto-us  # record Kalshi + Polymarket US and paper-trade (read-only; no orders)
python settle_paper.py data/paper_trades_us_<stamp>.csv
python replay_paper.py data/ticks_us_<stamp>.csv --max-contracts 100 --settled data/paper_trades_us_<stamp>_settled.csv
```
Needs POLYMARKET_US_KEY_ID / POLYMARKET_US_SECRET_KEY in .env (used only to sign the feed handshake). Both
exchanges settle these windows on the CF Benchmarks index (60-second average), so a Polymarket US window and
the Kalshi window with the same end time are the same bet. Files are named ticks_us_*, trades_us_*,
paper_trades_us_*. No taker hold is documented for Polymarket US, so the paper trader assumes none
(PAPER_US_DELAY to change it). Order round trips can be set with PAPER_KALSHI_LAT / PAPER_POLY_LAT.

## Overnight speed profile

`python latency_probe.py --platform both --env prod --yes-real-orders --hours 8 --every-minutes 10 --n 10`
runs a small batch of the harmless post-only $0.01 orders on each platform every 10 minutes, logs every timing to
data/latency_<stamp>.csv, prints a line per batch and a summary by hour (also when you press Ctrl+C).

## Live-trading DRY RUN (no orders are ever sent)

```
python main.py --crypto-us --dry-run-live     # everything --crypto-us does, plus the dry run
python dryrun_report.py                        # summary of the newest dry run
```
For every paper signal it builds the exact orders a real trade would send - Polymarket US first, then the Kalshi
hedge, at most LIVE_MAX_CONTRACTS (default 5), immediate-or-cancel, with a worst acceptable price on the hedge -
runs self-checks, writes data/dryrun_plans_*.csv and logs "DRY-RUN WOULD SEND". At start-up it checks Polymarket
US's short-side price convention with the exchange's preview endpoint, then previews the first plans and every
10th. The only network call it makes is POST /v1/order/preview (a test proves no order endpoint is touched).
Create a file named STOP next to the program to switch planning off. live_trader.py has no live executor yet.

### Testing the Polymarket preview on its own (10 seconds, places nothing)

`python live_trader.py --check-preview` previews a BUY_LONG and a BUY_SHORT at the same price on a current BTC
window and prints exactly what the exchange answers, which request shape worked, and the verdict on the short-side
price convention. The order is sent inside {"request": {...}} (the exchange refused the bare body with
400 "Request is required"); the bare body is tried only if the answer says the envelope is wrong.

## REAL TRADING (live_exec.py) - places real orders, fully automatic

```
PAPER_KALSHI_LAT=0.045 PAPER_POLY_LAT=0.09 caffeinate -dims python main.py --crypto-us --live --i-understand-real-money
python live_report.py                          # summary of the newest live run
```
For each paper signal: Polymarket US immediate-or-cancel order first, then a Kalshi immediate-or-cancel hedge for exactly what
filled; a failed hedge is retried at worse limits (3c, 8c, any price) and, if that fails, the program HALTS loudly.
Several trades run at once (one per market). Limits (env): LIVE_MAX_CONTRACTS=5 (hard ceiling 25), LIVE_MAX_CONCURRENT=4,
LIVE_MAX_CASH=40 per platform, LIVE_LOSS_LIMIT=5 (session loss that stops everything).
KILL SWITCH: create a file named STOP next to the program (touch STOP) -> no new trades, trades in flight finish;
delete it to resume. Ctrl+C = same, then exit. Hard halts (unknown order outcome, login error, unhedged position, loss limit,
5 refusals in a row) need a restart. Start-up refuses to run unless the exchange's preview confirmed the price convention.
Every request/reply: data/live_orders_*.csv; every trade: data/live_trades_*.csv.

### What the first real session showed (Oct 31): why live fills were rare

87 live attempts, 2 first-leg fills. The price the bot wanted left the Polymarket US book a median of ~33 ms after the order was
SENT (67% within 60 ms, 90% within 100 ms) while an order needs ~56 ms (half the ~112 ms round trip) to arrive. The paper trader
assumed a 110 ms landing and still filled only against the recorded quote; real exchanges move faster than that.
9 of 87 replies took ~3 s (the old maxBlockTime) with the order still in state NEW: the executor now confirms every order's final
state, cancels one that is still live, and logs a one-line summary of every reply (live_orders_*.csv, column "summary").

## Network speed check (no keys, no orders)

`python net_latency.py` measures TCP connect time (the network round trip), TLS handshake and a small request on a
kept-alive connection to Kalshi and Polymarket US. Run it on your laptop and on a cloud server and compare.

### Kalshi's price grid (learned from the Nov 1 live run)

Kalshi refused 10 hedge orders as "invalid_price". Its 15-minute crypto markets accept WHOLE-CENT prices between 10c and 90c and
0.1-cent prices outside that band (recorded books: 0.0% of 479,485 bids between 10c and 90c were not whole cents; about 90% of
bids below 10c / above 90c were). All Kalshi limits are now rounded onto that grid (buys down, sells up, never a worse price than
planned), the plan self-check rejects an off-grid price, and a refusal on price is retried at once in whole cents.

### Live executor changes after the Nov 1 session

* The FIRST Kalshi hedge now goes out with room (LIVE_HEDGE_SLIP, default 8c worse than break-even) instead of a break-even limit
  followed by a slow ladder. An immediate-or-cancel order fills at the best price available; the limit only caps the worst case.
  If anything is still unhedged there is one more try at any price, then the program halts. (The old ladder cost ~1 s per failed
  hedge, during which the price kept moving.)
* Order calls run on their own thread pool, on ONE shared pool of kept-alive connections per exchange, refreshed every 15 s with a
  harmless public request, so nothing queues in front of an order and the first order does not pay for a new connection.
* LIVE_MIN_EDGE (default 0.01): skip signals whose planned edge after fees is smaller. In 164 live attempts the planned edge did not
  clearly predict the outcome (only 7 fills), so the default is unchanged.
