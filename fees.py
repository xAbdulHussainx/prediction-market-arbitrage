"""Trading-fee models used by the paper trader."""

import math
from decimal import ROUND_HALF_EVEN, Decimal

KALSHI_RATE = 0.07      # taker: 0.07 x contracts x price x (1 - price), rounded UP to the cent per order
# Polymarket US (the exchange you can trade from the US) - official fee page: taker fee =
# 0.0695 x contracts x p x (1 - p), the same for sports and crypto, rounded to the nearest cent with
# banker's rounding (so very small orders can cost $0.00). Makers pay nothing unless they have a rebate tier.
# The GLOBAL polymarket.com site charges differently (sports 0.05, crypto 0.07) - set PAPER_POLY_FEE /
# PAPER_CRYPTO_FEE if you ever model that one.
POLY_RATE = 0.0695
POLY_CRYPTO_RATE = 0.0695


def ceil_cent(x):
    return math.ceil(round(x * 100.0, 6)) / 100.0


def bank_cent(x):
    """Round to the nearest cent, halves to the even cent (what Polymarket US does)."""
    return float(Decimal(str(round(x, 8))).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN))


def kalshi_fee(qty, price, rate=KALSHI_RATE):
    """Fee in dollars for ONE order of `qty` contracts at `price` (0-1)."""
    if qty <= 0:
        return 0.0
    return ceil_cent(rate * qty * price * (1.0 - price))


def poly_fee(qty, price, rate=POLY_RATE):
    if qty <= 0 or rate <= 0:
        return 0.0
    return bank_cent(rate * qty * price * (1.0 - price))


def per_contract(price, rate):
    """Unrounded per-contract fee, used only to decide whether a gap is worth trading."""
    return rate * price * (1.0 - price)


# Crypto markets on Polymarket US use the same standard taker formula (see above).
def poly_crypto_fee(qty, price, rate=POLY_CRYPTO_RATE):
    if qty <= 0 or rate <= 0:
        return 0.0
    return bank_cent(rate * qty * price * (1.0 - price))


def per_contract_crypto(price, rate=POLY_CRYPTO_RATE):
    return rate * price * (1.0 - price)
