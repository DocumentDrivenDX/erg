"""Exact list prices for the hub. Amounts are whole tokens times dollars per million tokens."""

import bisect
from decimal import Context, Decimal, Inexact, InvalidOperation, localcontext

from . import hub_fields, rates

REVIEWER = "codex-auto-review"
# One dollar per million tokens makes one token cost a millionth of a dollar, so amounts are
# already in the unit that rows are rounded to. The trap turns any silent rounding into an error.
EXACT = Context(prec=200, traps=[Inexact, InvalidOperation])


def load():
    """Read the price card once. A running server keeps the card it started with."""
    return rates.load()


def thresholds(model, card):
    selected = None if model == "other" else rates.compiled(model, card)
    return selected[0] if selected else []


def compared_with_parents(model, card):
    return model == REVIEWER and card.get("reviewer_valuation") == "observed_parent_model_range.v1"


def _decimal(price, field):
    return Decimal(repr(price.get(field, 0)))


def tier(call, card):
    """A tier starts strictly above its threshold."""
    prompt = call["fresh_in"] + call["cache_read"] + call["cache_write"]
    return bisect.bisect_left(thresholds(call["model"], card), prompt)


def amounts(model, level, tokens, card):
    """Price one call, or the sum of calls that share a model, a tier and the same token kinds.

    Cache writes outside `cache_write_5m` and `cache_write_1h` have no known duration, so they
    cost the lower to the higher of the two prices.
    """
    selected = None if model == "other" else rates.compiled(model, card)
    if selected is None:
        return None
    price = selected[1][level]
    write = tokens["cache_write"]
    if (tokens["cache_read"] and "cache_read" not in price) or (
        write and "cache_write_5m" not in price
    ):
        return None
    five, hour = tokens["cache_write_5m"], tokens["cache_write_1h"]
    with localcontext(EXACT):
        short = _decimal(price, "cache_write_5m")
        long = _decimal(price, "cache_write_1h") if "cache_write_1h" in price else short
        known = (
            tokens["fresh_in"] * _decimal(price, "input")
            + tokens["cache_read"] * _decimal(price, "cache_read")
            + tokens["out"] * _decimal(price, "output")
            + five * short
            + hour * long
        )
        rest = write - five - hour
        return known + rest * min(short, long), known + rest * max(short, long)


def split(call):
    """Keep cache-write durations only when they explain the whole cache write."""
    five, hour = call.get("cache_write_5m"), call.get("cache_write_1h")
    if five is None or hour is None or five + hour != call["cache_write"]:
        five = hour = 0
    return dict(
        {field: call[field] for field in hub_fields.MAIN_TOKENS},
        cache_write_5m=five,
        cache_write_1h=hour,
    )


def unknown(call):
    return any(call[field] is None for field in hub_fields.MAIN_TOKENS)


def value(call, card):
    """Price a call by its own model."""
    if unknown(call):
        return None
    return amounts(call["model"], tier(call, card), split(call), card)


def review(call, models, card, *, complete):
    """Price a review call from its parent's models.

    `complete` requires a price for every model. Otherwise unpriced models are left out.
    """
    if unknown(call):
        return None
    values = [value(dict(call, model=model), card) for model in models]
    known = [price for price in values if price is not None]
    if not known or (complete and len(known) < len(values)):
        return None
    return min(low for low, _ in known), max(high for _, high in known)


class Total:
    """Exact cost of one scorecard row, rounded once at the end."""

    def __init__(self):
        self.priced = self.unpriced = 0
        self.low = self.high = Decimal(0)

    def add(self, price, calls=1):
        if price is None:
            self.unpriced += calls
            return
        self.priced += calls
        with localcontext(EXACT):
            self.low += price[0]
            self.high += price[1]

    def dollars(self, side):
        """Six decimal places, with halves going to the even digit."""
        if not self.priced:
            return None
        with localcontext(Context(prec=200)):
            return float(getattr(self, side).quantize(Decimal(1)).scaleb(-6))
