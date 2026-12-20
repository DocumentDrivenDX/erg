import unittest
from decimal import Decimal

from erg import hub_prices, rates


def card(**changes):
    entry = dict(
        model="gpt-5.5",
        as_of="2026-01-01",
        source="fixture",
        input=0.1,
        cache_read=0.01,
        cache_write_5m=1,
        cache_write_1h=3,
        output=0.7,
        tiers=[dict(min_prompt_tokens=100, input=0.3)],
    )
    return dict(entries=[dict(entry, **changes)])


def call(fresh=0, read=0, write=0, out=0, **changes):
    return dict(
        dict(model="gpt-5.5", fresh_in=fresh, cache_read=read, cache_write=write, out=out),
        **changes,
    )


class HubPricesTest(unittest.TestCase):
    def test_amounts_are_exact_millionths_of_a_dollar(self):
        self.assertEqual(hub_prices.value(call(3, out=1), card()), (Decimal("1.0"),) * 2)
        large = 2**62
        low, high = hub_prices.value(call(large), card())
        self.assertEqual(low, Decimal(large) * 3 / 10)
        self.assertEqual(low, high)

    def test_a_tier_starts_above_its_threshold(self):
        self.assertEqual(hub_prices.value(call(90, read=10), card())[0], Decimal("9.1"))
        self.assertEqual(hub_prices.value(call(91, read=10), card())[0], Decimal("27.4"))

    def test_cache_write_durations_count_only_when_they_explain_the_write(self):
        exact = call(write=10, cache_write_5m=4, cache_write_1h=6)
        self.assertEqual(hub_prices.value(exact, card()), (22, 22))
        for wrong in (dict(cache_write_5m=4, cache_write_1h=5), dict(cache_write_5m=10), {}):
            with self.subTest(wrong=wrong):
                self.assertEqual(hub_prices.value(call(write=10, **wrong), card()), (10, 30))

    def test_openai_cache_writes_use_the_range_at_each_prompt_tier(self):
        prices = card(
            cache_write_30m=2,
            cache_write_12h=4,
            tiers=[dict(min_prompt_tokens=100, cache_write_30m=3, cache_write_12h=6)],
        )
        for tokens, expected in ((100, (200, 400)), (101, (303, 606))):
            with self.subTest(tokens=tokens):
                usage = call(write=tokens, cache_write_5m=tokens, cache_write_1h=0)
                self.assertEqual(hub_prices.value(usage, prices), expected)
                estimate = rates.value(usage, prices)
                self.assertEqual(estimate["low_usd"], expected[0] / 1e6)
                self.assertEqual(estimate["high_usd"], expected[1] / 1e6)
                self.assertIsNone(estimate["usd"])

    def test_unknown_tokens_models_and_prices_stay_unpriced(self):
        missing = card()
        del missing["entries"][0]["cache_read"], missing["entries"][0]["cache_write_5m"]
        self.assertIsNone(hub_prices.value(call(read=1), missing))
        self.assertIsNone(hub_prices.value(call(write=1), missing))
        self.assertIsNone(hub_prices.value(call(1, out=None), card()))
        self.assertIsNone(hub_prices.value(call(1, model="gpt-5.4"), card()))
        self.assertIsNone(hub_prices.value(call(1, model="other"), card(model="other")))

    def test_rows_round_once_with_halves_to_the_even_digit(self):
        for amounts, dollars in (
            (["0.5"], 0.0),
            (["1.5"], 2e-06),
            (["2.5"], 2e-06),
            (["0.3", "0.2"], 0.0),
            (["0.4"] * 5, 2e-06),
            (["0.1"] * 15, 2e-06),
        ):
            with self.subTest(amounts=amounts):
                total = hub_prices.Total()
                for amount in amounts:
                    total.add((Decimal(amount), Decimal(amount)))
                self.assertEqual(total.dollars("low"), dollars)

    def test_a_total_without_priced_calls_has_no_dollars(self):
        total = hub_prices.Total()
        total.add(None, 3)
        self.assertEqual((total.unpriced, total.dollars("low")), (3, None))

    def test_review_range_needs_every_parent_model_only_when_complete(self):
        prices = card()
        prices["entries"].append(dict(prices["entries"][0], model="gpt-5.4", input=2))
        reviewed = call(10, model=hub_prices.REVIEWER)
        models = ["gpt-5.4", "gpt-5.5"]
        self.assertEqual(hub_prices.review(reviewed, models, prices, complete=True), (1, 20))
        models.append("other")
        self.assertIsNone(hub_prices.review(reviewed, models, prices, complete=True))
        self.assertEqual(hub_prices.review(reviewed, models, prices, complete=False), (1, 20))
        self.assertIsNone(hub_prices.review(reviewed, [], prices, complete=False))
