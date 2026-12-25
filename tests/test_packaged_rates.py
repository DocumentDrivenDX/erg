"""A wheel must price the same observations as a checkout, without ambient files."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from erg import collect, rate_catalog, rates


class PackagedRates(unittest.TestCase):
    def test_default_uses_bundled_snapshot_and_explicit_override_is_complete(self):
        with tempfile.TemporaryDirectory() as temp, patch.dict(
            "os.environ", {}, clear=True
        ), patch.object(collect, "STATE_DIR", temp):
            expected = json.loads(Path(rates.__file__).with_name("rate_card.json").read_text())
            self.assertEqual(rates.load(), expected)
            override = Path(temp) / "custom.json"
            card = dict(version=1, aliases={}, entries=[])
            override.write_text(json.dumps(card))
            with patch.dict("os.environ", {"ERG_PRICE_LEDGER": str(override)}):
                self.assertEqual(rates.load(), card)
            shared = Path(temp) / "rate-catalog/current.json"
            shared.parent.mkdir()
            shared.write_text(json.dumps(card))
            self.assertEqual(rates.load(), card)
            with patch.dict("os.environ", {"ERG_PRICE_LEDGER": str(Path(temp) / "missing.json")}):
                with self.assertRaises(FileNotFoundError):
                    rates.load()

    def test_snapshot_matches_authored_prices_overrides_and_valuation(self):
        root = Path(__file__).resolve().parents[1]
        card = rates.compile_ledger(root / "catalog/prices.yaml")
        for entry in card["entries"]:
            self.assertEqual(entry["price_kind"], "published")
            self.assertTrue(entry["source"].startswith("https://"))
            _, prices, selected = rates.compiled(entry["model"], card)
            self.assertEqual(selected["price_kind"], "published")
            self.assertEqual(prices[0]["source"], entry["source"])
        card.pop("_prices")
        extra = json.loads((root / "catalog/rate-overrides.json").read_text())
        self.assertTrue(all("price_kind" not in entry for entry in extra["entries"]))
        card["entries"].extend(extra.get("entries", []))
        card["aliases"].update(extra.get("aliases", {}))
        if "reviewer_valuation" in extra:
            card["reviewer_valuation"] = extra["reviewer_valuation"]
        self.assertEqual(card, json.loads((root / "erg/rate_card.json").read_text()))

    def test_public_rates_include_new_channels_and_cache_durations(self):
        root = Path(__file__).resolve().parents[1]
        card = rate_catalog.validate(rates.compile_ledger(root / "catalog/prices.yaml"))
        _, prices, _ = rates.compiled("gpt-6.1-terra", card)
        self.assertEqual([p["cache_write_30m"] for p in prices], [1.25, 2.5])
        self.assertEqual([p["cache_write_12h"] for p in prices], [2.5, 5])
        _, _, entry = rates.compiled("gemini-4-hydrogen", card)
        self.assertEqual((entry["channel"], entry["cache_read"]), ("google-api", 0.075))
        for field in ("cache_write_30m", "cache_write_12h"):
            with self.subTest(field=field):
                bad = dict(prices[0], **{field: -1})
                with self.assertRaisesRegex(ValueError, "invalid rate"):
                    rate_catalog.validate(dict(entries=[bad]))

    def test_deepseek_flash_aliases_resolve_to_the_current_api_model(self):
        root = Path(__file__).resolve().parents[1]
        card = rates.compile_ledger(root / "catalog/prices.yaml")
        for model in (
            "deepseek-flash",
            "deepseek-v4-flash",
            "deepseek-v4-flash-vision-exp",
            "deepseek-v4.1-flash",
            "deepseek-v4-1-flash",
        ):
            with self.subTest(model=model):
                _, _, entry = rates.compiled(model, card)
                self.assertEqual(entry["model"], "deepseek-flash")
                self.assertEqual((entry["input"], entry["output"]), (0.3, 1.2))
