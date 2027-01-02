import json
import os
import time
from types import SimpleNamespace

import pytest
import requests

import magic_game_scripts.mtg_deck_changes as deck_changes
from magic_game_scripts.review_mighty_meeple import MTGMightyMeepleScanner


def make_scanner(tmp_path, targets):
    card_data = tmp_path / "card_data.yaml"
    deck_changes.save_card_data({"purchase_targets": targets}, card_data)
    return MTGMightyMeepleScanner(cache_dir=str(tmp_path / "meeple_cache"), card_data_path=card_data)


@pytest.fixture(autouse=True)
def no_retry_sleep(monkeypatch):
    monkeypatch.setattr(time, "sleep", lambda _: None)


@pytest.mark.parametrize(
    ("title", "expected"),
    [
        ("Sol Ring [Commander Masters]", "sol ring"),
        ("Cavern of Souls (0269) [The Lost Caverns of Ixalan]", "cavern of souls"),
        (
            "Jennifer Walters // The Sensational She-Hulk (Borderless) (0328) [Marvel Super Heroes]",
            "jennifer walters // the sensational she-hulk",
        ),
        (
            "Arcane Signet (Retro) (Foil Etched) [Secret Lair Drop Promos]",
            "arcane signet",
        ),
        ("Some (Middle) Card (Extended Art) [Set]", "some (middle) card"),
    ],
)
def test_base_card_name_strips_set_and_trailing_variant_tags(title, expected):
    assert MTGMightyMeepleScanner._base_card_name(title) == expected


def test_evaluate_targets_matches_variant_and_dfc_titles(tmp_path, monkeypatch):
    scanner = make_scanner(
        tmp_path,
        [
            {"name": "Jennifer Walters // The Sensational She-Hulk", "max_price": 25.0},
            {"name": "Formidable Speaker", "max_price": 20.0, "excluded_terms": ["extended art"]},
            {"name": "Sol Ring", "max_price": 5.0, "excluded_conditions": ["Lightly Played"]},
            {"name": "Skipped Card", "max_price": 50.0, "skip_card": True},
            {"name": "Owned Card", "max_price": 50.0, "owned_enough": True},
            {"name": "Other Card", "max_price": 50.0},
        ],
    )
    scanner.only_names = {
        "jennifer walters // the sensational she-hulk",
        "formidable speaker",
        "sol ring",
        "skipped card",
        "owned card",
    }
    inventory = [
        {
            "name": "Jennifer Walters // The Sensational She-Hulk (Borderless) (0355) [Marvel Super Heroes]",
            "condition": "Lightly Played",
            "price": 15.9,
            "variant_id": 101,
        },
        {
            "name": "Formidable Speaker (Extended Art) [Lorwyn Eclipsed]",
            "condition": "Lightly Played",
            "price": 11.3,
            "variant_id": 102,
        },
        {
            "name": "Formidable Speaker [Lorwyn Eclipsed]",
            "condition": "Lightly Played",
            "price": 12.0,
            "variant_id": 103,
        },
        {
            "name": "Sol Ring [Commander Masters]",
            "condition": "Lightly Played",
            "price": 2.0,
            "variant_id": 104,
        },
        {
            "name": "Skipped Card [Set]",
            "condition": "Near Mint",
            "price": 1.0,
            "variant_id": 105,
        },
        {
            "name": "Owned Card [Set]",
            "condition": "Near Mint",
            "price": 1.0,
            "variant_id": 106,
        },
        {
            "name": "Other Card [Set]",
            "condition": "Near Mint",
            "price": 1.0,
            "variant_id": 107,
        },
    ]

    choices = iter(["1", "1"])
    monkeypatch.setattr("builtins.input", lambda _: next(choices))

    cart = scanner.evaluate_targets(inventory)
    assert cart == ["101", "103"]


def test_evaluate_targets_cheapest_adds_lowest_priced_match_without_prompting(tmp_path, monkeypatch):
    scanner = make_scanner(tmp_path, [{"name": "Sol Ring", "max_price": 10.0}])
    scanner.cheapest = True
    monkeypatch.setattr("builtins.input", lambda _: pytest.fail("cheapest mode should not prompt"))
    inventory = [
        {"name": "Sol Ring [Commander Masters]", "condition": "Near Mint", "price": 4.0, "variant_id": 1},
        {"name": "Sol Ring [Set]", "condition": "Lightly Played", "price": 2.5, "variant_id": 2},
    ]

    assert scanner.evaluate_targets(inventory) == ["2"]


def test_import_decklist_from_list_uses_source_label(tmp_path, capsys):
    scanner = make_scanner(tmp_path, [])

    scanner.import_decklist(["1 Sol Ring", "2 Lightning Bolt"], source_label="needed_cards")

    out = capsys.readouterr().out
    assert "from 'needed_cards'" in out
    assert "['1 Sol Ring'" not in out
    assert {t["name"] for t in scanner.targets} == {"Sol Ring", "Lightning Bolt"}
    assert {t["name"] for t in deck_changes.load_purchase_targets(scanner.card_data_path)} == {
        "Sol Ring",
        "Lightning Bolt",
    }


def test_fetch_inventory_falls_back_to_stale_cache_on_429(tmp_path, monkeypatch, caplog):
    scanner = make_scanner(tmp_path, [{"name": "Sol Ring", "max_price": 5.0}])
    stale_item = {
        "name": "Sol Ring [Commander Masters]",
        "condition": "Lightly Played",
        "price": 2.0,
        "variant_id": 999,
    }
    scanner.cache_path.write_text(
        json.dumps({"scanned_pages": [1], "inventory": [stale_item]}),
        encoding="utf-8",
    )
    old_time = time.time() - (24 * 3600)
    os.utime(scanner.cache_path, (old_time, old_time))

    def fake_get(*args, **kwargs):
        return SimpleNamespace(
            ok=False,
            status_code=429,
            headers={"Retry-After": "30"},
            text="local_rate_limited",
        )

    monkeypatch.setattr(requests.Session, "get", fake_get)

    with caplog.at_level("INFO"):
        inv = scanner.fetch_inventory()

    assert inv == [stale_item]
    assert "Using cached inventory from" in caplog.text


def test_fetch_inventory_warns_on_429_without_cache(tmp_path, monkeypatch, caplog):
    scanner = make_scanner(tmp_path, [{"name": "Sol Ring", "max_price": 5.0}])

    def fake_get(*args, **kwargs):
        return SimpleNamespace(
            ok=False,
            status_code=429,
            headers={"Retry-After": "30"},
            text="local_rate_limited",
        )

    monkeypatch.setattr(requests.Session, "get", fake_get)

    inv = scanner.fetch_inventory()

    assert inv == []
    assert "HTTP 429" in caplog.text
    assert "retrying in 30s" in caplog.text
    assert "local_rate_limited" in caplog.text


def test_fetch_inventory_logs_http_error_without_cache(tmp_path, monkeypatch, caplog):
    scanner = make_scanner(tmp_path, [{"name": "Sol Ring", "max_price": 5.0}])

    def fake_get(*args, **kwargs):
        return SimpleNamespace(ok=False, status_code=503, headers={}, text="service unavailable")

    monkeypatch.setattr(requests.Session, "get", fake_get)

    inv = scanner.fetch_inventory()

    assert inv == []
    assert "HTTP 503" in caplog.text
    assert "service unavailable" in caplog.text
