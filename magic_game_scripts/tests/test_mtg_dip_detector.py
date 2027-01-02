from datetime import datetime, timedelta

import pytest

from magic_game_scripts import mtg_dip_detector as module

def test_imports():
    assert module is not None


def test_default_directories_are_script_relative(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(module.os, "makedirs", lambda *args, **kwargs: None)
    detector = module.MTGDipDetector()
    base = module.Path(module.__file__).resolve().parent
    assert module.Path(detector.cache_dir) == base / "mtg_cache"
    assert module.Path(detector.output_dir) == base / "mtg_dip_output"


def test_explicit_directories_remain_cwd_relative(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    detector = module.MTGDipDetector(cache_dir="custom-cache", output_dir="custom-output")
    assert module.Path(detector.cache_dir) == tmp_path / "custom-cache"
    assert module.Path(detector.output_dir) == tmp_path / "custom-output"


def test_needed_cards_excludes_owned_enough_from_shared_targets(monkeypatch, tmp_path):
    monkeypatch.setattr(module.os, "makedirs", lambda *args, **kwargs: None)
    detector = module.MTGDipDetector()
    card_data_path = tmp_path / "card_data.yaml"
    card_data_path.write_text(
        "needed_cards:\n- Silence\n- Fellwar Stone\n"
        "excluded_cards:\n- 'Bitterblossom -> Blooming Marsh'\n"
        "- 'Scheming Symmetry # price watch'\n- Badgermole Cub\n"
        "purchase_targets:\n- name: Silence\n  owned_enough: true\n"
        "- name: Fellwar Stone\n  owned_enough: false\n",
        encoding="utf-8",
    )
    detector.card_data_file = str(card_data_path)

    assert detector._get_needed_cards() == {"fellwar stone"}
    assert detector._get_price_watch_cards() == {"bitterblossom", "scheming symmetry"}


def test_too_expensive_cards_are_price_watched_but_plain_exclusions_are_not(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(module.os, "makedirs", lambda *args, **kwargs: None)
    detector = module.MTGDipDetector()
    card_data_path = tmp_path / "card_data.yaml"
    card_data_path.write_text(
        "too_expensive_cards:\n- Gaea's Cradle\n- 'Old Card -> Replacement Card'\n"
        "excluded_cards:\n- Sol Ring\n",
        encoding="utf-8",
    )
    detector.card_data_file = str(card_data_path)

    assert detector._get_price_watch_cards() == {"gaea's cradle", "old card"}


def test_report_requires_real_drop_and_only_marks_needed_cards(monkeypatch, tmp_path):
    now = datetime.now()
    today = now.strftime("%Y-%m-%d")
    old = (now - timedelta(days=30)).strftime("%Y-%m-%d")
    detector = module.MTGDipDetector(
        cache_dir=tmp_path / "cache", output_dir=tmp_path / "out", min_drop=2.0
    )
    monkeypatch.setattr(module, "tqdm", lambda items, **kwargs: items)
    monkeypatch.setattr(detector, "_get_staples", lambda: (set(), set()))
    monkeypatch.setattr(detector, "_get_needed_cards", lambda: {"real needed drop"})
    monkeypatch.setattr(detector, "_get_price_watch_cards", lambda: set())
    monkeypatch.setattr(detector, "_get_needed_decks", lambda: {
        "real needed drop": ["Braids"],
        "owned enough drop": ["Braids"],
    })

    def price(high, curr):
        return {"paper": {"tcgplayer": {"retail": {"normal": {old: str(high), today: str(curr)}}}}}

    def fake_json(url, filename):
        if filename == "AllIdentifiers":
            return {
                "u-needed": {"name": "Real Needed Drop", "layout": "normal", "language": "English",
                             "setCode": "C21", "identifiers": {"tcgplayerProductId": "70992"}},
                "u-owned": {"name": "Owned Enough Drop", "layout": "normal", "language": "English",
                            "setCode": "C21", "identifiers": {}},
                "u-small-dip": {"name": "Small Dip Needed", "layout": "normal", "language": "English",
                                "setCode": "C21", "identifiers": {}},
                "u-small-dollar": {"name": "Small Dollar Drop", "layout": "normal", "language": "English",
                                   "setCode": "C21", "identifiers": {}},
            }
        if filename == "AllPrices":
            return {
                "u-needed": price(10.0, 6.0),       # 40% / $4.00 -> report as NEEDED
                "u-owned": price(10.0, 6.0),        # 40% / $4.00 -> report, not NEEDED
                "u-small-dip": price(10.0, 8.0),    # 20% -> excluded
                "u-small-dollar": price(4.5, 3.2),  # 28.89% / $1.30 (< min_drop) -> excluded
            }
        return [{"code": "C21", "releaseDate": "2010-01-01"}]

    monkeypatch.setattr(detector, "_get_json", fake_json)
    captured = []
    monkeypatch.setattr(detector, "generate_pdf", lambda df: captured.append(df))
    monkeypatch.setattr(detector, "generate_tcg_import", lambda df: None)

    detector.get_market_dips()

    rows = captured[0].set_index("Card Name")
    assert set(rows.index) == {"Real Needed Drop", "Owned Enough Drop"}
    assert rows.loc["Real Needed Drop", "Source"] == "NEEDED"
    assert rows.loc["Real Needed Drop", "For Deck"] == "Braids"
    assert rows.loc["Owned Enough Drop", "Source"] == "Global"
    assert rows.loc["Owned Enough Drop", "For Deck"] == ""
    assert rows.loc["Real Needed Drop", "TCG PID"] == "70992"
    assert rows.loc["Owned Enough Drop", "TCG PID"] == ""


def test_generate_tcg_import_uses_numeric_product_ids_and_mass_entry_links(tmp_path, capsys):
    detector = module.MTGDipDetector(cache_dir=tmp_path / "cache", output_dir=tmp_path / "out")
    import pandas as pd
    df = pd.DataFrame([
        {"Card Name": "Borderless Drop", "TCG PID": "70992"},
        {"Card Name": "Borderless Drop", "TCG PID": "70992"},
        {"Card Name": "Showcase Drop", "TCG PID": "111268"},
        {"Card Name": "No ID Drop", "TCG PID": ""},
    ] + [{"Card Name": f"Drop {i}", "TCG PID": str(200000 + i)} for i in range(39)])

    detector.generate_tcg_import(df)
    out = (tmp_path / "out").glob("TCGplayer_Import_*.txt")
    content = next(out).read_text(encoding="utf-8").splitlines()
    assert content[:3] == ["2-70992", "1-111268", "1-200000"]
    assert len(content) == 41
    assert not any("Borderless Drop" in line or "No ID Drop" in line for line in content)

    printed = capsys.readouterr().out
    assert "https://www.tcgplayer.com/massentry?productline=Magic&c=2-70992||1-111268" in printed
    assert "Mass Entry Link 2" in printed


def test_needed_decks_deduplicates_commander_names(monkeypatch, tmp_path):
    monkeypatch.setattr(module.os, "makedirs", lambda *args, **kwargs: None)
    detector = module.MTGDipDetector()
    detector.card_data_file = str(tmp_path / "card_data.yaml")
    monkeypatch.setattr(module, "load_yaml_data", lambda path: {
        "Braids, Cabal Minion": {"add": ["Silence", "Silence"]},
        "Ayara, First of Locthwain": {"add": ["Silence"]},
    })
    assert detector._get_needed_decks() == {"silence": ["Braids", "Ayara"]}


def test_staples_failure_does_not_poison_cache(monkeypatch, tmp_path):
    monkeypatch.setattr(module.MTGDipDetector, "_fast_harvest", lambda self, url, found: False)
    detector = module.MTGDipDetector(cache_dir=tmp_path / "cache", output_dir=tmp_path / "out")
    assert detector._get_staples() == (set(), set())
    assert not (tmp_path / "cache" / "staple_cache.json").exists()


def test_failed_download_does_not_cache_partial_file(monkeypatch, tmp_path):
    detector = module.MTGDipDetector(cache_dir=tmp_path / "cache", output_dir=tmp_path / "out")

    class BadResponse:
        def raise_for_status(self):
            raise module.requests.HTTPError("404")

    monkeypatch.setattr(detector.session, "get", lambda *args, **kwargs: BadResponse())
    with pytest.raises(module.requests.HTTPError):
        detector._get_json("https://example.com", "Broken")
    assert not list((tmp_path / "cache").glob("Broken*"))
