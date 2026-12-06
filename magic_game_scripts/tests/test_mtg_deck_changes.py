import json

import magic_game_scripts.mtg_deck_changes as module


def write_fixture(base):
    decks = base / "moxfield_cache" / "decks"
    cache = base / "mtg_scanner_cache"
    decks.mkdir(parents=True)
    cache.mkdir()
    (decks / "test.txt").write_text(
        "1 Test Commander (SLD) 1\n1 Old Card (M20) 5 *F*\n1 Kept Card (M20) 6\n"
        "1 Fíli and Kíli, Joyous (LTR) 7\n9 Mountain (MDD) 298\n",
        encoding="utf-8",
    )
    (cache / "recommended_decks.json").write_text(json.dumps({
        "Test Commander|None": {
            "commander": "Test Commander",
            "bracket": None,
            "updated": "2999-01-01T00:00:00",
            "deck": {
                "Commander": ["1 Test Commander"],
                "Creature": ["1 Kept Card", "1 New Card *", "1 Fili and Kili, Joyous"],
                "Land": ["7 Mountain"],
            },
        }
    }), encoding="utf-8")


def test_build_changes_reports_adds_cuts_and_basics(tmp_path):
    write_fixture(tmp_path)

    changes = module.build_changes(
        str(tmp_path / "mtg_scanner_cache" / "recommended_decks.json"),
        str(tmp_path / "moxfield_cache" / "decks"),
    )["Test Commander"]

    assert changes["add"] == ["New Card"]
    assert changes["cut"] == ["Old Card"]
    assert changes["basics"] == [{"name": "Mountain", "have": 9, "want": 7}]
    assert changes["moxfield_older_than_scan"] is True


def test_main_rewrites_needed_cards_from_missing_cards(tmp_path, capsys):
    write_fixture(tmp_path)
    needed = tmp_path / "mtg_scanner_cache" / "needed_cards.txt"
    needed.write_text("1 Stale Card\n", encoding="utf-8")

    assert module.main([], base_dir=str(tmp_path)) == 0

    assert needed.read_text(encoding="utf-8") == "1 New Card\n"
    assert (tmp_path / "mtg_scanner_cache" / "deck_changes.json").exists()
    assert "Add (1): New Card" in capsys.readouterr().out


def test_keep_cards_are_not_cut(tmp_path):
    write_fixture(tmp_path)
    keep_file = tmp_path / "keep_cards.yaml"
    keep_file.write_text("decks:\n  test:\n    - old card\n", encoding="utf-8")

    changes = module.build_changes(
        str(tmp_path / "mtg_scanner_cache" / "recommended_decks.json"),
        str(tmp_path / "moxfield_cache" / "decks"),
        module.load_keep_cards(str(keep_file)),
    )["Test Commander"]

    assert changes["cut"] == []
