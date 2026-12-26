import json

import magic_game_scripts.mtg_deck_changes as module
import yaml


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
    card_data = tmp_path / "mtg_scanner_cache" / "card_data.yaml"
    card_data.write_text(
        "keep_cards:\n  all: []\n  decks: {}\nexcluded_cards: []\n"
        "needed_cards:\n- Stale Card\npurchase_targets: []\n",
        encoding="utf-8",
    )

    assert module.main([], base_dir=str(tmp_path)) == 0

    assert yaml.safe_load(card_data.read_text(encoding="utf-8"))["needed_cards"] == ["New Card"]
    assert (tmp_path / "mtg_scanner_cache" / "deck_changes.json").exists()
    assert "Add (1): New Card" in capsys.readouterr().out


def test_owned_enough_targets_are_excluded_from_needed_cards(tmp_path):
    card_data = tmp_path / "card_data.yaml"
    module.save_card_data({
        "needed_cards": ["Owned Enough Card", "Price-Limited Card"],
        "purchase_targets": [
            {"name": "Owned Enough Card", "owned_enough": False},
            {"name": "Price-Limited Card", "max_price": 7.0, "owned_enough": False},
        ],
    }, card_data)

    targets = module.load_purchase_targets(card_data)
    targets[0]["owned_enough"] = True
    module.save_purchase_targets(targets, card_data)

    assert module.load_needed_cards(card_data) == ["Price-Limited Card"]
    assert module.save_needed_cards(["Owned Enough Card", "Price-Limited Card"], card_data) == [
        "Price-Limited Card"
    ]


def test_compare_reports_basics_removed_from_recommendation():
    adds, cuts, basics, deferred = module.compare(
        {"swamp": ("Swamp", 3)},
        {"swamp": ("Swamp", 5), "plains": ("Plains", 2), "mountain": ("Mountain", 1)},
    )
    assert adds == []
    assert cuts == []
    assert basics == [("Mountain", 1, 0), ("Plains", 2, 0), ("Swamp", 5, 3)]
    assert deferred == []


def test_compare_caps_adds_to_slots_freed_with_keep_cards():
    recommended = {
        "swamp": ("Swamp", 4),
        "new a": ("New A", 1),
        "new b": ("New B", 1),
        "new c": ("New C", 1),
        "shared": ("Shared", 1),
    }
    current = {
        "swamp": ("Swamp", 5),
        "old a": ("Old A", 1),
        "kept": ("Kept", 1),
        "shared": ("Shared", 1),
    }
    adds, cuts, basics, deferred = module.compare(
        recommended, current, keep={module.normalize("Kept")}
    )
    assert adds == ["New A", "New B"]
    assert cuts == ["Old A"]
    assert basics == [("Swamp", 5, 4)]
    assert deferred == ["New C"]
    # Add count matches cut count plus net basic land reductions.
    assert len(adds) == len(cuts) - sum(want - have for _, have, want in basics)


def test_build_changes_matches_add_and_cut_counts_with_keep_cards(tmp_path):
    decks = tmp_path / "moxfield_cache" / "decks"
    cache = tmp_path / "mtg_scanner_cache"
    decks.mkdir(parents=True)
    cache.mkdir()
    (decks / "test.txt").write_text(
        "1 Test Commander (SLD) 1\n1 Old Card (M20) 1\n1 Kept Card (M20) 1\n"
        "1 Shared Card (M20) 1\n5 Swamp (M20) 1\n",
        encoding="utf-8",
    )
    (cache / "recommended_decks.json").write_text(json.dumps({
        "Test Commander|None": {
            "commander": "Test Commander",
            "bracket": None,
            "updated": "2999-01-01T00:00:00",
            "deck": {
                "Commander": ["1 Test Commander"],
                "Creature": [
                    "1 New Card A", "1 New Card B", "1 New Card C", "1 Shared Card",
                ],
                "Land": ["4 Swamp"],
            },
        }
    }), encoding="utf-8")
    keep = {"*": {module.normalize("Kept Card")}}

    change = module.build_changes(
        str(cache / "recommended_decks.json"), str(decks), keep
    )["Test Commander"]

    assert change["cut"] == ["Old Card"]
    assert change["basics"] == [{"name": "Swamp", "have": 5, "want": 4}]
    assert change["add"] == ["New Card A", "New Card B"]
    assert change["deferred_adds"] == ["New Card C"]
    assert len(change["add"]) == len(change["cut"]) + 1  # +1 Swamp cut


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


def test_load_keep_cards_reads_central_card_data_section(tmp_path):
    card_data = tmp_path / "card_data.yaml"
    card_data.write_text(
        "keep_cards:\n  all:\n  - Sol Ring\n  decks:\n    edgar:\n    - Silence\n",
        encoding="utf-8",
    )

    keep = module.load_keep_cards(str(card_data))

    assert "sol ring" in keep["*"]
    assert "silence" in keep["edgar"]
