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
    (cache / "recommended_decks.yaml").write_text(yaml.safe_dump({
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
    }, sort_keys=False), encoding="utf-8")


def test_build_changes_reports_adds_cuts_and_basics(tmp_path):
    write_fixture(tmp_path)

    changes = module.build_changes(
        str(tmp_path / "mtg_scanner_cache" / "recommended_decks.yaml"),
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
    assert yaml.safe_load(
        (tmp_path / "mtg_scanner_cache" / "deck_changes.yaml").read_text(encoding="utf-8")
    )["Test Commander"]["add"] == ["New Card"]
    assert "Add (1): New Card" in capsys.readouterr().out


def test_targets_removed_from_deck_changes_are_skipped(tmp_path):
    card_data = tmp_path / "card_data.yaml"
    module.save_card_data({
        "needed_cards": ["Dropped Card", "Kept Card"],
        "purchase_targets": [
            {"name": "Dropped Card", "max_price": 12.0, "source": "deck_changes"},
            {"name": "Kept Card", "max_price": 20.0, "source": "deck_changes"},
            {"name": "Old Manual Pick", "max_price": 8.0},
        ],
    }, card_data)

    needed = module.write_needed_cards({
        "Deck": {"add": ["Kept Card", "New Card"]}
    }, card_data)

    targets = {t["name"]: t for t in module.load_purchase_targets(card_data)}
    assert needed == ["Kept Card", "New Card"]
    assert targets["Dropped Card"]["skip_card"] is True
    assert targets["Dropped Card"]["skip_reason"] == "not_needed"
    assert targets["Dropped Card"]["max_price"] == 12.0
    assert targets["Old Manual Pick"]["skip_card"] is True
    assert targets["Old Manual Pick"]["skip_reason"] == "not_needed"
    assert targets["Old Manual Pick"]["max_price"] == 8.0
    assert targets["Kept Card"]["skip_card"] is False
    assert targets["New Card"]["source"] == "deck_changes"
    assert targets["New Card"]["skip_card"] is False


def test_explicit_user_skip_is_not_overridden(tmp_path):
    card_data = tmp_path / "card_data.yaml"
    module.save_card_data({
        "needed_cards": [],
        "purchase_targets": [{"name": "Kept Card", "max_price": 20.0, "skip_card": True}],
    }, card_data)

    module.write_needed_cards({"Deck": {"add": ["Kept Card"]}}, card_data)

    target = module.load_purchase_targets(card_data)[0]
    assert target["skip_card"] is True
    assert "skip_reason" not in target


def test_returning_deck_change_target_is_resumed(tmp_path):
    card_data = tmp_path / "card_data.yaml"
    module.save_card_data({
        "needed_cards": ["New Card"],
        "purchase_targets": [
            {"name": "Returning Card", "max_price": 9.0, "source": "deck_changes",
             "skip_card": True, "skip_reason": "not_needed"},
        ],
    }, card_data)

    module.write_needed_cards({"Deck": {"add": ["Returning Card"]}}, card_data)

    target = module.load_purchase_targets(card_data)[0]
    assert target["skip_card"] is False
    assert "skip_reason" not in target
    assert target["max_price"] == 9.0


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
    adds, cuts, basics = module.compare(
        {"swamp": ("Swamp", 3)},
        {"swamp": ("Swamp", 5), "plains": ("Plains", 2), "mountain": ("Mountain", 1)},
    )
    assert adds == []
    assert cuts == []
    assert basics == [("Mountain", 1, 0), ("Plains", 2, 0), ("Swamp", 5, 3)]


def test_compare_returns_candidate_adds_in_recommendation_order():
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
    adds, cuts, basics = module.compare(
        recommended, current, keep={module.normalize("Kept")}
    )
    assert adds == ["New A", "New B", "New C"]
    assert cuts == ["Old A"]
    assert basics == [("Swamp", 5, 4)]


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
    (cache / "recommended_decks.yaml").write_text(yaml.safe_dump({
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
    }, sort_keys=False), encoding="utf-8")
    keep = {"*": {module.normalize("Kept Card")}}

    change = module.build_changes(
        str(cache / "recommended_decks.yaml"), str(decks), keep
    )["Test Commander"]

    assert change["cut"] == ["Old Card"]
    assert change["basics"] == [{"name": "Swamp", "have": 5, "want": 4}]
    assert change["add"] == ["New Card A", "New Card B"]
    assert "deferred_adds" not in change
    assert len(change["add"]) == len(change["cut"]) + 1  # +1 Swamp cut


def test_keep_cards_are_not_cut(tmp_path):
    write_fixture(tmp_path)
    keep_file = tmp_path / "keep_cards.yaml"
    keep_file.write_text("decks:\n  test:\n    - old card\n", encoding="utf-8")

    changes = module.build_changes(
        str(tmp_path / "mtg_scanner_cache" / "recommended_decks.yaml"),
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
