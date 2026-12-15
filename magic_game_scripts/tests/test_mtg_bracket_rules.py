import importlib.util
from pathlib import Path


def load_module():
    path = Path(__file__).resolve().parents[1] / "mtg_bracket_rules.py"
    spec = importlib.util.spec_from_file_location("mtg_bracket_rules", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def make_auditor(module, tmp_path):
    (tmp_path / "commander_rules.yaml").write_text(
        "game_changers:\n  add: [Entomb, Mox Opal]\n  remove: [Biorhythm]\n"
        "permanent_fast_mana: [Mox Opal]\n"
        "banned: [Jeweled Lotus]\n",
        encoding="utf-8",
    )
    return module.BracketAuditor(str(tmp_path))


def test_bracket_2_flags_only_official_restrictions(tmp_path):
    module = load_module()
    auditor = make_auditor(module, tmp_path)
    found = dict(auditor.violations(["Entomb", "Lotus Petal", "Yawgmoth's Will", "Sol Ring"], 2))
    assert "Game Changer" in found["Entomb"]
    assert set(found) == {"Entomb"}


def test_bracket_3_blocks_fast_mana_but_allows_other_game_changers(tmp_path):
    module = load_module()
    auditor = make_auditor(module, tmp_path)
    found = dict(auditor.violations(["Entomb", "Mox Opal"], 3))
    assert "Entomb" not in found
    assert "Fast Mana" in found["Mox Opal"]


def test_bracket_5_has_no_game_changer_limit_and_banned_cards_always_flag(tmp_path):
    module = load_module()
    auditor = make_auditor(module, tmp_path)
    assert auditor.violations(["Entomb", "Mox Opal"], 5) == []
    assert dict(auditor.violations(["Jeweled Lotus"], 5)) == {"Jeweled Lotus": "Banned in Commander"}
