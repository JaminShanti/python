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
