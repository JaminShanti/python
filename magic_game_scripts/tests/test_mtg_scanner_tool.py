from magic_game_scripts import mtg_scanner_tool as module
from pathlib import Path
import pytest
import yaml

def test_imports():
    assert module is not None


def test_default_cache_is_script_relative(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("CACHE_ROOT", raising=False)
    monkeypatch.setattr(module.MTGDeckScanner, "_fetch_game_changers", lambda self: set())
    monkeypatch.setattr(module.MTGDeckScanner, "_load_config_urls", lambda self: [])
    monkeypatch.setattr(module.MTGDeckScanner, "_load_exclusions", lambda self: {})
    monkeypatch.setattr(module.MTGDeckScanner, "_load_cache", lambda self, *args, **kwargs: {})
    scanner = module.MTGDeckScanner()
    assert Path(scanner.cache_dir) == Path(module.__file__).resolve().parent / "mtg_scanner_cache"


def test_cache_root_override(monkeypatch, tmp_path):
    monkeypatch.setenv("CACHE_ROOT", str(tmp_path))
    monkeypatch.setattr(module.MTGDeckScanner, "_fetch_game_changers", lambda self: set())
    scanner = module.MTGDeckScanner()
    assert Path(scanner.cache_dir) == tmp_path / "mtg_scanner_cache"


def test_load_exclusions_from_shared_card_data(monkeypatch, tmp_path):
    monkeypatch.setattr(module.MTGDeckScanner, "_fetch_game_changers", lambda self: set())
    scanner = module.MTGDeckScanner(cache_dir=str(tmp_path))
    card_data = Path(scanner.cache_dir) / "card_data.yaml"
    card_data.write_text(
        "excluded_cards:\n- 'Tundra -> Hallowed Fountain'\n"
        "- 'Scheming Symmetry # price watch'\n- Sol Ring\n",
        encoding="utf-8",
    )

    assert scanner._load_exclusions() == {
        "tundra": "Hallowed Fountain", "scheming symmetry": None, "sol ring": None
    }


def test_loads_too_expensive_cards_as_exclusions(monkeypatch, tmp_path):
    monkeypatch.setattr(module.MTGDeckScanner, "_fetch_game_changers", lambda self: set())
    scanner = module.MTGDeckScanner(cache_dir=str(tmp_path))
    card_data = Path(scanner.cache_dir) / "card_data.yaml"
    card_data.write_text(
        "too_expensive_cards:\n- Gaea's Cradle\nexcluded_cards:\n- Sol Ring\n",
        encoding="utf-8",
    )

    assert scanner._load_exclusions() == {
        "gaea's cradle": None, "sol ring": None
    }


def test_ranked_cards_prefers_permanents_on_ties(monkeypatch, tmp_path):
    from collections import Counter
    monkeypatch.setattr(module.MTGDeckScanner, "_fetch_game_changers", lambda self: set())
    monkeypatch.setattr(module.MTGDeckScanner, "_load_cache", lambda self, *a, **k: {})
    scanner = module.MTGDeckScanner(cache_dir=str(tmp_path))
    types = {"Top": "Instant", "Pot": "Enchantment", "Pop": "Sorcery", "Low": "Instant"}
    monkeypatch.setattr(scanner, "get_scryfall_data", lambda n: (n, types[n], True, False))

    counter = Counter({"Top": 9, "Pop": 5, "Pot": 5, "Low": 1})

    assert [c for c, _ in scanner._ranked_cards(counter)] == ["Top", "Pot", "Pop", "Low"]


def test_two_card_combo_drops_both_pieces_and_refills(monkeypatch, tmp_path):
    from collections import Counter
    monkeypatch.setattr(module.MTGDeckScanner, "_fetch_game_changers", lambda self: set())
    monkeypatch.setattr(module.MTGDeckScanner, "_load_cache", lambda self, *a, **k: {})
    scanner = module.MTGDeckScanner(cache_dir=str(tmp_path))
    monkeypatch.setattr(scanner, "get_scryfall_data", lambda n: (n, "Creature", True, False))

    class FakeAuditor:
        def __init__(self, cache_dir):
            pass

        def two_card_combos(self, commander, names):
            return [("Onyx", "Smog")] if "Onyx" in names and "Smog" in names else []

    monkeypatch.setattr(module.bracket_rules, "BracketAuditor", FakeAuditor)
    counter = Counter({"Onyx": 20, "Smog": 5, "Filler": 3, "Extra": 2})
    pool = ["Onyx", "Smog"]

    scanner._resolve_two_card_combos(pool, counter, "Cmdr", 3, 3, 0, 2)

    assert pool == ["Filler", "Extra"]
    assert {"onyx", "smog"} <= scanner._combo_blocked


def test_topdeck_url_cache_expires_after_seven_days(monkeypatch, tmp_path):
    cache_loads = []
    monkeypatch.setattr(module.MTGDeckScanner, "_fetch_game_changers", lambda self: set())
    monkeypatch.setattr(
        module.MTGDeckScanner, "_load_cache",
        lambda self, path, ttl_seconds=None: cache_loads.append((path, ttl_seconds)) or {},
    )

    scanner = module.MTGDeckScanner(cache_dir=str(tmp_path))

    assert (scanner.urls_cache_file, 7 * 86400) in cache_loads


def test_main_enables_debug_from_command_line(monkeypatch):
    instances = []

    class FakeScanner:
        def __init__(self, debug):
            self.debug = debug
            self.ran = False
            instances.append(self)

        def run(self):
            self.ran = True

    monkeypatch.setattr(module, "MTGDeckScanner", FakeScanner)

    module.main(["--debug"])

    assert instances[0].debug is True
    assert instances[0].ran is True


def test_main_disables_debug_by_default(monkeypatch):
    instances = []

    class FakeScanner:
        def __init__(self, debug):
            instances.append(debug)

        def run(self):
            pass

    monkeypatch.setattr(module, "MTGDeckScanner", FakeScanner)

    module.main([])

    assert instances == [False]


class ClipboardPage:
    def __init__(self, clipboard_text, fail_first_navigation=False):
        self.clipboard_text = clipboard_text
        self.fail_first_navigation = fail_first_navigation
        self.navigation_count = 0

    @property
    def first(self):
        return self

    def goto(self, url, wait_until, timeout):
        self.navigation_count += 1
        if self.fail_first_navigation and self.navigation_count == 1:
            raise TimeoutError("simulated navigation timeout")

    def wait_for_timeout(self, timeout):
        pass

    def get_by_text(self, text, exact):
        return self

    def count(self):
        return 1

    def is_visible(self):
        return True

    def wait_for(self, state, timeout):
        pass

    def click(self):
        pass

    def evaluate(self, script):
        return self.clipboard_text


def create_deck_scraper(debug=False):
    return module.TopDeckDeckScraper({}, "unused", lambda cache, path: None, debug=debug)


def test_scrape_deck_data_counts_quantity_and_plain_name_lines(capsys):
    clipboard = "\n".join(
        ["Commander:", *["Lightning Bolt (M21) 199" for _ in range(97)],
         "1x Island", "1 Forest"]
    )

    cards, basics = create_deck_scraper().scrape_deck_data(ClipboardPage(clipboard), "deck-url")

    assert cards == ["Lightning Bolt"]
    assert basics["island"] == 1
    assert basics["forest"] == 1
    assert "Rejected incomplete deck" not in capsys.readouterr().out


def test_scrape_deck_data_reports_incomplete_deck(capsys):
    clipboard = "\n".join(["Lightning Bolt" for _ in range(98)])

    cards, basics = create_deck_scraper(debug=True).scrape_deck_data(ClipboardPage(clipboard), "deck-url")

    assert cards == []
    assert sum(basics.values()) == 0
    assert "parsed 98 cards across 98 card lines" in capsys.readouterr().out


def test_scrape_deck_data_caches_incomplete_deck_temporarily():
    clipboard = "\n".join(["Lightning Bolt" for _ in range(98)])
    scraper = create_deck_scraper()
    page = ClipboardPage(clipboard)

    scraper.scrape_deck_data(page, "deck-url")
    cards, basics = scraper.scrape_deck_data(page, "deck-url")

    assert cards == []
    assert sum(basics.values()) == 0
    assert page.navigation_count == 1
    assert len(scraper.deck_cache["deck-url"]) == 3


def test_scrape_deck_data_retries_expired_incomplete_cache():
    clipboard = "\n".join(["Lightning Bolt" for _ in range(99)])
    scraper = create_deck_scraper()
    scraper.deck_cache["deck-url"] = (
        [],
        scraper._empty_basic_counts(),
        0,
    )
    page = ClipboardPage(clipboard)

    cards, _ = scraper.scrape_deck_data(page, "deck-url")

    assert cards == ["Lightning Bolt"]
    assert page.navigation_count == 1
    assert len(scraper.deck_cache["deck-url"]) == 4


def test_scrape_deck_data_hides_diagnostics_when_debug_is_disabled(capsys):
    clipboard = "\n".join(["Lightning Bolt" for _ in range(98)])

    create_deck_scraper().scrape_deck_data(ClipboardPage(clipboard), "deck-url")

    assert "[DEBUG]" not in capsys.readouterr().out


def test_scrape_deck_data_retries_timed_out_navigation():
    clipboard = "\n".join(["Lightning Bolt" for _ in range(99)])
    page = ClipboardPage(clipboard, fail_first_navigation=True)

    cards, _ = create_deck_scraper().scrape_deck_data(page, "deck-url")

    assert cards == ["Lightning Bolt"]
    assert page.navigation_count == 2


def test_scrape_deck_data_rejects_implausible_basic_land_count(capsys):
    clipboard = "\n".join(["1 Braids, Arisen Nightmare", "99 Swamp"])

    cards, basics = create_deck_scraper(debug=True).scrape_deck_data(ClipboardPage(clipboard), "deck-url")

    assert cards == []
    assert sum(basics.values()) == 0
    assert "Rejected malformed deck" in capsys.readouterr().out


def test_scrape_deck_data_discards_malformed_cached_deck():
    clipboard = "\n".join(["1 Lightning Bolt" for _ in range(99)])
    scraper = create_deck_scraper()
    scraper.deck_cache["deck-url"] = (
        [],
        {"mountain": 0, "forest": 0, "plains": 0, "island": 0, "swamp": 99, "wastes": 0},
    )

    cards, _ = scraper.scrape_deck_data(ClipboardPage(clipboard), "deck-url")

    assert cards == ["Lightning Bolt"]


def test_scrape_deck_data_preserves_names_starting_with_x():
    clipboard = "\n".join(
        ["1 Xorn", "1 x Xantcha, Sleeper Agent", "1x Xenagos, God of Revels",
         "1 X Xyris, the Writhing Storm", "95 Island"]
    )
    clipboard = clipboard.replace("95 Island", "35 Island\n64 Lightning Bolt")
    scraper = create_deck_scraper()

    cards, basics = scraper.scrape_deck_data(ClipboardPage(clipboard), "deck-url")

    assert set(cards) == {"Xorn", "Xantcha, Sleeper Agent", "Xenagos, God of Revels",
                          "Xyris, the Writhing Storm", "Lightning Bolt"}
    assert basics["island"] == 35


def test_scrape_deck_data_refreshes_old_cache_and_reuses_fixed_entry():
    scraper = create_deck_scraper()
    scraper.deck_cache["deck-url"] = (["orn"], scraper._empty_basic_counts())
    page = ClipboardPage("1 Xorn\n98 Lightning Bolt")

    cards, _ = scraper.scrape_deck_data(page, "deck-url")
    cached_cards, _ = scraper.scrape_deck_data(page, "deck-url")

    assert set(cards) == {"Xorn", "Lightning Bolt"}
    assert set(cached_cards) == set(cards)
    assert page.navigation_count == 1
    assert scraper.deck_cache["deck-url"][3] == scraper.CACHE_VERSION


def test_recent_search_counts_usable_decks_and_reuses_attempts(capsys):
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.debug = False
    searches = []
    calls = []

    def get_urls(page, url):
        query = module.parse_qsl(module.urlparse(url).query)
        searches.append(dict(query))
        if len(searches) == 1:
            return [f"deck-{i}" for i in range(31)]
        return [f"deck-{i}" for i in range(35)]

    class Scraper:
        def scrape_deck_data(self, page, url):
            calls.append(url)
            if url in {"deck-0", "deck-1"}:
                return [], {}
            return [url], {}

    scanner.get_topdeck_urls = get_urls
    scanner.deck_scraper = Scraper()
    urls, valid = scanner._select_recent_decks(
        None, "https://example.com/commander/Test?timePeriod=ALL_TIME&minEventSize=0&standing=top"
    )

    assert searches == [
        {"standing": "top", "timePeriod": "THREE_MONTHS", "minEventSize": "50"},
        {"standing": "top", "timePeriod": "THREE_MONTHS", "minEventSize": "30"},
    ]
    assert len(urls) == 35
    assert len(valid) == 30
    assert len(calls) == len(set(calls)) == 32
    output = capsys.readouterr().out
    assert "THREE_MONTHS, 50+ players: 29/31 usable decklists" in output
    assert "Processing deck" not in output
    assert "expanding search criteria" not in output


def test_recent_search_keeps_identical_decks_from_separate_entries():
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.debug = False
    searches = []
    scanner.get_topdeck_urls = lambda page, url: searches.append(url) or [str(i) for i in range(30)]

    class Scraper:
        def scrape_deck_data(self, page, url):
            return ["shared", "other"], {"swamp": 2}

    scanner.deck_scraper = Scraper()
    urls, valid = scanner._select_recent_decks(None, "https://example.com/commander/Test")

    assert len(searches) == 1
    assert len(urls) == len(valid) == 30


def test_recent_search_stops_at_first_sufficient_window():
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.debug = False
    searches = []
    scanner.get_topdeck_urls = lambda page, url: searches.append(url) or [str(i) for i in range(30)]

    class Scraper:
        def scrape_deck_data(self, page, url):
            return [url], {}

    scanner.deck_scraper = Scraper()
    urls, valid = scanner._select_recent_decks(
        None, "https://example.com/commander/Test?timePeriod=ONE_YEAR"
    )

    assert len(searches) == 1
    assert "timePeriod=THREE_MONTHS" in searches[0]
    assert len(urls) == len(valid) == 30


def test_recent_search_warns_when_maximum_range_is_insufficient(capsys):
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.debug = False
    searches = []
    scanner.get_topdeck_urls = lambda page, url: searches.append(url) or ["deck"]

    class Scraper:
        def scrape_deck_data(self, page, url):
            return ["card"], {}

    scanner.deck_scraper = Scraper()
    urls, valid = scanner._select_recent_decks(None, "https://example.com/commander/Test")

    assert len(searches) == 10
    assert "timePeriod=ALL_TIME" in searches[-1]
    assert len(urls) == len(valid) == 1
    assert "Warning: Only 1 usable decklists" in capsys.readouterr().out


def test_recent_search_debug_reports_individual_decks(capsys):
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.debug = True
    scanner.get_topdeck_urls = lambda page, url: [str(i) for i in range(30)]

    class Scraper:
        def scrape_deck_data(self, page, url):
            return [url], {}

    scanner.deck_scraper = Scraper()
    scanner._select_recent_decks(None, "https://example.com/commander/Test")

    assert "[DEBUG] Processing deck 30/30." in capsys.readouterr().out


@pytest.mark.parametrize(
    ("source_lands", "target_lands"),
    [(24, 28), (26, 28), (27, 28), (28, 28), (31, 31), (32, 31), (36, 31)],
)
def test_analyze_commander_bounds_data_driven_land_target(capsys, tmp_path, source_lands, target_lands):
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.type_order = ["Commander", "Creature", "Artifact", "Enchantment",
                          "Instant", "Sorcery", "Planeswalker", "Land"]
    scanner.type_hierarchy = ("Land", "Creature", "Artifact", "Enchantment",
                              "Instant", "Sorcery", "Planeswalker")
    scanner.ui_noise = list(scanner.type_hierarchy)
    scanner.excluded_cards = {}
    scanner.min_percentage = 0.2
    scanner.debug = False
    scanner._scryfall_cache_dirty = 0
    scanner.snapshot_file = str(tmp_path / "snapshots.yaml")
    cards = ([f"Land {i}" for i in range(source_lands)] + [f"Instant {i}" for i in range(14)]
             + [f"Creature {i}" for i in range(99 - source_lands - 14)])
    alternative = cards[:-10] + [f"Creature Alternative {i}" for i in range(10)]
    scanner._select_recent_decks = lambda page, url: (
        [str(i) for i in range(30)], [(cards, {}) for _ in range(29)] + [(alternative, {})]
    )
    scanner.get_scryfall_data = lambda card: (card, card.split(" ")[0], True, False)

    scanner.analyze_commander(None, "https://example.com/commander/Test")

    output = capsys.readouterr().out
    assert "Using 30 of 30 decklists" in output
    assert f"Targeting: {target_lands} Lands (source median: {source_lands}) | 14-16 Instants" in output
    assert "### Instant (14)" in output
    assert f"### Land ({target_lands})" in output
    assert sum(map(int, module.re.findall(r"^### \w+ \((\d+)\)$", output, module.re.MULTILINE))) == 100


def test_analyze_commander_keeps_nonbasic_lands_when_basics_fill_target(capsys, tmp_path):
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.type_order = ["Commander", "Creature", "Artifact", "Enchantment",
                          "Instant", "Sorcery", "Planeswalker", "Land"]
    scanner.type_hierarchy = ("Land", "Creature", "Artifact", "Enchantment",
                              "Instant", "Sorcery", "Planeswalker")
    scanner.ui_noise = list(scanner.type_hierarchy)
    scanner.excluded_cards = {}
    scanner.min_percentage = 0.2
    scanner.debug = False
    scanner._scryfall_cache_dirty = 0
    scanner.snapshot_file = str(tmp_path / "snapshots.yaml")
    cards = ([f"Land {i}" for i in range(6)] + [f"Instant {i}" for i in range(8)]
             + [f"Creature {i}" for i in range(55)])
    scanner._select_recent_decks = lambda page, url: (
        ["deck"] * 4, [(cards, {"swamp": 30})] * 4
    )
    scanner.get_scryfall_data = lambda card: (card, card.split(" ")[0], True, False)

    scanner.analyze_commander(None, "https://example.com/commander/Test")

    output = capsys.readouterr().out
    assert "### Land (31)" in output
    assert "25 Swamp" in output
    assert "1 Land 0" in output
    saved = yaml.safe_load((tmp_path / "recommended_decks.yaml").read_text(encoding="utf-8"))
    assert "25 Swamp" in saved["Test|5"]["deck"]["Land"]


def test_analyze_commander_warns_instead_of_overfilling_lands(capsys, tmp_path):
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.type_order = ["Commander", "Creature", "Artifact", "Enchantment",
                          "Instant", "Sorcery", "Planeswalker", "Land"]
    scanner.type_hierarchy = ("Land", "Creature", "Artifact", "Enchantment",
                              "Instant", "Sorcery", "Planeswalker")
    scanner.ui_noise = list(scanner.type_hierarchy)
    scanner.excluded_cards = {}
    scanner.min_percentage = 0.2
    scanner.debug = False
    scanner._scryfall_cache_dirty = 0
    scanner.snapshot_file = str(tmp_path / "snapshots.yaml")
    cards = [f"Land {i}" for i in range(28)] + ["Creature 1"]
    scanner._select_recent_decks = lambda page, url: (
        ["deck"], [(cards, {})]
    )
    scanner.get_scryfall_data = lambda card: (card, card.split(" ")[0], True, False)

    scanner.analyze_commander(None, "https://example.com/commander/Test")

    output = capsys.readouterr().out
    assert "### Land (28)" in output
    assert "Warning: Could not build a complete deck within the land range: 30 cards, 28 lands." in output


def test_auto_scroll_stops_after_maximum_attempts(capsys):
    class GrowingPage:
        def __init__(self):
            self.scrolls = 0

        @property
        def first(self):
            return self

        def locator(self, selector):
            return self

        def count(self):
            return 0

        def evaluate(self, script):
            if script.startswith("window.scrollTo"):
                self.scrolls += 1
                return None
            return self.scrolls

        def wait_for_timeout(self, timeout):
            pass

    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    page = GrowingPage()

    scanner.auto_scroll_to_bottom(page, max_scrolls=3)

    assert page.scrolls == 3
    assert "reached its 3-step limit" in capsys.readouterr().out


def test_find_new_cards_reports_additions_after_first_run(monkeypatch, tmp_path):
    monkeypatch.setenv("CACHE_ROOT", str(tmp_path))
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.snapshot_file = str(tmp_path / "snapshots.yaml")

    first = {"Creature": ["1 Old Card"], "Land": ["1 Forest"]}
    assert scanner._find_new_cards("Cmdr|None", first) is None

    second = {"Creature": ["1 Old Card", "1 New Card"], "Land": ["1 Forest"]}
    assert scanner._find_new_cards("Cmdr|None", second) == [("New Card", "Creature")]
    assert scanner._find_new_cards("Cmdr|None", second) == []


def _make_bare_scanner(tmp_path, interaction_map, min_interaction=12):
    scanner = module.MTGDeckScanner.__new__(module.MTGDeckScanner)
    scanner.cache_dir = str(tmp_path)
    scanner.card_data_file = str(tmp_path / "card_data.yaml")
    scanner.snapshot_file = str(tmp_path / "snapshots.yaml")
    scanner.type_order = [
        "Commander", "Creature", "Artifact", "Enchantment",
        "Instant", "Sorcery", "Planeswalker", "Land",
    ]
    scanner.type_hierarchy = (
        "Land", "Creature", "Artifact", "Enchantment",
        "Instant", "Sorcery", "Planeswalker",
    )
    scanner.ui_noise = list(scanner.type_hierarchy)
    scanner.excluded_cards = {}
    scanner.rules = {"avoid_below_4": set(), "avoid_below_5": set(), "banned": set(), "unbanned": set()}
    scanner.min_percentage = 0.2
    scanner.min_interaction = min_interaction
    scanner.debug = False
    scanner._scryfall_cache_dirty = 0
    scanner._selected_pool = []
    scanner._combo_blocked = set()

    class StubClassifier:
        def prefetch(self, names):
            pass

        def classify(self, name):
            return interaction_map.get(name, ())

        def backfill_priority(self, name, bracket):
            roles = set(interaction_map.get(name, ()))
            if name.startswith("SlowWipe") and str(bracket) in ("4", "5"):
                return (1, 1, 1)
            return (0, 0 if "counterspell" in roles else 1, 0)

    scanner.interaction_classifier = StubClassifier()
    return scanner


def test_analyze_commander_backfills_interaction_to_fallback_of_12(capsys, tmp_path):
    interaction_map = {f"Counter {i}": ("counterspell",) for i in range(12)}
    scanner = _make_bare_scanner(tmp_path, interaction_map, min_interaction=12)

    base_cards = (
        [f"Land {i}" for i in range(28)]
        + [f"Counter {i}" for i in range(6)]
        + [f"Ritual {i}" for i in range(10)]
        + [f"Creature {i}" for i in range(55)]
    )
    # Alternative decks bring in 6 extra less-popular interaction cards (total 12 available)
    alt_cards = base_cards[:-6] + [f"Counter {i}" for i in range(6, 12)]
    decks = [(base_cards, {}) for _ in range(20)] + [(alt_cards, {}) for _ in range(10)]
    scanner._select_recent_decks = lambda page, url: ([str(i) for i in range(30)], decks)

    def scry(card):
        if card.startswith("Land "):
            return (card, "Land", True, False, None)
        if card.startswith("Counter ") or card.startswith("Ritual "):
            return (card, "Instant", True, False, None)
        return (card, "Creature", True, False, None)

    scanner.get_scryfall_data = scry
    scanner.analyze_commander(None, "https://example.com/commander/Test")

    output = capsys.readouterr().out
    assert "12+ Interaction (source median: 6, fallback: 12)" in output
    assert "Interaction: 12/12 target" in output
    assert sum(map(int, module.re.findall(r"^### \w+ \((\d+)\)$", output, module.re.MULTILINE))) == 100


def test_analyze_commander_tracks_source_interaction_above_fallback(capsys, tmp_path):
    interaction_map = {f"Answer {i}": ("spot_removal",) for i in range(18)}
    scanner = _make_bare_scanner(tmp_path, interaction_map, min_interaction=12)

    deck_a = (
        [f"Land {i}" for i in range(28)]
        + [f"Answer {i}" for i in range(16)]
        + [f"Creature {i}" for i in range(55)]
    )
    deck_b = deck_a[:-2] + ["Answer 16", "Answer 17"]
    decks = [(deck_a, {}) for _ in range(16)] + [(deck_b, {}) for _ in range(14)]
    scanner._select_recent_decks = lambda page, url: ([str(i) for i in range(30)], decks)

    def scry(card):
        if card.startswith("Land "):
            return (card, "Land", True, False, None)
        if card.startswith("Answer "):
            return (card, "Instant", True, False, None)
        return (card, "Creature", True, False, None)

    scanner.get_scryfall_data = scry
    scanner.analyze_commander(None, "https://example.com/commander/Test")

    output = capsys.readouterr().out
    assert "16+ Interaction (source median: 16)" in output
    assert "Interaction: 17/16 target" in output
    assert sum(map(int, module.re.findall(r"^### \w+ \((\d+)\)$", output, module.re.MULTILINE))) == 100


def test_pass_4b_deprioritizes_slow_wipe_in_bracket_5(capsys, tmp_path):
    interaction_map = {
        **{f"Core {i}": ("spot_removal",) for i in range(11)},
        "SlowWipe 1": ("board_wipe",),
        "CheapCounter 1": ("counterspell",),
    }
    scanner = _make_bare_scanner(tmp_path, interaction_map, min_interaction=12)

    core = (
        [f"Land {i}" for i in range(28)]
        + [f"Core {i}" for i in range(11)]
        + [f"Creature {i}" for i in range(60)]
    )
    with_wipe = core[:-1] + ["SlowWipe 1"]
    with_counter = core[:-1] + ["CheapCounter 1"]
    # SlowWipe appears in more decks than CheapCounter, but Bracket 5 prefers cheap stack interaction.
    decks = (
        [(core, {}) for _ in range(10)]
        + [(with_wipe, {}) for _ in range(6)]
        + [(with_counter, {}) for _ in range(4)]
    )
    scanner._select_recent_decks = lambda page, url: ([str(i) for i in range(20)], decks)

    def scry(card):
        if card.startswith("Land "):
            return (card, "Land", True, False, None)
        if card.startswith("SlowWipe"):
            return (card, "Sorcery", True, False, None)
        if card.startswith("CheapCounter") or card.startswith("Core "):
            return (card, "Instant", True, False, None)
        return (card, "Creature", True, False, None)

    scanner.get_scryfall_data = scry
    scanner.analyze_commander(None, "https://example.com/commander/Test", bracket=5)

    output = capsys.readouterr().out
    assert "Interaction: 12/12 target" in output
    assert "1 CheapCounter 1" in output
    assert "1 SlowWipe 1" not in output


def test_pass_4b_swaps_utility_land_for_interaction_land(capsys, tmp_path):
    interaction_map = {
        **{f"Core {i}": ("spot_removal",) for i in range(11)},
        "ChannelLand 1": ("bounce",),
    }
    scanner = _make_bare_scanner(tmp_path, interaction_map, min_interaction=12)

    core = (
        [f"Land {i}" for i in range(28)]
        + [f"Core {i}" for i in range(11)]
        + [f"Creature {i}" for i in range(60)]
    )
    with_channel = core[:-1] + ["ChannelLand 1"]
    decks = [(core, {}) for _ in range(15)] + [(with_channel, {}) for _ in range(5)]
    scanner._select_recent_decks = lambda page, url: ([str(i) for i in range(20)], decks)

    def scry(card):
        if card.startswith("Land ") or card == "ChannelLand 1":
            return (card, "Land", True, False, None)
        if card.startswith("Core "):
            return (card, "Instant", True, False, None)
        return (card, "Creature", True, False, None)

    scanner.get_scryfall_data = scry
    scanner.analyze_commander(None, "https://example.com/commander/Test", bracket=5)

    output = capsys.readouterr().out
    assert "### Land (28)" in output
    assert "1 ChannelLand 1" in output
    assert "Interaction: 12/12 target" in output
    assert sum(map(int, module.re.findall(r"^### \w+ \((\d+)\)$", output, module.re.MULTILINE))) == 100


def test_keep_cards_does_not_cut_lands_before_nonland_interaction(capsys, tmp_path):
    cache_dir = tmp_path / "mtg_scanner_cache"
    decks_dir = tmp_path / "moxfield_cache" / "decks"
    cache_dir.mkdir()
    decks_dir.mkdir(parents=True)
    (cache_dir / "card_data.yaml").write_text(
        "keep_cards:\n  decks:\n    test:\n    - KeepCreature 1\n",
        encoding="utf-8",
    )
    (decks_dir / "test.txt").write_text(
        "1 Test\n1 KeepCreature 1\n",
        encoding="utf-8",
    )
    # Every spell in the deck is interaction, so keeping a creature must cut an
    # interaction creature rather than cutting a Land.
    interaction_map = {f"Answer {i}": ("spot_removal",) for i in range(71)}
    scanner = _make_bare_scanner(cache_dir, interaction_map, min_interaction=12)
    cards = [f"Land {i}" for i in range(28)] + [f"Answer {i}" for i in range(71)]
    scanner._select_recent_decks = lambda page, url: (["0"], [(cards, {})])

    def scry(card):
        if card.startswith("Land "):
            return (card, "Land", True, False, None)
        return (card, "Creature", True, False, None)

    scanner.get_scryfall_data = scry
    scanner.analyze_commander(None, "https://example.com/commander/Test")

    output = capsys.readouterr().out
    assert "### Land (28)" in output
    assert "1 KeepCreature 1" in output
    assert "Could not build a complete deck within the land range" not in output


def test_fetchable_safety_net_cuts_non_interaction_utility_land_first(capsys, tmp_path):
    interaction_map = {
        "InteractionLand": ("protection",),
        **{f"Spell {i}": ("spot_removal",) for i in range(12)},
    }
    scanner = _make_bare_scanner(tmp_path, interaction_map, min_interaction=12)
    # InteractionLand is at the end (less popular), PlainUtilLand is also a non-subtype utility land.
    cards = (
        [f"Forest {i}" for i in range(1)]
        + ["PlainUtilLand"]
        + ["InteractionLand"]
        + [f"Land {i}" for i in range(25)]
        + [f"Spell {i}" for i in range(12)]
        + [f"Creature {i}" for i in range(59)]
    )
    # Provide basic Forest count so fetchable target exceeds actual Forest lands and forces a swap.
    scanner._select_recent_decks = lambda page, url: (["0"], [(cards, {"forest": 2})])

    def scry(card):
        if card.startswith("Forest "):
            return (card, "Basic Land — Forest", True, False, None)
        if card == "Forest":
            return (card, "Basic Land — Forest", True, False, None)
        if card in ("PlainUtilLand", "InteractionLand") or card.startswith("Land "):
            return (card, "Land", True, False, None)
        if card.startswith("Spell "):
            return (card, "Instant", True, False, None)
        return (card, "Creature", True, False, None)

    scanner.get_scryfall_data = scry
    scanner.analyze_commander(None, "https://example.com/commander/Test")

    output = capsys.readouterr().out
    assert "1 InteractionLand" in output
    assert "Cut 'InteractionLand'" not in output


def test_popularity_ties_break_by_game_changer_category_priority(tmp_path):
    from collections import Counter

    scanner = _make_bare_scanner(tmp_path, {})
    scanner.game_changer_categories = {
        "combo piece": "combo",
        "tutor card": "tutor",
        "disruption card": "disruption",
        "fast mana card": "fastmana",
        "advantage card": "advantage",
    }
    scanner.get_scryfall_data = lambda n: (n, "Instant", True, False, None)
    tied = Counter({
        "combo piece": 5,
        "tutor card": 5,
        "disruption card": 5,
        "fast mana card": 5,
        "advantage card": 5,
        "plain card": 5,
    })
    ranked = [card for card, _ in scanner._ranked_cards(tied, bracket=5)]
    assert ranked == [
        "advantage card", "fast mana card", "disruption card",
        "tutor card", "combo piece", "plain card",
    ]
    # Permanent fast mana is not prioritized in brackets where it is forbidden.
    ranked_b3 = [card for card, _ in scanner._ranked_cards(tied, bracket=3)]
    assert ranked_b3.index("fast mana card") > ranked_b3.index("combo piece")
