from magic_game_scripts import tcgplayer_variant_scanner as module
from magic_game_scripts.mtg_deck_changes import save_card_data


def make_scanner(tmp_path, **overrides):
    targets = overrides.pop("targets", [])
    card_data_path = tmp_path / "card_data.yaml"
    save_card_data({"purchase_targets": targets}, card_data_path)
    scanner = module.TCGplayerVariantScanner(
        cache_dir=str(tmp_path), card_data_path=card_data_path
    )
    scanner.config.update(overrides)
    return scanner


def test_evaluate_listing_totals_and_sku_type(tmp_path):
    s = make_scanner(tmp_path)
    card = {"name": "Sol Ring"}
    dedicated = {"productId": 1, "productName": "Sol Ring (Japanese)", "setName": "Promo", "marketPrice": 9.0}
    english = {"productId": 2, "productName": "Sol Ring", "setName": "Commander", "marketPrice": 1.5}
    listing = {"price": 5.0, "shippingPrice": 1.25, "language": "Japanese",
               "condition": "Near Mint Foil", "printing": "Foil"}

    row = s.evaluate_listing(card, dedicated, listing, 50)
    assert row["total_price"] == 6.25 and row["condition"] == "NM" and row["sku_type"] == "dedicated"
    row = s.evaluate_listing(card, english, listing, 50)
    assert row["sku_type"] == "english_page_foreign_listing"


def test_filters(tmp_path):
    s = make_scanner(tmp_path, include_english=False)
    product = {"productId": 2, "productName": "Sol Ring", "setName": "C"}
    base = {"price": 5, "shippingPrice": 0, "condition": "Near Mint", "language": "English"}
    assert s.evaluate_listing({"name": "Sol Ring"}, product, base, 50) is None
    assert s.evaluate_listing({"name": "Sol Ring"}, product, {**base, "language": "German", "condition": "Damaged"}, 50) is None
    assert s.evaluate_listing({"name": "Sol Ring"}, product, {**base, "language": "German"}, 4) is None
    assert s.evaluate_listing({"name": "Sol Ring"}, product, {**base, "language": "German"}, 50) is not None


def test_name_matching():
    m = module.TCGplayerVariantScanner._name_matches
    assert m("Sol Ring", "Sol Ring (Borderless)")
    assert m("Sol Ring", "Sol Ring - Foil Etched")
    assert not m("Sol Ring", "Solemn Simulacrum")
    assert not m("Black Market", "Black Market Connections")
    assert m("Agadeem's Awakening // Agadeem, the Undercrypt", "Agadeem's Awakening")
    assert m("Agadeem's Awakening // Agadeem, the Undercrypt", "Agadeem's Awakening (Extended Art)")
    assert m("Agadeem's Awakening", "Agadeem's Awakening // Agadeem, the Undercrypt")


def test_failed_requests_are_not_cached(tmp_path):
    s = make_scanner(tmp_path, treatment_keywords=[])
    s._post_json = lambda url, body, params=None: None

    assert s.discover_products("Sol Ring") == []
    assert "search::sol ring" not in s.cache

    assert s.fetch_listings(123) == []
    assert "listings::123" not in s.cache


def test_4xx_fails_fast_without_retry_or_browser(tmp_path):
    s = make_scanner(tmp_path, max_retries=4, use_browser_fallback=True)
    calls = []

    class FakeResp:
        status_code = 400

    s.session.post = lambda *a, **kw: (calls.append(1) or FakeResp())
    s._browser_post = lambda *a, **kw: (_ for _ in ()).throw(AssertionError("browser fallback should not run"))

    assert s._post_json("https://example.com", {}) is None
    assert len(calls) == 1


def test_product_language_chinese_suffix():
    p = module.TCGplayerVariantScanner._product_language
    langs = ["Japanese", "Chinese (S)", "Chinese (T)", "German"]
    assert p("Sol Ring (Chinese (S))", langs) == "Chinese (S)"
    assert p("Sol Ring - Chinese (T)", langs) == "Chinese (T)"
    assert p("Sol Ring (JP)", langs) == "Japanese"
    assert p("Germanium Ring", langs) is None


def test_cache_only_reads_without_network(tmp_path):
    s = make_scanner(tmp_path, treatment_keywords=[], targets=[
        {"name": "Sol Ring", "max_price": 50.0},
        {"name": "Unscanned Card", "max_price": 50.0},
    ])
    s._io(s.cache_path, write_data={
        "search::sol ring": [{"productId": 2.0, "productName": "Sol Ring", "setName": "Commander"}],
        "listings::2": [{"price": 3.0, "shippingPrice": 1.0, "language": "Japanese",
                         "condition": "Near Mint", "printing": "Normal"}],
    })
    s._post_json = lambda *a, **kw: (_ for _ in ()).throw(AssertionError("network call should not run"))

    rows = s.run(cache_only=True)
    assert len(rows) == 1
    assert rows[0]["card_name"] == "Sol Ring" and rows[0]["total_price"] == 4.0
    assert s.report_path.exists()


def test_owned_enough_targets_are_not_scanned(tmp_path):
    s = make_scanner(tmp_path, targets=[
        {"name": "Owned Card", "max_price": 50.0, "owned_enough": True},
        {"name": "Needed Card", "max_price": 50.0},
    ])
    scanned = []
    s.scan_card = lambda card: scanned.append(card["name"]) or []
    s.close = lambda: None

    s.run()

    assert scanned == ["Needed Card"]


def test_skipped_targets_are_not_scanned(tmp_path):
    s = make_scanner(tmp_path, targets=[
        {"name": "Removed Card", "max_price": 50.0, "skip_card": True,
         "skip_reason": "not_needed", "source": "deck_changes"},
        {"name": "Needed Card", "max_price": 50.0},
    ])
    scanned = []
    s.scan_card = lambda card: scanned.append(card["name"]) or []
    s.close = lambda: None

    s.run()

    assert scanned == ["Needed Card"]


def test_interactive_pick_and_quit_saves_state(tmp_path, monkeypatch):
    s = make_scanner(tmp_path, treatment_keywords=[], targets=[
        {"name": "Sol Ring", "max_price": 50.0},
        {"name": "Dark Ritual", "max_price": 50.0},
    ])
    s._io(s.cache_path, write_data={
        "search::sol ring": [{"productId": 2, "productName": "Sol Ring", "setName": "Commander"}],
        "listings::2": [{"price": 3.0, "shippingPrice": 1.0, "language": "Japanese",
                         "condition": "Near Mint", "printing": "Normal"}],
        "search::dark ritual": [{"productId": 3, "productName": "Dark Ritual", "setName": "Ice Age"}],
        "listings::3": [{"price": 2.0, "shippingPrice": 1.0, "language": "German",
                         "condition": "Lightly Played", "printing": "Normal"}],
    })
    answers = iter(["1", "q"])
    monkeypatch.setattr("builtins.input", lambda _: next(answers))

    selected = s.run(cache_only=True, interactive=True)
    assert len(selected) == 1
    assert selected[0]["card_name"] in {"Sol Ring", "Dark Ritual"}
    assert s.report_path.exists()
    state = s._io(s.state_path)
    assert state["processed_targets"] == [selected[0]["card_name"]]
    assert len(state["selected_rows"]) == 1


def test_interactive_state_drops_cards_no_longer_needed(tmp_path, monkeypatch):
    s = make_scanner(tmp_path, treatment_keywords=[], targets=[
        {"name": "Dropped Card", "max_price": 50.0, "skip_card": True,
         "skip_reason": "not_needed"},
        {"name": "Needed Card", "max_price": 50.0},
    ])
    s._io(s.cache_path, write_data={
        "search::needed card": [{"productId": 4, "productName": "Needed Card", "setName": "Commander"}],
        "listings::4": [{"price": 3.0, "shippingPrice": 1.0, "language": "Japanese",
                         "condition": "Near Mint", "printing": "Normal"}],
    })
    s._io(s.state_path, write_data={
        "processed_targets": ["Dropped Card"],
        "selected_rows": [{"card_name": "Dropped Card", "total_price": 9.0}],
    })
    monkeypatch.setattr("builtins.input", lambda _: "q")

    selected = s.run(cache_only=True, interactive=True)
    assert selected == []
    state = s._io(s.state_path)
    assert state["selected_rows"] == []
    assert state["processed_targets"] == []


def test_excludes_art_series_sets(tmp_path):
    s = make_scanner(tmp_path, treatment_keywords=[])
    art_card = {"productId": 254916, "productName": "Bloodtithe Harvester",
                "setName": "Art Series: Innistrad: Crimson Vow"}
    wcd_card = {"productId": 164253, "productName": "Force of Will",
                "setName": "World Championship Decks"}
    ce_card = {"productId": 164254, "productName": "Sol Ring",
               "setName": "Collector's Edition"}
    real_card = {"productId": 254917, "productName": "Bloodtithe Harvester",
                 "setName": "Innistrad: Crimson Vow"}
    listing = {"price": 0.69, "shippingPrice": 1.49, "language": "Japanese", "condition": "Near Mint"}

    s.cache["search::bloodtithe harvester"] = [art_card, wcd_card, ce_card, real_card]
    products = s.discover_products("Bloodtithe Harvester")
    assert [p["productId"] for p in products] == [254917]
    assert s.evaluate_listing({"name": "Bloodtithe Harvester"}, art_card, listing, 50) is None
    assert s.evaluate_listing({"name": "Force of Will"}, wcd_card, listing, 50) is None
    assert s.evaluate_listing({"name": "Sol Ring"}, ce_card, listing, 50) is None
    assert s.evaluate_listing({"name": "Bloodtithe Harvester"}, real_card, listing, 50) is not None


def test_english_variants_included_without_standard_english(tmp_path):
    s = make_scanner(tmp_path, treatment_keywords=[], include_english=False)
    standard = {"productId": 10, "productName": "Sol Ring", "setName": "Commander"}
    borderless = {"productId": 11, "productName": "Sol Ring (Borderless)", "setName": "Commander Masters"}
    ub = {"productId": 12, "productName": "Engineered Explosives", "setName": "Universes Beyond: Star Trek"}
    en_listing = {"price": 5.0, "shippingPrice": 1.0, "language": "English", "condition": "Near Mint"}

    assert s.evaluate_listing({"name": "Sol Ring"}, standard, en_listing, 50) is None
    row_b = s.evaluate_listing({"name": "Sol Ring"}, borderless, en_listing, 50)
    assert row_b is not None and row_b["sku_type"] == "english_variant"
    row_ub = s.evaluate_listing({"name": "Engineered Explosives"}, ub, en_listing, 50)
    assert row_ub is not None and row_ub["sku_type"] == "english_variant"

    # fetch_listings uses a separate cache key when English listings are requested.
    seen_bodies = []

    def fake_post(url, body, params=None):
        seen_bodies.append(body["filters"]["term"].get("language"))
        return {"results": [{"results": [en_listing]}]}

    s._post_json = fake_post
    s.fetch_listings(11, include_english=True)
    assert seen_bodies == [None]
    assert "listings::11::all" in s.cache


def test_foreign_discount_threshold_and_dedupe(tmp_path):
    s = make_scanner(
        tmp_path, treatment_keywords=[], include_english=True,
        foreign_min_discount_pct=30.0, dedupe_by_printing=True,
    )
    s.cache["search::final fortune"] = [
        {"productId": 2900, "productName": "Final Fortune", "setName": "7th Edition"},
        {"productId": 9999, "productName": "Final Fortune (Future Sight)", "setName": "Mystery Booster 2"},
    ]
    s.cache["listings::2900::all"] = [
        {"price": 20.0, "shippingPrice": 0.0, "language": "English", "condition": "Near Mint", "printing": "Normal"},
        {"price": 15.0, "shippingPrice": 0.0, "language": "Japanese", "condition": "Near Mint", "printing": "Normal"},  # 25% off -> excluded
        {"price": 13.0, "shippingPrice": 0.0, "language": "Japanese", "condition": "Lightly Played", "printing": "Normal"},  # 35% off -> kept (cheapest JP)
        {"price": 14.0, "shippingPrice": 0.0, "language": "Japanese", "condition": "Near Mint", "printing": "Normal"},  # duplicate JP Normal -> deduped
    ]
    s.cache["listings::9999::all"] = [
        {"price": 10.0, "shippingPrice": 0.0, "language": "English", "condition": "Near Mint", "printing": "Normal"},
        {"price": 12.0, "shippingPrice": 0.0, "language": "English", "condition": "Near Mint", "printing": "Normal"},  # duplicate EN Normal -> deduped
    ]
    # Cheapest EN is $10.00 -> foreign needs <= $7.00 (30%+ cheaper). So $13 JP is excluded!
    rows = s.scan_card({"name": "Final Fortune", "max_price": 50.0})
    assert [(r["language"], r["total_price"]) for r in rows] == [
        ("English", 10.0),
        ("English", 20.0),
    ]

    # Now add a $6.50 Russian copy (35% cheaper than $10.00 EN) -> included!
    s.cache["listings::2900::all"].append(
        {"price": 6.5, "shippingPrice": 0.0, "language": "Russian", "condition": "Moderately Played", "printing": "Normal"}
    )
    rows = s.scan_card({"name": "Final Fortune", "max_price": 50.0})
    assert [(r["language"], r["total_price"], r["savings_pct"]) for r in rows] == [
        ("Russian", 6.5, 35.0),
        ("English", 10.0, None),
        ("English", 20.0, None),
    ]


def test_mass_entry_link_generation(tmp_path, capsys):
    s = make_scanner(tmp_path)
    s.print_mass_entry([
        {"card_name": "Abhorrent Overlord", "url": "https://www.tcgplayer.com/product/70992",
         "language": "English", "condition": "NM", "printing": "Normal", "total_price": 1.0},
        {"card_name": "Abhorrent Overlord", "url": "https://www.tcgplayer.com/product/70992",
         "language": "English", "condition": "NM", "printing": "Normal", "total_price": 1.0},
        {"card_name": "Accursed Marauder", "url": "https://www.tcgplayer.com/product/553204",
         "language": "Japanese", "condition": "NM", "printing": "Normal", "total_price": 1.98,
         "seller_name": "TestSeller", "sku_type": "dedicated"},
    ])
    out = capsys.readouterr().out
    assert "https://www.tcgplayer.com/massentry?productline=Magic&c=2-70992" in out
    assert "553204" not in s.mass_entry_path.read_text(encoding="utf-8")
    assert s.mass_entry_path.read_text(encoding="utf-8").splitlines() == ["2-70992"]
    assert "FOREIGN PICKS" in out
    assert "Language=Japanese" in out and "TestSeller" in out


def test_saved_picks_include_listing_ids_and_load_from_csv(tmp_path):
    s = make_scanner(tmp_path)
    product = {"productId": 70992, "productName": "Abhorrent Overlord", "setName": "Theros"}
    listing = {
        "price": 0.24, "shippingPrice": 1.49, "language": "Japanese",
        "condition": "Near Mint", "printing": "Normal",
        "sellerName": "ThurnisCards", "sellerKey": "abc123",
        "listingId": 687859914.0, "productConditionId": 1408178.0,
    }
    row = s.evaluate_listing({"name": "Abhorrent Overlord"}, product, listing, 50)
    assert row["listing_id"] == 687859914
    assert row["product_condition_id"] == 1408178
    assert row["seller_name"] == "ThurnisCards"
    assert "Language=Japanese" in row["url"] and "Condition=Near+Mint" in row["url"]

    s.write_csv([row])
    loaded = s._load_saved_picks()
    assert len(loaded) == 1
    assert loaded[0]["seller_name"] == "ThurnisCards"
    assert loaded[0]["listing_id"] == "687859914"


def test_float_product_id_normalized(tmp_path):
    s = make_scanner(tmp_path, treatment_keywords=[], include_english=False)
    s.cache["search::abhorrent overlord"] = [
        {"productId": 72081.0, "productName": "Abhorrent Overlord", "setName": "Prerelease Cards"}
    ]
    products = s.discover_products("Abhorrent Overlord")
    assert products[0]["productId"] == 72081 and isinstance(products[0]["productId"], int)

    called_urls = []

    def fake_post(url, body, params=None):
        called_urls.append(url)
        return {"results": [{"results": [{"price": 1.0, "shippingPrice": 0.0}]}]}

    s._post_json = fake_post
    listings = s.fetch_listings(72081.0)
    assert called_urls == [module.LISTINGS_URL.format(pid=72081)]
    assert "listings::72081" in s.cache
    assert len(listings) == 1
