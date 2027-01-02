import argparse
import csv
import json
import logging
import queue
import random
import re
import sys
import threading
import time
import webbrowser
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import quote, urlencode

import requests
import yaml

if __package__:
    from .mtg_deck_changes import (
        CARD_DATA_PATH, load_needed_cards, load_purchase_targets, load_yaml_data, save_purchase_targets,
    )
else:
    from mtg_deck_changes import (
        CARD_DATA_PATH, load_needed_cards, load_purchase_targets, load_yaml_data, save_purchase_targets,
    )

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

SEARCH_URL = "https://mp-search-api.tcgplayer.com/v1/search/request"
LISTINGS_URL = "https://mp-search-api.tcgplayer.com/v1/product/{pid}/listings"
PRODUCT_URL = "https://www.tcgplayer.com/product/{pid}"
API_HOSTS = ("mp-search-api.tcgplayer.com", "mpapi.tcgplayer.com")

CONDITION_ABBR = {
    "near mint": "NM", "lightly played": "LP", "moderately played": "MP",
    "heavily played": "HP", "damaged": "DMG",
}

DEFAULT_CONFIG = {
    "cache_ttl_hours": 6,
    "search_size": 50,
    "listing_size": 50,
    "min_delay": 0.4,
    "max_delay": 1.2,
    "max_retries": 4,
    "use_browser_fallback": True,
    "languages": ["Japanese", "German", "French", "Russian", "Italian", "Spanish",
                  "Portuguese", "Korean", "Chinese (S)", "Chinese (T)"],
    "include_english": True,
    "include_english_variants": True,
    "foreign_min_discount_pct": 30.0,
    "dedupe_by_printing": True,
    "conditions": ["NM", "LP", "MP"],
    "treatment_keywords": ["Borderless", "Extended Art", "Showcase", "Retro", "JP",
                           "Japanese", "Promo", "Secret Lair"],
    "english_variant_terms": [
        "Borderless", "Extended Art", "Showcase", "Retro", "Future Sight", "White Border",
        "Full Art", "Alternate Art", "Alt Art", "Foil Etched", "Surge", "Textured",
        "Raised", "Galaxy", "Fracture", "Halo", "Step-and-Compleat", "Serialized",
        "Anime", "Manga", "Poster", "JP", "Japanese", "Promo", "Secret Lair", "Judge",
        "Box Topper", "Prerelease", "Store Championship", "Universes Beyond",
        "Mystery Booster 2", "Star Trek",
    ],
    "excluded_set_terms": [
        "Art Series",
        "World Championship Decks",
        "Collector's Edition",
        "Collectors' Edition",
        "30th Anniversary Edition",
        "Oversized",
    ],
    "max_total_price": 50.0,
}


class TCGplayerVariantScanner:
    def __init__(self, cache_dir="tcgplayer_cache", cfg="tcgplayer_config.yaml", debug=False,
                 purchase_targets_path=None, card_data_path=None):
        self.cdir = Path(__file__).parent / cache_dir
        self.cdir.mkdir(exist_ok=True)
        self.cfg_path = self.cdir / cfg
        self.card_data_path = Path(card_data_path or purchase_targets_path or CARD_DATA_PATH)
        self.cache_path = self.cdir / "tcgplayer_listings_cache.json"
        self.state_path = self.cdir / "tcgplayer_eval_state.json"
        self.report_path = self.cdir / "tcgplayer_variant_report.csv"
        self.mass_entry_path = self.cdir / "tcgplayer_mass_entry.txt"
        self.debug = debug

        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                           "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"),
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Content-Type": "application/json",
            "Origin": "https://www.tcgplayer.com",
            "Referer": "https://www.tcgplayer.com/",
        })

        self.config = self._load_config()
        self.targets = load_purchase_targets(self.card_data_path)
        self.needed_cards = load_needed_cards(self.card_data_path)
        self.deck_printings = defaultdict(list)
        self.needed_decks = defaultdict(list)
        self.only_names = None
        self.force_names = set()
        self._playwright = self._browser = self._page = None
        self._blocked = False
        self.force = False
        self.cache_only = False
        self._stop_event = None
        self.cache = {}

    # ---------- config / cache ----------
    def _load_config(self):
        if not self.cfg_path.exists():
            loaded = {}
            self.cfg_path.write_text(yaml.safe_dump(DEFAULT_CONFIG, sort_keys=False), encoding="utf-8")
        else:
            loaded = yaml.safe_load(self.cfg_path.read_text(encoding="utf-8")) or {}
        config = {**DEFAULT_CONFIG, **loaded}
        # These are safety exclusions, so an older config with a shorter list
        # must not silently re-enable these products after an upgrade.
        config["excluded_set_terms"] = list(dict.fromkeys(
            [*DEFAULT_CONFIG["excluded_set_terms"], *(loaded.get("excluded_set_terms") or [])]
        ))
        config.pop("targets", None)
        return config

    def _io(self, path: Path, write_data=None, default=None):
        if write_data is not None:
            path.write_text(json.dumps(write_data, indent=2))
        else:
            return json.loads(path.read_text()) if path.exists() else default

    def _load_cache(self):
        if self.cache_only:
            if not self.cache_path.exists():
                self.cache = {}
                return
            for attempt in range(2):
                try:
                    self.cache = json.loads(self.cache_path.read_text(encoding="utf-8"))
                    return
                except json.JSONDecodeError:
                    if attempt == 0:
                        time.sleep(0.2)
            self.cache = {}
            return
        valid = self.cache_path.exists() and not self.force and \
                (datetime.now() - datetime.fromtimestamp(self.cache_path.stat().st_mtime)) \
                < timedelta(hours=self.config["cache_ttl_hours"])
        self.cache = self._io(self.cache_path, default={}) if valid else {}

    # ---------- targets (same inputs as review_mighty_meeple.py) ----------
    def import_moxfield_decks(self, add_targets=True):
        decks_dir = Path(__file__).parent / "moxfield_cache" / "decks"
        for txt in sorted(decks_dir.glob("*.txt")):
            if add_targets:
                self.import_decklist(txt)
            sidecar = txt.with_suffix(".json")
            if sidecar.exists():
                for card in json.loads(sidecar.read_text(encoding="utf-8")):
                    self.deck_printings[card["name"].lower()].append({**card, "deck": txt.stem})

    def load_needed_decks(self):
        """Map each needed card to the decks that want it, from the scanner's change report."""
        path = Path(__file__).parent / "mtg_scanner_cache" / "deck_changes.yaml"
        self.needed_decks = defaultdict(list)
        for commander, change in load_yaml_data(path).items():
            for name in change.get("add", []):
                self.needed_decks[name.lower()].append(commander.split(",")[0])

    @staticmethod
    def _printing_label(card):
        label = f"{card['set_name']} ({card['set']}) #{card['cn']}"
        return label + {"foil": " foil", "etched": " etched"}.get(card["finish"], "")

    def import_decklist(self, filepath, default_max=50.0, source=None):
        if isinstance(filepath, (list, tuple)):
            lines = filepath
        else:
            try:
                lines = Path(filepath).read_text(encoding="utf-8").splitlines()
            except FileNotFoundError:
                return print(f"Could not find decklist file: {filepath}")

        existing = {t["name"].lower() for t in self.targets}
        added = 0
        bad_prefixes = ("gathering", "scraping", "processing", "analyzing", "targeting", "->", "=", "#", "//")
        bad_exact = {"commander", "deck", "mainboard", "sideboard", "maybeboard", "creature", "creatures",
                     "artifact", "artifacts", "enchantment", "enchantments", "instant", "instants",
                     "sorcery", "sorceries", "planeswalker", "planeswalkers", "land", "lands",
                     "plains", "island", "swamp", "mountain", "forest",
                     "snow-covered plains", "snow-covered island", "snow-covered swamp",
                     "snow-covered mountain", "snow-covered forest"}
        for line in lines:
            line = line.strip()
            if not line or line.lower().startswith(bad_prefixes) or line.lower() in bad_exact:
                continue
            if match := re.match(r'^(?:(?:\d+)x?\s+)?([^\(\*\[]+)', line):
                c_name = match.group(1).strip()
                if c_name and c_name.lower() not in existing:
                    target = {"name": c_name, "max_price": default_max}
                    if source:
                        target["source"] = source
                    self.targets.append(target)
                    existing.add(c_name.lower())
                    added += 1
        if added:
            self._save_config()
            print(f"\n[+] Imported {added} new cards from '{filepath}'! (Default max price: ${default_max:.2f})")

    def _cfg_list(self, key):
        return [str(v).strip().lower() for v in self.config.get(key) or []]

    def _debug(self, message):
        if self.debug:
            logger.info(message)

    # ---------- HTTP with retry / browser fallback ----------
    def _sleep(self):
        time.sleep(random.uniform(self.config["min_delay"], self.config["max_delay"]))

    def _post_json(self, url, body, params=None):
        """POST JSON; retry with backoff, then fall back to the browser on 403/bot checks."""
        if not self._blocked:
            for attempt in range(1, self.config["max_retries"] + 1):
                try:
                    res = self.session.post(url, json=body, params=params, timeout=20)
                except requests.RequestException as e:
                    logger.warning(f"Request error ({attempt}): {e}")
                else:
                    if res.status_code == 200:
                        self._sleep()
                        return res.json()
                    if res.status_code in (403, 401):
                        logger.warning(f"HTTP {res.status_code} from {url}; bot check suspected.")
                        self._blocked = True
                        break
                    if 400 <= res.status_code < 500 and res.status_code != 429:
                        logger.warning(f"HTTP {res.status_code} from {url}; not retrying.")
                        return None
                    logger.warning(f"HTTP {res.status_code} from {url} (attempt {attempt})")
                time.sleep(min(30, 2 ** attempt + random.random()))
        if self.config["use_browser_fallback"]:
            return self._browser_post(url, body, params)
        return None

    def _ensure_browser(self):
        if self._page:
            return
        from playwright.sync_api import sync_playwright
        self._playwright = sync_playwright().start()
        self._browser = self._playwright.chromium.launch(headless=True)
        context = self._browser.new_context(user_agent=self.session.headers["User-Agent"],
                                            locale="en-US")
        self._page = context.new_page()
        self._captured = []
        self._page.on("response", self._capture)
        self._page.goto("https://www.tcgplayer.com/", wait_until="domcontentloaded", timeout=60000)
        self._page.wait_for_timeout(2000)

    def _capture(self, response):
        if any(h in response.url for h in API_HOSTS) and "json" in (response.headers.get("content-type") or ""):
            try:
                self._captured.append((response.url, response.json()))
            except Exception:
                pass

    def _browser_post(self, url, body, params=None):
        """Issue the call from inside the browser (real cookies/TLS); fall back to page interception."""
        try:
            self._ensure_browser()
        except Exception as e:
            logger.error(f"Browser fallback unavailable: {e}")
            return None
        full = url + ("?" + "&".join(f"{k}={quote(str(v))}" for k, v in params.items()) if params else "")
        script = """async ([u, b]) => {
            const r = await fetch(u, {method: 'POST', headers: {'Content-Type': 'application/json'},
                                      body: JSON.stringify(b)});
            return r.ok ? await r.json() : null;
        }"""
        try:
            data = self._page.evaluate(script, [full, body])
            if data:
                self._sleep()
                return data
        except Exception as e:
            self._debug(f"In-page fetch failed: {e}")
        return self._intercept(url, params)

    def _intercept(self, url, params):
        """Last resort: load the matching page and read the JSON TCGplayer itself requests."""
        m = re.search(r"/product/(\d+)/listings", url)
        page_url = PRODUCT_URL.format(pid=m.group(1)) if m else \
            f"https://www.tcgplayer.com/search/magic/product?q={quote((params or {}).get('q', ''))}&view=grid"
        marker = "/listings" if m else "/search/request"
        self._captured.clear()
        try:
            self._page.goto(page_url, wait_until="networkidle", timeout=60000)
        except Exception as e:
            self._debug(f"Navigation issue: {e}")
        self._sleep()
        for u, data in reversed(self._captured):
            if marker in u:
                return data
        return None

    def close(self):
        if self._browser:
            self._browser.close()
        if self._playwright:
            self._playwright.stop()
        self._page = self._browser = self._playwright = None

    # ---------- discovery ----------
    @staticmethod
    def _results(data):
        try:
            return data["results"][0].get("results", []) or []
        except (KeyError, IndexError, TypeError, AttributeError):
            return []

    def _search_body(self, size):
        return {
            "algorithm": "sales_synonym_v2", "from": 0, "size": size,
            "filters": {"term": {"productLineName": ["magic"]}, "range": {}, "match": {}},
            "listingSearch": {
                "filters": {"term": {"sellerStatus": "Live", "channelId": 0},
                            "range": {"quantity": {"gte": 1}},
                            "exclude": {"channelExclusion": 0}},
                "context": {"cart": {}}},
            "context": {"cart": {}, "shippingCountry": "US"},
            "settings": {"useFuzzySearch": True, "didYouMean": {}},
            "sort": {},
        }

    def discover_products(self, name):
        """Free-text search for a card (plus treatment keywords), merged by productId."""
        queries = [name] + [f"{name} {kw}" for kw in self.config["treatment_keywords"]]
        found = {}
        for q in queries:
            if self._stop_event and self._stop_event.is_set():
                return []
            key = f"search::{q.lower()}"
            if key not in self.cache:
                if self.cache_only:
                    continue
                data = self._post_json(SEARCH_URL, self._search_body(self.config["search_size"]),
                                       params={"q": q, "isList": "true"})
                if data is None:
                    continue
                self.cache[key] = [
                    {k: r.get(k) for k in ("productId", "productName", "setName", "marketPrice",
                                           "lowestPrice", "foilOnly", "productUrlName", "setUrlName")}
                    for r in self._results(data)
                ]
                self._io(self.cache_path, write_data=self.cache)
            for r in self.cache[key]:
                if (r.get("productId") and self._name_matches(name, r.get("productName") or "")
                        and not self._is_excluded_product(r)):
                    pid = int(r["productId"])
                    found[pid] = {**r, "productId": pid}
        if not self.cache_only or found:
            logger.info(f"{name}: {len(found)} candidate products")
        return list(found.values())

    def _is_excluded_product(self, product):
        set_name = (product.get("setName") or "").lower()
        return any(term in set_name for term in self._cfg_list("excluded_set_terms"))

    def _is_variant_product(self, product):
        text = f"{product.get('productName') or ''} {product.get('setName') or ''}".lower()
        return any(
            re.search(rf"(?<![a-z0-9]){re.escape(term)}(?![a-z0-9])", text)
            for term in self._cfg_list("english_variant_terms")
        )

    @staticmethod
    def _name_matches(target, product_name):
        base = re.sub(r"\s*[\(\[].*", "", product_name).strip().lower()
        base = re.sub(r"\s+-\s+.*$", "", base).strip()
        t = target.lower().strip()
        t_faces = [f.strip() for f in t.split(" // ")]
        b_faces = [f.strip() for f in base.split(" // ")]
        return base == t or t in b_faces or (len(t_faces) > 1 and t_faces[0] == b_faces[0])

    @staticmethod
    def _treatment_label(product_name):
        labels = re.findall(r"[\(\[]([^\)\]]+)[\)\]]", product_name)
        return ", ".join(labels) or "Standard"

    # ---------- listings ----------
    def _listing_body(self, languages):
        term = {"sellerStatus": "Live", "channelId": 0}
        if languages:
            term["language"] = languages
        return {
            "filters": {"term": term, "range": {"quantity": {"gte": 1}},
                        "exclude": {"channelExclusion": 0}},
            "from": 0, "size": self.config["listing_size"],
            "sort": {"field": "price+shipping", "order": "asc"},
            "context": {"shippingCountry": "US", "cart": {}},
            "aggregations": ["listingType"],
        }

    def fetch_listings(self, product_id, include_english=False):
        if self._stop_event and self._stop_event.is_set():
            return []
        pid = int(product_id)
        fetch_all = bool(self.config["include_english"] or include_english)
        key = f"listings::{pid}::all" if fetch_all else f"listings::{pid}"
        if key not in self.cache:
            if self.cache_only:
                return self.cache.get(f"listings::{pid}", []) if fetch_all else []
            languages = None if fetch_all else [l.title() if l.islower() else l for l in self.config["languages"]]
            data = self._post_json(LISTINGS_URL.format(pid=pid), self._listing_body(languages))
            if data is None:
                return []
            self.cache[key] = self._results(data)
            self._io(self.cache_path, write_data=self.cache)
        return self.cache[key]

    # ---------- evaluation ----------
    @staticmethod
    def _cond_abbr(condition):
        base = re.sub(r"\s*foil$", "", (condition or "").strip(), flags=re.I).lower()
        return CONDITION_ABBR.get(base, (condition or "").upper())

    @staticmethod
    def _sku_type(product_language, listing_language, is_variant=False):
        """dedicated: non-English SKU; english_variant: English alt/special treatment; etc."""
        if product_language and product_language.lower() != "english":
            return "dedicated"
        if listing_language.lower() != "english":
            return "english_page_foreign_listing"
        return "english_variant" if is_variant else "english"

    @staticmethod
    def _product_language(product_name, languages):
        lowered = product_name.lower()
        for lang in languages:
            if re.search(rf"(?<![a-z0-9]){re.escape(lang.lower())}(?![a-z0-9])", lowered):
                return lang
        if re.search(r"\bJP\b", product_name):
            return "Japanese"
        return None

    def evaluate_listing(self, card, product, listing, threshold):
        if self._is_excluded_product(product):
            return None
        languages = self.config["languages"]
        lang = listing.get("language") or "English"
        is_variant = self._is_variant_product(product)
        if lang.lower() == "english":
            if not (self.config["include_english"]
                    or (self.config.get("include_english_variants") and is_variant)):
                return None
        if languages and lang.lower() != "english" and lang.lower() not in self._cfg_list("languages"):
            return None
        allowed_conditions = {c.upper() for c in self.config["conditions"] or []}
        cond = self._cond_abbr(listing.get("condition"))
        if allowed_conditions and cond not in allowed_conditions:
            return None
        if cond in {str(c).upper() for c in card.get("excluded_conditions") or []}:
            return None
        haystack = f"{product.get('productName') or ''} {product.get('setName') or ''}".lower()
        if any(str(t).lower() in haystack for t in card.get("excluded_terms") or []):
            return None

        price = float(listing.get("price") or 0)
        shipping = float(listing.get("shippingPrice") or 0)
        total = round(price + shipping, 2)
        if total > threshold:
            return None

        pid = int(product["productId"])
        cond_full = re.sub(r"\s*foil$", "", (listing.get("condition") or "").strip(), flags=re.I)
        printing = listing.get("printing") or "Normal"
        params = {"Language": lang, "Printing": printing}
        if cond_full:
            params["Condition"] = cond_full
        url = f"{PRODUCT_URL.format(pid=pid)}?{urlencode(params)}"
        sku = self._sku_type(self._product_language(product["productName"], languages), lang, is_variant)
        return {
            "card_name": card["name"],
            "set_name": product.get("setName") or "",
            "treatment": self._treatment_label(product["productName"]),
            "language": lang,
            "condition": cond,
            "printing": printing,
            "price": round(price, 2),
            "shipping": round(shipping, 2),
            "total_price": total,
            "market_price": product.get("marketPrice"),
            "sku_type": sku,
            "url": url,
            "seller_name": listing.get("sellerName") or "",
            "seller_key": listing.get("sellerKey") or "",
            "listing_id": int(listing["listingId"]) if listing.get("listingId") is not None else None,
            "product_condition_id": (
                int(listing["productConditionId"]) if listing.get("productConditionId") is not None else None
            ),
            "needed_for": ", ".join(self.needed_decks.get(card["name"].lower(), [])),
            "en_baseline": None,
            "savings_pct": None,
        }

    def scan_card(self, card):
        threshold = float(card.get("max_price", self.config["max_total_price"]))
        all_rows = []
        include_en = bool(self.config.get("include_english"))
        include_en_variants = bool(self.config.get("include_english_variants"))
        for product in self.discover_products(card["name"]):
            if self._stop_event and self._stop_event.is_set():
                break
            want_en = include_en or (include_en_variants and self._is_variant_product(product))
            for listing in self.fetch_listings(product["productId"], include_english=want_en):
                # Evaluate without max_price first so English baseline is accurate even above cap.
                row = self.evaluate_listing(card, product, listing, float("inf"))
                if row:
                    all_rows.append(row)

        if not all_rows:
            return []

        en_prices = [r["total_price"] for r in all_rows if r["language"].lower() == "english"]
        cheapest_en = min(en_prices) if en_prices else None
        min_disc = float(self.config.get("foreign_min_discount_pct") or 0)
        max_foreign = (
            round(cheapest_en * (1 - min_disc / 100.0), 2)
            if cheapest_en is not None and min_disc > 0
            else None
        )

        rows = []
        for r in all_rows:
            if r["total_price"] > threshold:
                continue
            r["en_baseline"] = cheapest_en
            if r["language"].lower() != "english":
                if cheapest_en and cheapest_en > 0:
                    r["savings_pct"] = round((cheapest_en - r["total_price"]) / cheapest_en * 100.0, 1)
                if max_foreign is not None and r["total_price"] > max_foreign:
                    continue
            rows.append(r)

        if self.config.get("dedupe_by_printing", True):
            best = {}
            for r in rows:
                pid = self._product_id_from_url(r["url"]) or r["url"]
                pkey = (pid, r["language"].lower(), r["printing"].lower())
                if pkey not in best or r["total_price"] < best[pkey]["total_price"]:
                    best[pkey] = r
            rows = list(best.values())

        rows.sort(key=lambda r: r["total_price"])
        return rows

    # ---------- output ----------
    COLUMNS = [
        ("card_name", "Card Name"), ("set_name", "Set Name"), ("treatment", "Product/Treatment"),
        ("language", "Language"), ("condition", "Cond"), ("printing", "Printing"),
        ("price", "Price"), ("shipping", "Shipping"), ("total_price", "Total"),
        ("market_price", "Market"), ("sku_type", "SKU Type"), ("url", "URL"),
        ("seller_name", "Seller"), ("listing_id", "Listing ID"), ("product_condition_id", "SKU ID"),
        ("needed_for", "Needed For"), ("en_baseline", "EN Baseline"), ("savings_pct", "Savings %"),
    ]

    @staticmethod
    def _fmt(key, value):
        if value is None:
            return "n/a"
        return f"${value:.2f}" if key in ("price", "shipping", "total_price", "market_price") else str(value)

    @staticmethod
    def _listing_note(r):
        if r["language"].lower() != "english":
            if r.get("savings_pct") is not None:
                return f" [{r['savings_pct']:.0f}% cheaper vs EN ${r['en_baseline']:.2f}]"
            return " [no EN baseline]" if r["sku_type"] == "english_page_foreign_listing" else ""
        return " [variant]" if r["sku_type"] == "english_variant" else ""

    def print_report(self, rows):
        print("\n" + "=" * 60 + f"\nTCGPLAYER VARIANT DEALS ({len(rows)} listings)\n" + "=" * 60)
        last = None
        for r in rows:
            if r["card_name"] != last:
                last = r["card_name"]
                print(f"\nMatches for: {last}")
                if r["needed_for"]:
                    print(f"  Needed for: {r['needed_for']}")
                for card in self.deck_printings.get(last.lower(), []):
                    print(f"  Your {card['deck']} deck: {self._printing_label(card)}")
            print(f"{r['card_name']} - {r['set_name']} ({r['treatment']}) | {r['language']} {r['condition']} "
                  f"{r['printing']} | ${r['price']:.2f} + ${r['shipping']:.2f} = ${r['total_price']:.2f} "
                  f"| Market {self._fmt('market_price', r['market_price'])} | {r['sku_type']}"
                  f"{self._listing_note(r)}\n  {r['url']}")

    def write_csv(self, rows):
        with self.report_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow([label for _, label in self.COLUMNS])
            for r in rows:
                writer.writerow([r[k] if r[k] is not None else "" for k, _ in self.COLUMNS])
        print(f"\nReport written to {self.report_path}")

    @staticmethod
    def _product_id_from_url(url):
        m = re.search(r"/product/(\d+)", str(url))
        return m.group(1) if m else None

    @staticmethod
    def _filtered_url(r):
        url = str(r.get("url") or "")
        if "Language=" in url:
            return url
        pid = TCGplayerVariantScanner._product_id_from_url(url)
        if not pid:
            return url
        cond_map = {
            "NM": "Near Mint", "LP": "Lightly Played", "MP": "Moderately Played",
            "HP": "Heavily Played", "DMG": "Damaged",
        }
        params = {
            "Language": r.get("language") or "English",
            "Printing": r.get("printing") or "Normal",
        }
        cond = cond_map.get((r.get("condition") or "").upper())
        if cond:
            params["Condition"] = cond
        return f"{PRODUCT_URL.format(pid=pid)}?{urlencode(params)}"

    def print_mass_entry(self, rows):
        english_rows = [r for r in rows if (r.get("language") or "English").lower() == "english"]
        foreign_rows = [r for r in rows if (r.get("language") or "English").lower() != "english"]

        counts = Counter()
        for r in english_rows:
            pid = self._product_id_from_url(r.get("url"))
            if pid:
                counts[pid] += 1
        if counts:
            lines = [f"{qty}-{pid}" for pid, qty in counts.items()]
            self.mass_entry_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            print("\n" + "=" * 60
                  + f"\nTCGPLAYER MASS ENTRY LINKS — ENGLISH ONLY ({sum(counts.values())} items)\n"
                  + "=" * 60)
            for i, chunk in enumerate([lines[j:j + 40] for j in range(0, len(lines), 40)], 1):
                url = f"https://www.tcgplayer.com/massentry?productline=Magic&c={quote('||'.join(chunk), safe='|-')}"
                print(f"Link {i} ({len(chunk)} printings):\n{url}\n" + "-" * 60)
            print(f"English mass entry list saved to {self.mass_entry_path}")

        if foreign_rows:
            print("\n" + "=" * 60
                  + f"\nFOREIGN PICKS — OPEN INDIVIDUALLY ({len(foreign_rows)} items)\n"
                  + "=" * 60)
            print("Excluded from Mass Entry because TCGplayer Mass Entry forces English SKUs.")
            for r in foreign_rows:
                seller = f" | Seller: {r['seller_name']}" if r.get("seller_name") else ""
                print(f"  {r.get('card_name', '')} — {r.get('language', '')} {r.get('condition', '')} "
                      f"{r.get('printing', '')} | ${float(r.get('total_price') or 0):.2f}{seller}"
                      f"{self._listing_note(r)}\n    {self._filtered_url(r)}")
            print("\nTip: run `python .\\magic_game_scripts\\tcgplayer_variant_scanner.py --open-foreign` "
                  "to open these filtered foreign listings individually.")

    def _load_saved_picks(self):
        if self.state_path.exists():
            return self._io(self.state_path, default={}).get("selected_rows", [])
        if self.report_path.exists():
            with self.report_path.open(encoding="utf-8") as fh:
                return [
                    {
                        "card_name": d.get("Card Name", ""),
                        "set_name": d.get("Set Name", ""),
                        "language": d.get("Language", ""),
                        "condition": d.get("Cond", ""),
                        "printing": d.get("Printing", ""),
                        "total_price": d.get("Total", ""),
                        "url": d.get("URL", ""),
                        "seller_name": d.get("Seller", ""),
                        "listing_id": d.get("Listing ID", ""),
                        "product_condition_id": d.get("SKU ID", ""),
                    }
                    for d in csv.DictReader(fh)
                ]
        return []

    def open_foreign_picks(self):
        rows = self._load_saved_picks()
        foreign_rows = [r for r in rows if (r.get("language") or "English").lower() != "english"]
        if not foreign_rows:
            print("No saved non-English picks found.")
            return 0
        for r in foreign_rows:
            url = self._filtered_url(r)
            print(f"Opening {r.get('card_name', '')} ({r.get('language', '')}): {url}")
            webbrowser.open(url)
            time.sleep(0.3)
        return len(foreign_rows)

    def _save_config(self):
        save_purchase_targets(self.targets, self.card_data_path)
        config = {key: value for key, value in self.config.items() if key != "targets"}
        self.cfg_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    def _print_card_matches(self, t_name, rows, limit=None, status=""):
        shown = rows if limit is None else rows[:limit]
        print(f"\n{status}Matches for: {t_name}")
        if self.needed_decks.get(t_name.lower()):
            print(f"  Needed for: {', '.join(self.needed_decks[t_name.lower()])}")
        for card in self.deck_printings.get(t_name.lower(), []):
            print(f"  Your {card['deck']} deck: {self._printing_label(card)}")
        en_base = rows[0].get("en_baseline") if rows else None
        min_disc = float(self.config.get("foreign_min_discount_pct") or 0)
        if en_base is not None and min_disc > 0:
            cap = round(en_base * (1 - min_disc / 100.0), 2)
            print(f"  Cheapest EN: ${en_base:.2f} | Foreign shown only if <= ${cap:.2f} ({min_disc:.0f}%+ cheaper)")
        for i, r in enumerate(shown, 1):
            print(f"  [{i}] {r['set_name']} ({r['treatment']}) | {r['language']} {r['condition']} "
                  f"{r['printing']} | ${r['price']:.2f} + ${r['shipping']:.2f} = ${r['total_price']:.2f} "
                  f"| Mkt {self._fmt('market_price', r['market_price'])}{self._listing_note(r)}\n      {r['url']}")
        if limit is not None and len(rows) > limit:
            print(f"  ... ({len(rows) - limit} more — enter 'a' to show all {len(rows)})")

    def _prompt_card(self, card, rows, status=""):
        """Prompt user for one card. Returns (action, chosen_rows, config_changed)."""
        t_name = card["name"]
        for k, v in (("excluded_conditions", []), ("excluded_terms", []),
                     ("skip_card", False)):
            card.setdefault(k, v)
        limit = 15
        self._print_card_matches(t_name, rows, limit=limit, status=status)
        extra = "  [a] Show all" if len(rows) > limit else ""
        print(f"\n  [#] Item number(s) (e.g. '1,3')  [m] Cheapest for this + remaining  [n] Skip all  [q] Quit & save{extra}")
        print("  Rules: [p]rice high  [c]ondition bad  art [w]rong  [s]top asking")

        while True:
            c = input("Choice (#/n/q/p/c/w/s/o): ").strip().lower()
            if c == "q":
                return "quit", [], False
            if c == "m":
                return "cheapest_remaining", [], False
            if c == "n":
                return "skip", [], False
            if c == "a" and len(rows) > limit:
                self._print_card_matches(t_name, rows, limit=None, status=status)
                continue
            if c == "p":
                card["max_price"] = round(rows[0]["total_price"] - 0.01, 2)
                print(f"-> max_price set to ${card['max_price']:.2f}")
                return "rule", [], True
            if c == "c":
                cond = input("  Condition to ban (e.g. MP, LP, or 'b' back): ").strip()
                if cond and cond.lower() != "b":
                    card["excluded_conditions"].append(cond.upper())
                    return "rule", [], True
                continue
            if c == "w":
                term = input("  Word to ban from product name (or 'b' back): ").strip()
                if term and term.lower() != "b":
                    card["excluded_terms"].append(term)
                    return "rule", [], True
                continue
            if c == "s":
                card["skip_card"] = True
                print("-> Marked to skip.")
                return "rule", [], True
            try:
                ids = [int(x.strip()) for x in c.split(",")]
                if ids and all(1 <= i <= len(rows) for i in ids):
                    chosen = [rows[i - 1] for i in ids]
                    print(f"Selected {len(chosen)} item(s).")
                    return "pick", chosen, False
                print(f"Invalid selection. Choose numbers from 1 to {len(rows)}.")
            except ValueError:
                print("Invalid input.")

    def _run_interactive(self, eligible, cheapest_remaining=False):
        """Scan cards in a background thread while prompting the user on ready cards."""
        state = self._io(self.state_path, default={})
        active = {c["name"].lower() for c in eligible}
        processed = [n for n in state.get("processed_targets", []) if n.lower() in active]
        processed_set = set(processed)
        selected = [r for r in state.get("selected_rows", [])
                    if str(r.get("card_name", "")).lower() in active]
        if len(processed) != len(state.get("processed_targets", [])) or \
                len(selected) != len(state.get("selected_rows", [])):
            self._io(self.state_path, write_data={
                "processed_targets": processed, "selected_rows": selected,
            })
        pending = [c for c in eligible if c["name"].lower() not in processed_set]
        if not pending:
            print("\nAll eligible target cards have already been reviewed in the current state.")
            return selected

        total = len(pending)
        ready_queue = queue.Queue()
        stop_event = threading.Event()
        self._stop_event = stop_event
        progress = {"done": 0, "current": "", "with_hits": 0}
        prev_level = logger.level
        logger.setLevel(logging.ERROR)  # keep background logs from clobbering the prompt

        def worker():
            try:
                for card in pending:
                    if stop_event.is_set():
                        break
                    progress["current"] = card["name"]
                    # Snapshot dict so main thread rule edits never mutate the worker's view.
                    card_rows = self.scan_card(dict(card))
                    if stop_event.is_set():
                        break
                    progress["done"] += 1
                    if card_rows:
                        card_rows.sort(key=lambda r: r["total_price"])
                        progress["with_hits"] += 1
                        ready_queue.put((card, card_rows))
            finally:
                progress["current"] = ""
                self.close()
                ready_queue.put(None)

        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        print(f"\nScanning {total} card(s) in background — you'll be prompted as soon as matches arrive.")
        print("Controls: pick cards while later cards keep fetching; enter 'm' to choose the cheapest "
              "match for this and all remaining cards; 'q' saves progress & exits.\n")

        finished, waiting_shown, save_cfg = True, False, False
        reviewed = 0
        try:
            while True:
                try:
                    item = ready_queue.get(timeout=0.5)
                except queue.Empty:
                    if thread.is_alive():
                        cur = progress["current"] or "starting"
                        msg = (f"\rWaiting for next match... "
                               f"({progress['done']}/{total} scanned, checking {cur[:40]:<40})")
                        print(msg, end="", flush=True)
                        waiting_shown = True
                    continue

                if waiting_shown:
                    print("\r" + " " * 100 + "\r", end="", flush=True)
                    waiting_shown = False

                if item is None:
                    break

                card, card_rows = item
                reviewed += 1
                queued = max(0, ready_queue.qsize() - (0 if thread.is_alive() else 1))
                status = f"[#{reviewed} | Scanned {progress['done']}/{total} | {queued} ready] "
                if cheapest_remaining:
                    action, chosen, changed = "pick", [card_rows[0]], False
                    row = card_rows[0]
                    print(f"[Cheapest] {card['name']} — {row['set_name']} ({row['treatment']}) | "
                          f"{row['language']} {row['condition']} {row['printing']} | "
                          f"${row['total_price']:.2f} total")
                else:
                    action, chosen, changed = self._prompt_card(card, card_rows, status=status)
                    if action == "cheapest_remaining":
                        cheapest_remaining = True
                        action, chosen = "pick", [card_rows[0]]
                        row = card_rows[0]
                        print(f"[Cheapest] {card['name']} — {row['set_name']} ({row['treatment']}) | "
                              f"{row['language']} {row['condition']} {row['printing']} | "
                              f"${row['total_price']:.2f} total; choosing cheapest for remaining matches.")
                if changed:
                    save_cfg = True
                    self._save_config()
                if action == "quit":
                    finished = False
                    break
                if chosen:
                    selected.extend(chosen)
                processed.append(card["name"])
                processed_set.add(card["name"])
                self._io(self.state_path, write_data={
                    "processed_targets": processed,
                    "selected_rows": selected,
                })
        except KeyboardInterrupt:
            finished = False
            print("\nInterrupted — saving progress...")
        finally:
            stop_event.set()
            if thread.is_alive():
                print("\nStopping background scan cleanly...")
                thread.join(timeout=15)
            logger.setLevel(prev_level)
            self._stop_event = None
            if save_cfg:
                self._save_config()

        if finished and self.state_path.exists():
            self.state_path.unlink()

        selected.sort(key=lambda r: (r["card_name"].lower(), r["total_price"]))
        if selected:
            total_cost = sum(r["total_price"] for r in selected)
            print("\n" + "=" * 60 + f"\nSELECTED LISTINGS ({len(selected)} items, ${total_cost:.2f} total)\n" + "=" * 60)
            for r in selected:
                print(f"{r['card_name']} - {r['set_name']} ({r['treatment']}) | {r['language']} {r['condition']} "
                      f"{r['printing']} | ${r['total_price']:.2f}\n  {r['url']}")
            self.write_csv(selected)
            self.print_mass_entry(selected)
        else:
            print("\nNo listings selected.")
        return selected

    def run(self, force=False, cache_only=False, interactive=False, cheapest_remaining=False):
        if not self.targets:
            print("\n" + "=" * 60 + "\n NO TARGET CARDS FOUND IN CONFIG\n" + "=" * 60)
            print("\nHow to load cards into the scanner:\n")
            print("  1. Import a Decklist Text File:")
            print("     python magic_game_scripts\\tcgplayer_variant_scanner.py my_deck.txt\n")
            print("  2. Manual Configuration:")
            print(f"     Add targets directly to '{self.purchase_targets_path}'")
            print("=" * 60 + "\n")
            return []

        self.force = force
        self.cache_only = cache_only
        self._load_cache()
        eligible = [
            card for card in self.targets
            if (self.only_names is None or card["name"].lower() in self.only_names)
            and not card.get("owned_enough")
            and (not card.get("skip_card")
                 or (card.get("skip_reason") == "not_needed"
                     and card["name"].lower() in self.force_names))
        ]
        if interactive:
            return self._run_interactive(eligible, cheapest_remaining=cheapest_remaining)

        rows = []
        try:
            for card in eligible:
                card_rows = self.scan_card(card)
                if card_rows:
                    rows.extend(card_rows)
                    if not self.cache_only:
                        rows.sort(key=lambda r: (r["card_name"].lower(), r["total_price"]))
                        self.write_csv(rows)
        except KeyboardInterrupt:
            logger.info("Scan interrupted.")
        finally:
            self.close()

        rows.sort(key=lambda r: (r["card_name"].lower(), r["total_price"]))
        if not rows:
            print("\nNo matching listings found.")
            return rows
        self.print_report(rows)
        self.write_csv(rows)
        return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description="Find foreign/alternate MTG printings on TCGplayer.")
    parser.add_argument("--force", action="store_true", help="ignore cached search/listing data")
    parser.add_argument("--from-cache", action="store_true",
                        help="report deals already in the cache without making network requests")
    parser.add_argument("--review", action="store_true",
                        help="interactively review matches while scanning ahead in the background")
    parser.add_argument("--no-review", action="store_true",
                        help="skip interactive review and just print/export all matches")
    parser.add_argument("--cheapest", action="store_true",
                        help="select the cheapest eligible listing for every card without per-card prompts")
    parser.add_argument("--open-foreign", action="store_true",
                        help="open saved non-English picks in your browser with language/condition filters")
    parser.add_argument("decklist", nargs="?", help="optional .txt decklist to import as targets")
    parser.add_argument("--all-decks", action="store_true",
                        help="scan every configured/Moxfield card, not just cards your decks still need")
    parser.add_argument("--card", action="append", help="scan only this card (repeatable)")
    parser.add_argument("--debug", action="store_true", help="show diagnostics")
    args = parser.parse_args(argv)
    if args.cheapest and args.no_review:
        parser.error("--cheapest selects one listing per card; it cannot be combined with --no-review")

    scanner = TCGplayerVariantScanner(debug=args.debug)
    if args.open_foreign:
        scanner.open_foreign_picks()
        return
    if args.decklist:
        scanner.import_decklist(args.decklist)
    else:
        if scanner.needed_cards:
            scanner.import_decklist([f"1 {name}" for name in scanner.needed_cards], source="deck_changes")
        scanner.load_needed_decks()
        if not args.all_decks:
            # Default: scan cards needed by deck changes plus anything actively tracked on the buy list.
            tracked_buy_list = {
                t["name"].lower()
                for t in scanner.targets
                if not t.get("skip_card") and not t.get("owned_enough")
            }
            scanner.only_names = set(scanner.needed_decks) | tracked_buy_list
        # Cards already in a Moxfield deck are only targets when explicitly requested.
        scanner.import_moxfield_decks(add_targets=args.all_decks)
    if args.card:
        scanner.only_names = {c.lower() for c in args.card}
        scanner.force_names = set(scanner.only_names)
    interactive = args.cheapest or args.review or (sys.stdin.isatty() and not args.no_review and not args.from_cache)
    if interactive:
        scanner.run(force=args.force, cache_only=args.from_cache, interactive=True,
                    cheapest_remaining=args.cheapest)
    else:
        scanner.run(force=args.force, cache_only=args.from_cache, interactive=False)


if __name__ == "__main__":
    main()
