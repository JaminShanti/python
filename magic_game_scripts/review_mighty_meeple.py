import json, yaml, logging, re, sys, time
from datetime import datetime, timedelta
from collections import defaultdict
from pathlib import Path

import requests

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


class MTGMightyMeepleScanner:
    def __init__(self, cache_dir="meeple_cache", cfg="meeple_config.yaml", purchase_targets_path=None,
                 card_data_path=None):
        self.cdir = Path(__file__).parent / cache_dir
        self.cdir.mkdir(exist_ok=True)
        self.cfg_path = self.cdir / cfg
        self.card_data_path = Path(card_data_path or purchase_targets_path or CARD_DATA_PATH)
        self.cache_path = self.cdir / "meeple_inventory_cache.json"
        self.product_cache_path = self.cdir / "meeple_product_cache.json"
        self.state_path = self.cdir / "meeple_eval_state.json"

        self.base_url = "https://mightymeeple.com"

        self.config = self._load_config()
        self.targets = load_purchase_targets(self.card_data_path)
        self.needed_cards = load_needed_cards(self.card_data_path)
        self.config.pop("targets", None)
        self.deck_printings = defaultdict(list)
        self.needed_decks = defaultdict(list)
        self.only_names = None
        self.cheapest = False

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
    def _base_card_name(title):
        """Return lowercase card name stripped of set tag and trailing variant tags."""
        name = title.split(" [")[0].strip().lower()
        return re.sub(r"(?:\s+\([^)]*\))+$", "", name).strip()

    @staticmethod
    def _printing_label(card):
        label = f"{card['set_name']} ({card['set']}) #{card['cn']}"
        return label + {"foil": " foil", "etched": " etched"}.get(card["finish"], "")

    def _load_config(self):
        if not self.cfg_path.exists():
            cfg = {"cache_ttl_hours": 12}
            self.cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
            return cfg
        config = yaml.safe_load(self.cfg_path.read_text(encoding="utf-8")) or {}
        config.pop("targets", None)
        return config

    def _io(self, path: Path, write_data=None, default=None):
        if write_data is not None:
            path.write_text(json.dumps(write_data, indent=2))
        else:
            return json.loads(path.read_text()) if path.exists() else default

    def _get_json(self, session, path, params=None, label="request"):
        """GET JSON with browser-like headers and polite rate-limit backoff."""
        url = f"{self.base_url}{path}"
        for attempt in range(3):
            res = session.get(url, params=params, timeout=30)
            if res.ok:
                return res.json()
            status = res.status_code
            body = res.text[:160]
            if status in (403, 429) and attempt < 2:
                retry_after = res.headers.get("Retry-After", "")
                try:
                    delay = min(max(float(retry_after), 2.0), 30.0)
                except ValueError:
                    delay = 2.0 * (attempt + 1)
                logger.warning(f"HTTP {status} on {label}; retrying in {delay:.0f}s...")
                time.sleep(delay)
                continue
            raise RuntimeError(f"HTTP {status} on {label}: {body}")

    # Lowered default max to $50.00
    def import_decklist(self, filepath, default_max=50.0, source_label=None):
        if isinstance(filepath, (list, tuple)):
            lines = filepath
            label = source_label or f"{len(lines)} card(s)"
        else:
            label = source_label or str(filepath)
            try:
                lines = Path(filepath).read_text(encoding="utf-8").splitlines()
            except FileNotFoundError:
                return print(f"Could not find decklist file: {filepath}")

        existing = {t["name"].lower() for t in self.targets}
        added = 0

        bad_prefixes = ("gathering", "scraping", "processing", "analyzing", "targeting", "->", "=", "#", "//")
        # Added basic lands to the exact-match exclusion list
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
                    self.targets.append({"name": c_name, "max_price": default_max})
                    existing.add(c_name.lower())
                    added += 1

        if added:
            save_purchase_targets(self.targets, self.card_data_path)
            print(f"\n[+] Imported {added} new cards from '{label}'! (Default max price: ${default_max:.2f})")

    def fetch_inventory(self, force=False, names=None):
        """Look up active targets via Shopify predictive search + product JS endpoints.

        products.json is capped at 25,000 products (100 pages of 250) and throttles
        with HTTP 429, so bulk pagination misses most of the catalog. Targeted
        search covers the full catalog with far fewer requests.
        """
        wanted = {
            str(n).strip().lower()
            for n in (names if names is not None else
                      (self.only_names if self.only_names is not None else
                       [t["name"] for t in self.targets
                        if not t.get("skip_card") and not t.get("owned_enough")]))
            if str(n).strip()
        }
        if not wanted:
            return []

        ttl = timedelta(hours=self.config.get("cache_ttl_hours", 12))
        cache_fresh = (self.cache_path.exists() and not force and
                       datetime.now() - datetime.fromtimestamp(self.cache_path.stat().st_mtime) < ttl)
        cache = self._io(self.cache_path, default={}) if cache_fresh else {}
        scanned = set(cache.get("scanned_targets", []))
        # Drop legacy products.json inventory when switching to targeted lookups.
        inv = list(cache.get("inventory", cache.get("inv", []))) if "scanned_targets" in cache else []
        product_cache = self._io(self.product_cache_path, default={})
        missing = sorted(wanted - scanned) if cache_fresh else sorted(wanted)

        session = requests.Session()
        session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": f"{self.base_url}/",
        })

        logger.info(f"Looking up {len(missing)} target card(s) on Mighty Meeple...")
        for name in missing:
            try:
                data = self._get_json(
                    session, "/search/suggest.json",
                    {"q": name, "resources[type]": "product", "resources[limit]": 20},
                    label=f"search '{name}'",
                )
                time.sleep(0.25)
                products = data.get("resources", {}).get("results", {}).get("products", [])
                for prod in products:
                    title = prod.get("title", "")
                    if self._base_card_name(title) != name:
                        continue
                    handle = prod.get("handle")
                    if not handle:
                        continue
                    pinfo = product_cache.get(handle)
                    if (not pinfo or force or
                            datetime.now().timestamp() - pinfo.get("saved_at", 0)
                            > ttl.total_seconds()):
                        pdata = self._get_json(
                            session, f"/products/{handle}.js", label=f"product '{handle}'",
                        )
                        variants = []
                        for v in pdata.get("variants", []):
                            raw_price = v.get("price", 0)
                            # Shopify's product .js endpoint returns integer cents.
                            price = float(raw_price) / 100.0 if isinstance(raw_price, int) else float(raw_price)
                            variants.append({
                                "id": v.get("id"), "title": v.get("title", ""),
                                "price": price, "available": bool(v.get("available")),
                            })
                        pinfo = {
                            "saved_at": datetime.now().timestamp(),
                            "title": pdata.get("title", title),
                            "variants": variants,
                        }
                        product_cache[handle] = pinfo
                        time.sleep(0.25)
                    for v in pinfo["variants"]:
                        if not v["available"]:
                            continue
                        inv.append({
                            "name": pinfo["title"], "condition": v["title"],
                            "price": v["price"], "variant_id": v["id"],
                        })
                scanned.add(name)
                self._io(self.product_cache_path, write_data=product_cache)
                self._io(self.cache_path, write_data={
                    "scanned_targets": sorted(scanned), "inventory": inv,
                })
            except KeyboardInterrupt:
                logger.info("Harvest interrupted.")
                break
            except Exception as e:
                logger.error(f"Error looking up '{name}': {e}")
                break

        by_id = {item["variant_id"]: item for item in inv if item.get("variant_id") is not None}
        inv = list(by_id.values())
        if not inv and self.cache_path.exists():
            stale = self._io(self.cache_path, default={})
            stale_inv = stale.get("inventory", stale.get("inv", []))
            if stale_inv:
                mtime = datetime.fromtimestamp(self.cache_path.stat().st_mtime).strftime("%Y-%m-%d %H:%M")
                logger.info(f"Using cached inventory from {mtime} ({len(stale_inv)} items).")
                return stale_inv
        logger.info(f"Inventory ready ({len(inv)} available variants across {len(scanned)} target names).")
        return inv

    def evaluate_targets(self, inv):
        if not self.targets: return []
        logger.info("Evaluating inventory...")
        state = self._io(self.state_path, default={})
        processed = state.get("processed_targets", state.get("processed", []))
        cart = state.get("cart_variants", state.get("cart", []))

        hits = defaultdict(list)
        self.had_matches = False
        for item in inv:
            # Capture the full name for term exclusions, isolate base name for matching
            c_name_full = item["name"].lower()
            base_name = self._base_card_name(item["name"])
            price, cond = item["price"], item["condition"].lower()

            for t in self.targets:
                if self.only_names is not None and t["name"].lower() not in self.only_names:
                    continue
                for k, v in zip(["excluded_conditions", "excluded_terms", "skip_card", "owned_enough"],
                                [[], [], False, False]):
                    t.setdefault(k, v)

                # Strict equality match against the base name (no more substring bugs)
                if t["name"].lower() == base_name:
                    if (t["skip_card"] or t["owned_enough"] or price > float(t["max_price"]) or
                            cond in [c.lower() for c in t["excluded_conditions"]] or
                            any(term.lower() in c_name_full for term in t["excluded_terms"])): continue
                    hits[t["name"]].append((item, t))

        if self.cheapest:
            self.had_matches = bool(hits)
            cart = []
            for t_name, matches in hits.items():
                item = min(matches, key=lambda x: x[0]["price"])[0]
                cart.append(str(item["variant_id"]))
                print(f"[+] {t_name}: {item['name']} ({item['condition']}) - ${item['price']:.2f}")
            return cart

        if not hits: return cart
        self.had_matches = True
        print(f"\nFound matches for {len(hits)} target cards.")
        save_cfg, finished = False, True

        try:
            for idx, (t_name, matches) in enumerate(hits.items(), 1):
                if t_name in processed: continue
                matches.sort(key=lambda x: x[0]["price"])
                t = matches[0][1]

                print(f"\n[{idx}/{len(hits)}] Matches for: {t_name}")
                if self.needed_decks.get(t_name.lower()):
                    print(f"  Needed for: {', '.join(self.needed_decks[t_name.lower()])}")
                owned = self.deck_printings.get(t_name.lower(), [])
                for card in owned:
                    print(f"  Your {card['deck']} deck: {self._printing_label(card)}")
                for i, (item, _) in enumerate(matches, 1):
                    same = any(f"[{c['set_name']}]".lower() in item["name"].lower() for c in owned)
                    print(f"  [{i}] {item['name']} ({item['condition']}) - ${item['price']:.2f}"
                          + ("  <- same set as your deck" if same else ""))

                print("\n  [#] Item number(s) (e.g. '1,3')  [n] Skip all  [q] Quit & save")
                print("  Rules: [p]rice high  [c]ondition bad  art [w]rong  [s]top asking  [o]wn enough")

                while True:
                    c = input("Choice (#/n/q/p/c/w/s/o): ").strip().lower()

                    if c == 'q':
                        finished = False;
                        break
                    elif c == 'n':
                        break
                    elif c == 'p':
                        t["max_price"] = round(matches[0][0]["price"] - 0.01, 2)
                        print(f"-> max_price set to ${t['max_price']:.2f}");
                        save_cfg = True;
                        break
                    elif c == 'c':
                        if cond := input("  Exact condition to ban (or 'b' back): ").strip():
                            if cond.lower() != 'b': t["excluded_conditions"].append(cond); save_cfg = True; break
                    elif c == 'w':
                        if term := input("  Word to ban (or 'b' back): ").strip():
                            if term.lower() != 'b': t["excluded_terms"].append(term); save_cfg = True; break
                    elif c in ['s', 'o']:
                        t["skip_card" if c == 's' else "owned_enough"] = True
                        print("-> Marked to skip/owned.");
                        save_cfg = True;
                        break
                    else:
                        try:
                            ids = [int(x.strip()) for x in c.split(',')]
                            if all(1 <= i <= len(matches) for i in ids):
                                cart.extend([str(matches[i - 1][0]["variant_id"]) for i in ids])
                                print(f"Added {len(ids)} item(s).");
                                break
                            print("Invalid selection. Check the brackets [1], [2], etc.")
                        except ValueError:
                            print("Invalid input.")

                if not finished: break
                processed.append(t_name)
                self._io(self.state_path, write_data={"processed_targets": processed, "cart_variants": cart})

        except KeyboardInterrupt:
            finished = False

        if save_cfg: save_purchase_targets(self.targets, self.card_data_path)
        if finished and self.state_path.exists(): self.state_path.unlink()
        return cart

    def run(self, force=False):
        if not self.targets:
            print("\n" + "=" * 60)
            print(" NO TARGET CARDS FOUND IN CONFIG")
            print("=" * 60)
            print("\nHow to load cards into the scanner:\n")
            print("  1. Import a Decklist Text File:")
            print("     python magic_game_scripts\\review_mighty_meeple.py my_deck.txt\n")
            print("     Supported formats: Moxfield, Archidekt, TCGplayer,")
            print("     MTG Arena, or any plain list of card names.\n")
            print("  2. Manual Configuration:")
            print(f"     Add targets directly to '{self.card_data_path}'")
            print("=" * 60 + "\n")
            return

        cart = self.evaluate_targets(self.fetch_inventory(force))
        if not cart:
            if getattr(self, "had_matches", False):
                return print("\nNo items added to cart (all matches skipped).")
            return print("\nNo targets matched or all skipped.")

        print("\n" + "=" * 60 + f"\nAUTOMATED CART PERMALINKS ({len(cart)} items)\n" + "=" * 60)
        for i, chunk in enumerate([cart[i:i + 40] for i in range(0, len(cart), 40)], 1):
            url = f"https://mightymeeple.com/cart/{','.join(f'{v}:1' for v in chunk)}"
            print(f"Link {i} ({len(chunk)} items):\n{url}\n" + "-" * 60)


if __name__ == "__main__":
    scanner = MTGMightyMeepleScanner()
    scanner.cheapest = "--cheapest" in sys.argv
    if len(sys.argv) > 1 and sys.argv[1].endswith('.txt'):
        scanner.import_decklist(sys.argv[1])
    else:
        if scanner.needed_cards:
            scanner.import_decklist(
                [f"1 {name}" for name in scanner.needed_cards],
                source_label="needed_cards",
            )
        scanner.load_needed_decks()
        if "--all-decks" not in sys.argv:
            # Default: scan cards needed by deck changes plus anything actively tracked on the buy list.
            tracked_buy_list = {
                t["name"].lower()
                for t in scanner.targets
                if not t.get("skip_card") and not t.get("owned_enough")
            }
            scanner.only_names = set(scanner.needed_decks) | tracked_buy_list
        # Cards already in a Moxfield deck are only targets when explicitly requested.
        scanner.import_moxfield_decks(add_targets="--all-decks" in sys.argv)
    scanner.run()