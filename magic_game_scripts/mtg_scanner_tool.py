import argparse
import os
import pickle
import re
import shutil
import time
from collections import Counter
from statistics import median
from urllib.parse import parse_qsl, quote, unquote, urlencode, urlparse, urlunparse

import requests
import unicodedata
import yaml
from playwright.sync_api import sync_playwright

if __package__:
    from .mtg_deck_scraper import TopDeckDeckScraper
else:
    try:
        from mtg_deck_scraper import TopDeckDeckScraper
    except ImportError:
        from magic_game_scripts.mtg_deck_scraper import TopDeckDeckScraper


def _deck_changes_module():
    if __package__:
        from . import mtg_deck_changes as mod
    else:
        try:
            import mtg_deck_changes as mod
        except ImportError:
            from magic_game_scripts import mtg_deck_changes as mod
    return mod


def load_card_data(*args, **kwargs):
    return _deck_changes_module().load_card_data(*args, **kwargs)


def load_keep_cards(*args, **kwargs):
    return _deck_changes_module().load_keep_cards(*args, **kwargs)


def normalize_card(*args, **kwargs):
    return _deck_changes_module().normalize(*args, **kwargs)


def parse_moxfield_deck(*args, **kwargs):
    return _deck_changes_module().parse_moxfield_deck(*args, **kwargs)


def build_changes(*args, **kwargs):
    return _deck_changes_module().build_changes(*args, **kwargs)


def write_needed_cards(*args, **kwargs):
    return _deck_changes_module().write_needed_cards(*args, **kwargs)


def load_yaml_data(*args, **kwargs):
    return _deck_changes_module().load_yaml_data(*args, **kwargs)


def save_yaml_data(*args, **kwargs):
    return _deck_changes_module().save_yaml_data(*args, **kwargs)



SAMPLE_CONFIG_PATH = os.path.join(os.path.abspath(os.path.dirname(__file__)), "mtg_scanner_tool.sample.yaml")
USER_CONFIG_FILENAME = "mtg_scanner_config.yaml"


def _default_cache_dir():
    return os.path.join(os.getenv("CACHE_ROOT", os.path.abspath(os.path.dirname(__file__))), "mtg_scanner_cache")


def load_config(cache_dir=None, config_path=None):
    """Load the config from mtg_scanner_cache, creating it from the sample on first run."""
    path = config_path or os.path.join(cache_dir or _default_cache_dir(), USER_CONFIG_FILENAME)
    if not os.path.exists(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        shutil.copyfile(SAMPLE_CONFIG_PATH, path)
    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Invalid config: {path}")
    return data


CONFIG = load_config()

# ---- Bracket rules (merged) ----
_BRACKET_DEFAULTS = (CONFIG.get("bracket_rules") or {})
SPELLBOOK_URL = _BRACKET_DEFAULTS["spellbook_url"]
MAX_GAME_CHANGERS = {str(k): v for k, v in (_BRACKET_DEFAULTS.get("max_game_changers") or {}).items()}
UNLIMITED = int(_BRACKET_DEFAULTS["unlimited_game_changers"])
DEFAULT_BRACKET = int(_BRACKET_DEFAULTS["default_bracket"])
MAX_FAST_MANA_BRACKET_4 = int(_BRACKET_DEFAULTS["max_fast_mana_bracket_4"])
_GC_CATEGORY_PRIORITY = tuple(_BRACKET_DEFAULTS["game_changer_category_priority"])
_FASTMANA_ALLOWED_BRACKETS = frozenset(str(b) for b in _BRACKET_DEFAULTS["fastmana_allowed_brackets"])


def max_game_changers(bracket):
    return MAX_GAME_CHANGERS.get(str(bracket), UNLIMITED)


def _key(name):
    name = unicodedata.normalize("NFKD", str(name).rstrip(" *"))
    name = "".join(ch for ch in name if not unicodedata.combining(ch))
    return name.split(" // ")[0].strip().lower()


normalize_name = _key


def _search_paths(cache_dir, filename):
    return [
        os.path.join(cache_dir, filename),
        os.path.join(os.path.abspath(os.path.dirname(__file__)), filename),
    ]


def load_commander_rules(cache_dir, filename="commander_rules.yaml"):
    """Load local overrides for Game Changers, legality and fast mana."""
    rules = {
        "gc_add": set(), "gc_remove": set(), "unbanned": set(),
        "banned": set(), "avoid_below_4": set(), "avoid_below_5": set(),
        "permanent_fast_mana": set(),
        "max_tutors_below_bracket_4": int(_BRACKET_DEFAULTS["max_tutors_below_bracket_4"]),
    }

    def names(value):
        return {str(n).strip().lower() for n in (value or []) if n}

    for path in _search_paths(cache_dir, filename):
        if not os.path.exists(path):
            continue
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}
        except Exception as e:
            print(f"Error parsing Commander rules file {path}: {e}")
            continue
        gc = data.get("game_changers") or {}
        rules["gc_add"] = names(gc.get("add"))
        rules["gc_remove"] = names(gc.get("remove"))
        rules["unbanned"] = names(data.get("unbanned"))
        rules["banned"] = names(data.get("banned"))
        rules["avoid_below_4"] = names(data.get("avoid_below_bracket_4"))
        rules["avoid_below_5"] = names(data.get("avoid_below_bracket_5"))
        rules["permanent_fast_mana"] = names(data.get("permanent_fast_mana"))
        if data.get("max_tutors_below_bracket_4") is not None:
            rules["max_tutors_below_bracket_4"] = int(data["max_tutors_below_bracket_4"])
        break
    return rules


def apply_game_changer_rules(game_changers, rules):
    return (set(game_changers) | rules["gc_add"]) - rules["gc_remove"]


def _load_pickle(path):
    if os.path.exists(path):
        with open(path, "rb") as f:
            return pickle.load(f)
    return None


class BracketAuditor:
    """Checks a decklist against the rules of its bracket using cached data only."""

    def __init__(self, cache_dir):
        self.rules = load_commander_rules(cache_dir)
        cached = _load_pickle(os.path.join(cache_dir, "scryfall_game_changers.pkl")) or set()
        self.game_changers = apply_game_changer_rules(cached, self.rules)
        self.game_changer_categories = _load_pickle(
            os.path.join(cache_dir, "scryfall_game_changer_categories.pkl")
        ) or {}
        scryfall = _load_pickle(os.path.join(cache_dir, "scryfall_data.pkl")) or {}
        self.legality = {}
        for name, data in scryfall.items():
            if len(data) == 5:
                self.legality[_key(name)] = data[2]
                self.legality[_key(data[0])] = data[2]

    def is_game_changer(self, name):
        return _key(name) in self.game_changers

    def is_fast_mana(self, name):
        key = _key(name)
        return key in self.rules["permanent_fast_mana"] or \
            self.game_changer_categories.get(key) == "fastmana"

    def is_banned(self, name):
        key = _key(name)
        if key in self.rules["unbanned"]:
            return False
        return key in self.rules["banned"] or self.legality.get(key) is False

    def _estimate(self, commander, card_names):
        """POST the list to Commander Spellbook; None when the service is unreachable."""
        payload = {
            "commanders": [{"card": commander, "quantity": 1}],
            "main": [{"card": name, "quantity": 1} for name in card_names],
        }
        try:
            response = requests.post(
                SPELLBOOK_URL,
                json=payload,
                timeout=float(_BRACKET_DEFAULTS["spellbook_timeout_seconds"]),
                headers={"User-Agent": str(_BRACKET_DEFAULTS["user_agent"])},
            )
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as e:
            print(f"   -> Commander Spellbook check skipped for {commander}: {e}")
            return None

    def two_card_combos(self, commander, card_names):
        """Return [(card, card)] for definite two-card combos in the list."""
        data = self._estimate(commander, card_names)
        combos = []
        for combo in (data or {}).get("combos", []):
            if combo.get("definitelyTwoCard"):
                names = tuple(u["card"]["name"] for u in combo["combo"]["uses"])
                if len(names) == 2:
                    combos.append(names)
        return combos

    def spellbook_violations(self, commander, card_names, bracket):
        """Ask Commander Spellbook about combos, extra turns and mass land denial.

        Returns [] when the service is unreachable.
        """
        bracket = str(bracket)
        if bracket not in MAX_GAME_CHANGERS:
            return []
        data = self._estimate(commander, card_names)
        if data is None:
            return []

        found = []
        extra_turns = [c["card"]["name"] for c in data.get("cards", []) if c.get("extraTurn")]
        if bracket in ("1", "2", "3") and len(extra_turns) > 1:
            found += [(n, f"Extra turn ({len(extra_turns)} in deck, only 1 allowed)") for n in extra_turns]
        if bracket in ("1", "2", "3", "4"):
            found += [
                (c["card"]["name"], "Mass land denial")
                for c in data.get("cards", []) if c.get("massLandDenial")
            ]
        if bracket in ("1", "2", "3"):
            for combo in data.get("combos", []):
                if not combo.get("definitelyTwoCard"):
                    continue
                names = [u["card"]["name"] for u in combo["combo"]["uses"]]
                for name in names:
                    others = " + ".join(n for n in names if n != name)
                    found.append((name, f"Two-card combo with {others}"))
        return found

    def violations(self, card_names, bracket, commander=None, preferred=frozenset()):
        """Return [(card, reason)] for cards that break the bracket's restrictions.

        When a cap is exceeded only the excess cards are flagged, starting with
        cards whose normalized name is not in `preferred` (the scanner's picks).
        """
        bracket = str(bracket)
        found = {}

        def flag(card, reason):
            reasons = found.setdefault(card, [])
            if reason not in reasons:
                reasons.append(reason)

        def excess(cards, cap):
            ordered = sorted(cards, key=lambda c: _key(c) in preferred)
            return ordered[:max(0, len(cards) - cap)]

        if commander:
            by_key = {_key(c): c for c in card_names}
            for card, reason in self.spellbook_violations(commander, card_names, bracket):
                flag(by_key.get(_key(card), card), reason)

        game_changers = [c for c in card_names if self.is_game_changer(c)]
        cap = max_game_changers(bracket)
        if len(game_changers) > cap:
            reason = (
                f"Game Changer (Bracket {bracket} allows none)" if cap == 0
                else f"Game Changer ({len(game_changers)} in deck, Bracket {bracket} allows {cap})"
            )
            for card in excess(game_changers, cap):
                flag(card, reason)

        fast_mana = [c for c in game_changers if self.is_fast_mana(c)]
        if bracket == "3":
            for card in fast_mana:
                flag(card, "Permanent Fast Mana (not allowed in Bracket 3)")
        elif bracket == "4" and len(fast_mana) > MAX_FAST_MANA_BRACKET_4:
            for card in excess(fast_mana, MAX_FAST_MANA_BRACKET_4):
                flag(card, f"Permanent Fast Mana ({len(fast_mana)} in deck, max {MAX_FAST_MANA_BRACKET_4})")

        for card in card_names:
            if self.is_banned(card):
                flag(card, "Banned in Commander")

        return sorted((card, "; ".join(reasons)) for card, reasons in found.items())


# Compatibility namespace for tests/older code.
class _BracketRulesNamespace:
    pass

bracket_rules = _BracketRulesNamespace()
bracket_rules.SPELLBOOK_URL = SPELLBOOK_URL
bracket_rules.MAX_GAME_CHANGERS = MAX_GAME_CHANGERS
bracket_rules.UNLIMITED = UNLIMITED
bracket_rules.DEFAULT_BRACKET = DEFAULT_BRACKET
bracket_rules.MAX_FAST_MANA_BRACKET_4 = MAX_FAST_MANA_BRACKET_4
bracket_rules.max_game_changers = max_game_changers
bracket_rules._key = _key
bracket_rules._search_paths = _search_paths
bracket_rules.load_commander_rules = load_commander_rules
bracket_rules.apply_game_changer_rules = apply_game_changer_rules
bracket_rules.BracketAuditor = BracketAuditor


# ---- Interaction classifier (merged) ----
_INTERACTION_DEFAULTS = (CONFIG.get("interaction") or {})
DEFAULT_CONFIG = dict(_INTERACTION_DEFAULTS)


def load_interaction_config(cache_dir=None, config_path=None):
    """Return the interaction section of the cache config."""
    return load_config(cache_dir, config_path)["interaction"]


def _compile_patterns(patterns):
    qual = patterns.get("qualifier", "")
    noun = patterns.get("noun", "")

    def fmt(value):
        if isinstance(value, list):
            value = "|".join(value)
        # Only substitute known placeholders; regex quantifiers like {2} must remain.
        return str(value).replace("{QUAL}", qual).replace("{NOUN}", noun)

    rules = {}
    for cat, pat in (patterns.get("rules") or {}).items():
        rules[cat] = re.compile(fmt(pat))
    return {
        "rules": rules,
        "spot_destroy_exile": re.compile(fmt(patterns["spot_destroy_exile"])),
        "graveyard_from": re.compile(fmt(patterns["graveyard_from"])),
        "reminder": re.compile(fmt(patterns["reminder"])),
        "free_alt": re.compile(fmt(patterns["free_alt"])),
        "one_sided": re.compile(fmt(patterns["one_sided"])),
    }


_CONFIG = load_interaction_config()
DEFAULT_MIN_INTERACTION = int(_CONFIG["min_interaction"])
TAG_CACHE_TTL_SECONDS = int(_CONFIG["tag_cache_ttl_seconds"])
USER_AGENT = str(_CONFIG["user_agent"])
CATEGORIES = tuple(_CONFIG["categories"])
STACK_ROLES = frozenset(_CONFIG["stack_roles"])
ORACLE_TAG_QUERIES = {k: tuple(v) for k, v in (_CONFIG.get("oracle_tag_queries") or {}).items()}
EXCLUDED_NON_INTERACTION = frozenset(str(x).lower() for x in (_CONFIG.get("excluded_non_interaction") or []))
TUTOR_ORACLE_PATTERNS = tuple(_CONFIG.get("tutor_oracle_patterns") or [])
_PATTERNS = _compile_patterns(_CONFIG.get("patterns") or {})
_RULES = _PATTERNS["rules"]
_SPOT_DESTROY_EXILE_RE = _PATTERNS["spot_destroy_exile"]
_GRAVEYARD_FROM_RE = _PATTERNS["graveyard_from"]
_REMINDER_RE = _PATTERNS["reminder"]
_FREE_ALT_RE = _PATTERNS["free_alt"]
_ONE_SIDED_RE = _PATTERNS["one_sided"]
_TUTOR_ORACLE_RE = re.compile("|".join(TUTOR_ORACLE_PATTERNS)) if TUTOR_ORACLE_PATTERNS else re.compile(r"$^")
_LAND_TUTOR_RE = re.compile(
    r"search\b[^.]*\b(?:basic land|land|plains|island|swamp|mountain|forest|gate|desert|locus) cards?\b",
    re.I,
)


def _extract_meta(card):
    faces = card.get("card_faces")
    if faces and not card.get("oracle_text"):
        text = "\n//\n".join(f.get("oracle_text", "") for f in faces)
        tline = card.get("type_line") or " // ".join(f.get("type_line", "") for f in faces)
    else:
        text, tline = card.get("oracle_text", ""), card.get("type_line", "")
    return {"name": card.get("name", ""), "type_line": tline, "oracle_text": text, "cmc": float(card.get("cmc") or 0)}


def _classify(name, meta=None, tags=None):
    key = normalize_name(name)
    if key in EXCLUDED_NON_INTERACTION or name.lower() in EXCLUDED_NON_INTERACTION:
        return (), ""
    hits = {c for c in CATEGORIES if tags and (key in tags.get(c, ()) or name.lower() in tags.get(c, ()))}
    source = "scryfall_otag" if hits else "oracle_text"
    for raw_face in ((meta or {}).get("oracle_text") or "").lower().split("\n//\n"):
        face = _REMINDER_RE.sub("", raw_face).strip()
        if not face:
            continue
        hits.update(cat for cat, pat in _RULES.items() if pat.search(face))
        m = _SPOT_DESTROY_EXILE_RE.search(face)
        if m and not _GRAVEYARD_FROM_RE.search(face[face.rfind(".", 0, m.start()) + 1 : face.find(".", m.end()) if face.find(".", m.end()) != -1 else len(face)]):
            hits.add("spot_removal")
        if "overload" in face and not (hits & {"spot_removal", "stack_interaction"}):
            hits.discard("board_wipe")
    return tuple(c for c in CATEGORIES if c in hits), (source if hits else "")


def classify_card_meta(name, meta=None, tags=None):
    """Return interaction categories for a card (empty tuple if non-interaction)."""
    return _classify(name, meta=meta, tags=tags)[0]


def is_free_or_cheap_interaction(meta):
    """True for 0-2 MV spells, lands, or free/alternate-cost spells."""
    if not meta:
        return False
    if "land" in (meta.get("type_line") or "").lower().split(" // ")[0] or float(meta.get("cmc") or 0) <= 2:
        return True
    return bool(_FREE_ALT_RE.search((meta.get("oracle_text") or "").lower()))


def is_slow_board_wipe(meta, roles):
    """True for symmetric, non-free sorcery board wipes with MV >= 4."""
    if not meta or "board_wipe" not in roles or set(roles) & (STACK_ROLES | {"spot_removal", "stax_hate"}):
        return False
    text = (meta.get("oracle_text") or "").lower()
    return (
        "instant" not in (meta.get("type_line") or "").lower()
        and "flash" not in text
        and not is_free_or_cheap_interaction(meta)
        and not _ONE_SIDED_RE.search(text)
        and float(meta.get("cmc") or 0) >= 4
    )


class InteractionClassifier:
    """Lazy, disk-cached classifier backed by Scryfall oracle tags and metadata."""

    def __init__(self, cache_dir, session=None, config_path=None):
        self.cache_dir, self.session = cache_dir, session or requests
        self.config = load_interaction_config(cache_dir, config_path=config_path)
        self.user_agent = str(self.config.get("user_agent", USER_AGENT))
        self.request_delay = float(self.config["scryfall_request_delay_seconds"])
        self.request_timeout = float(self.config["scryfall_timeout_seconds"])
        self.tag_cache_ttl_seconds = int(self.config["tag_cache_ttl_seconds"])
        self.search_url = str(self.config["scryfall_search_url"])
        self.collection_url = str(self.config["scryfall_collection_url"])
        self.oracle_tag_queries = {k: tuple(v) for k, v in (self.config.get("oracle_tag_queries") or {}).items()}
        self.meta_cache_file = os.path.join(cache_dir, self.config["meta_cache_filename"])
        self.tags_cache_file = os.path.join(cache_dir, self.config["tags_cache_filename"])
        self._meta = self._tags = None
        self._dirty = False

    def _load(self, path, ttl=None):
        if not os.path.exists(path) or (ttl and time.time() - os.path.getmtime(path) > ttl):
            return None
        try:
            with open(path, "rb") as f:
                return pickle.load(f)
        except (OSError, pickle.PickleError, EOFError):
            return None

    def _save(self, data, path):
        os.makedirs(self.cache_dir, exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            pickle.dump(data, f)
        os.replace(tmp, path)

    def _fetch_tag(self, query):
        names, url, params = set(), self.search_url, {"q": f"{query} game:paper"}
        while url:
            time.sleep(self.request_delay)
            r = self.session.get(url, params=params, headers={"User-Agent": self.user_agent}, timeout=self.request_timeout)
            params = None
            if r.status_code != 200:
                break
            data = r.json()
            for card in data.get("data", []):
                if n := card.get("name", ""):
                    names.update((n.lower(), normalize_name(n)))
            url = data.get("next_page") if data.get("has_more") else None
        return names

    def _ensure_tags(self):
        if self._tags is not None:
            return self._tags
        cached = self._load(self.tags_cache_file, self.tag_cache_ttl_seconds)
        if cached and set(self.oracle_tag_queries).issubset(cached):
            self._tags = cached
            return self._tags
        tags = {cat: set() for cat in self.oracle_tag_queries}
        try:
            for cat, queries in self.oracle_tag_queries.items():
                for q in queries:
                    tags[cat].update(self._fetch_tag(q))
        except (requests.RequestException, ValueError):
            pass
        if any(tags.values()):
            self._save(tags, self.tags_cache_file)
            self._tags = tags
        else:
            self._tags = self._load(self.tags_cache_file) or tags
        return self._tags

    def _ensure_meta(self):
        if self._meta is None:
            self._meta = self._load(self.meta_cache_file) or {}
        return self._meta

    def prefetch(self, card_names):
        """Batch-fetch Scryfall metadata for uncached cards (retrying DFC front faces)."""
        meta = self._ensure_meta()
        missing = list(dict.fromkeys(
            n.rstrip(" *").strip() for n in card_names if normalize_name(n) not in meta
        ))
        batch_size = int(self.config["prefetch_batch_size"])
        for i in range(0, len(missing), batch_size):
            pending = missing[i : i + batch_size]
            for attempt in range(2):
                if not pending:
                    break
                try:
                    time.sleep(self.request_delay)
                    r = self.session.post(
                        self.collection_url,
                        json={"identifiers": [{"name": n} for n in pending]},
                        headers={"User-Agent": self.user_agent}, timeout=self.request_timeout,
                    )
                    if r.status_code != 200:
                        break
                    payload = r.json()
                    for card in payload.get("data", []):
                        rec = _extract_meta(card)
                        meta[normalize_name(rec["name"])] = meta[rec["name"].lower()] = rec
                        self._dirty = True
                    pending = (
                        [x["name"].split(" // ")[0].strip() for x in payload.get("not_found", []) if " // " in x.get("name", "")]
                        if attempt == 0 else []
                    )
                except (requests.RequestException, ValueError):
                    break
        self.save()

    def save(self):
        if self._dirty and self._meta is not None:
            self._save(self._meta, self.meta_cache_file)
            self._dirty = False

    def get_meta(self, card_name):
        meta = self._ensure_meta()
        return meta.get(card_name.lower()) or meta.get(normalize_name(card_name))

    def classify(self, card_name):
        """Return interaction categories for ``card_name``."""
        return classify_card_meta(card_name, meta=self.get_meta(card_name), tags=self._ensure_tags())

    def is_tutor(self, card_name):
        """Return True when the card is a tutor (oracle tag or oracle-text pattern)."""
        tags = self._ensure_tags()
        key = normalize_name(card_name)
        tutor_names = set((tags or {}).get("tutor", ()))
        if key in tutor_names or card_name.lower() in tutor_names:
            return True
        meta = self.get_meta(card_name) or {}
        text = (meta.get("oracle_text") or "").lower()
        if not text:
            return False
        return bool(_TUTOR_ORACLE_RE.search(text))

    def is_land_tutor(self, card_name):
        """Return True when the card's tutor/search effect finds lands."""
        meta = self.get_meta(card_name) or {}
        text = (meta.get("oracle_text") or "").lower()
        if not text:
            return False
        return bool(_LAND_TUTOR_RE.search(text))

    def analyze_cards(self, card_names):
        """Return the 5-category interaction report dictionary for ``card_names``."""
        self.prefetch(card_names)
        tags, by_cat, cards = self._ensure_tags(), {c: 0 for c in CATEGORIES}, []
        for name in card_names:
            meta = self.get_meta(name)
            cats, source = _classify(name, meta=meta, tags=tags)
            if not cats:
                continue
            for c in cats:
                by_cat[c] += 1
            cmc = (meta or {}).get("cmc", 0)
            cards.append({
                "name": meta["name"] if meta and meta.get("name") else name,
                "cmc": int(cmc) if float(cmc).is_integer() else cmc,
                "is_free_or_alt_cost": bool(_FREE_ALT_RE.search(((meta or {}).get("oracle_text") or "").lower())),
                "categories": list(cats),
                "source": source,
                "reason": f"Matched {', '.join(cats)} via {source}.",
            })
        return {"total_interaction": len(cards), "by_category": by_cat, "cards": cards}

    def backfill_priority(self, card_name, bracket):
        """Tie-break key favoring cheap/free stack answers over slow wipes in Brackets 4-5."""
        roles, meta = set(self.classify(card_name)), self.get_meta(card_name)
        cheap = 0 if is_free_or_cheap_interaction(meta) else 1
        stack = 0 if roles & STACK_ROLES else 1
        if str(bracket) in ("4", "5"):
            return (1 if is_slow_board_wipe(meta, roles) else 0, stack, cheap)
        return (0, cheap, stack)


class MTGDeckScanner:
    MAX_FAST_MANA_BRACKET_4 = MAX_FAST_MANA_BRACKET_4
    DEFAULT_SETTINGS = CONFIG["settings"]

    def __init__(
        self,
        cache_dir=None,
        config_file=None,
        rules_filename="commander_rules.yaml",
        min_percentage=None,
        min_interaction=None,
        debug=False,
    ):
        base_cache = os.getenv("CACHE_ROOT", os.path.abspath(os.path.dirname(__file__)))
        self.cache_dir = cache_dir or os.path.join(base_cache, "mtg_scanner_cache")
        self.debug = debug

        os.makedirs(self.cache_dir, exist_ok=True)

        self.config_file = config_file or os.path.join(self.cache_dir, USER_CONFIG_FILENAME)
        self.config_data = load_config(cache_dir=self.cache_dir, config_path=self.config_file)
        self.rules_filename = rules_filename
        self.urls_cache_file = os.path.join(self.cache_dir, "topdeck_urls_cache.pkl")
        self.scryfall_cache_file = os.path.join(self.cache_dir, "scryfall_data.pkl")
        self.deck_cache_file = os.path.join(self.cache_dir, "topdeck_deck_data.pkl")
        self.card_data_file = os.path.join(self.cache_dir, "card_data.yaml")
        self.excluded_file = self.card_data_file
        self.snapshot_file = os.path.join(self.cache_dir, "decklist_snapshots.yaml")
        self.needed_cards_file = self.card_data_file

        self.settings = self.config_data["settings"]
        self.min_percentage = self.settings["min_percentage"] if min_percentage is None else min_percentage
        self.min_interaction = self.settings["min_interaction"] if min_interaction is None else min_interaction
        self.min_decks_target = int(self.settings["min_decks_target"])
        self.min_usable_decks = int(self.settings["min_usable_decks"])
        self.target_lands_min = int(self.settings["target_lands_min"])
        self.target_lands_max = int(self.settings["target_lands_max"])
        self.instant_max_overage = int(self.settings["instant_max_overage"])
        self.topdeck_cache_ttl_seconds = int(self.settings["topdeck_cache_ttl_days"]) * 86400
        self.game_changer_cache_ttl_seconds = int(self.settings["game_changer_cache_ttl_days"]) * 86400
        self.scryfall_cache_flush_every = int(self.settings["scryfall_cache_flush_every"])
        self.scryfall_request_delay_seconds = float(self.settings["scryfall_request_delay_seconds"])
        self.scryfall_timeout_seconds = float(self.settings["scryfall_timeout_seconds"])
        self.user_agent = str(self.settings["user_agent"])
        self.type_order = list(self.settings["type_order"])
        self.type_hierarchy = tuple(self.settings["type_hierarchy"])
        self.ui_noise = list(self.settings["ui_noise"])
        self.basic_land_types = list(self.settings["basic_land_types"])
        self.basic_types_for_fill = list(self.settings["basic_types_for_fill"])
        self.fetch_land_names = {str(name).lower() for name in self.settings["fetch_land_names"]}

        self.commander_targets = self._load_config_urls()
        self.excluded_cards = self._load_exclusions()
        self.rules = self._load_commander_rules()
        self.game_changers = self._apply_game_changer_rules(self._fetch_game_changers())
        self._selected_pool = []
        self._combo_blocked = set()
        self._current_deck_list = None

        self.topdeck_cache = self._load_cache(self.urls_cache_file, ttl_seconds=self.topdeck_cache_ttl_seconds)
        self.deck_cache = self._load_cache(self.deck_cache_file)
        self.scryfall_cache = self._load_cache(self.scryfall_cache_file)
        self._scryfall_cache_dirty = 0
        self.deck_scraper = TopDeckDeckScraper(
            self.deck_cache, self.deck_cache_file, self._save_cache, debug=self.debug
        )
        self.interaction_classifier = InteractionClassifier(self.cache_dir)

    def _debug(self, message):
        if self.debug:
            print(message)

    def _setting(self, key):
        return (getattr(self, "settings", None) or CONFIG["settings"])[key]

    def _load_config_urls(self):
        config_data = self.config_data or {}
        if config_data and "commander_urls" in config_data:
            targets = []
            for item in config_data["commander_urls"]:
                if isinstance(item, dict):
                    targets.append(item)
                else:
                    targets.append({"url": item, "bracket": None})
            return targets

        print(f"Warning: {self.config_file} has no 'commander_urls'. Using empty list.")
        return []

    def _update_config_url(self, old_url, new_url):
        if not os.path.exists(self.config_file):
            return
        try:
            with open(self.config_file, "r", encoding="utf-8") as f:
                config_data = yaml.safe_load(f)

            if config_data and "commander_urls" in config_data:
                updated = False
                for i, item in enumerate(config_data["commander_urls"]):
                    if isinstance(item, dict) and item.get("url") == old_url:
                        config_data["commander_urls"][i]["url"] = new_url
                        updated = True
                        break
                    elif isinstance(item, str) and item == old_url:
                        config_data["commander_urls"][i] = new_url
                        updated = True
                        break

                if updated:
                    with open(self.config_file, "w", encoding="utf-8") as f:
                        yaml.dump(config_data, f, sort_keys=False, default_flow_style=False)
        except Exception as e:
            print(f"   -> Warning: Failed to write back to config file: {e}")

    def _load_exclusions(self):
        exclusions = {}
        card_data = load_card_data(self.card_data_file)
        for line in card_data["too_expensive_cards"] + card_data["excluded_cards"]:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            line = line.split("#", 1)[0].strip()
            if not line:
                continue
            if "->" in line:
                target, replacement = line.split("->", 1)
                exclusions[target.strip().lower()] = replacement.strip()
            else:
                exclusions[line.lower()] = None
        return exclusions

    def _load_commander_rules(self):
        return load_commander_rules(self.cache_dir, self.rules_filename)

    def _apply_game_changer_rules(self, game_changers):
        return apply_game_changer_rules(game_changers, self.rules)

    def _is_fast_mana(self, name):
        return self.get_scryfall_data(name)[4] == "fastmana"

    def _is_tutor(self, name):
        classifier = getattr(self, "interaction_classifier", None)
        if classifier is None or not hasattr(classifier, "is_tutor"):
            return False
        try:
            return bool(classifier.is_tutor(name))
        except Exception:
            return False

    def _is_land_tutor(self, name):
        """Land-search tutors are exempt from the low-bracket tutor cap."""
        classifier = getattr(self, "interaction_classifier", None)
        if classifier is None or not hasattr(classifier, "is_land_tutor"):
            return False
        try:
            return bool(classifier.is_land_tutor(name))
        except Exception:
            return False

    def _counts_toward_tutor_cap(self, name):
        return self._is_tutor(name) and not self._is_land_tutor(name)

    def _count_tutors_in_decklist(self, deck_list):
        return sum(
            int(entry.split(" ", 1)[0])
            for entries in (deck_list or {}).values()
            for entry in entries
            if self._counts_toward_tutor_cap(entry.split(" ", 1)[1].rstrip(" *"))
        )

    def _max_tutors_for_bracket(self, bracket):
        if str(bracket) in ("1", "2", "3"):
            rules = getattr(self, "rules", {}) or {}
            return int(rules.get("max_tutors_below_bracket_4", 3))
        return None

    def _is_card_allowed(self, card, scry_data, commander_name, bracket, gc_count, max_gc, verbose=False, tutor_count=None, max_tutors=None):
        """Centralized exclusion and bracket gatekeeper for all card-selection passes."""
        real_name, _, is_legal, is_gc = scry_data[:4]

        if (
            card in self.ui_noise
            or card.lower() == commander_name.lower()
            or real_name.lower() == commander_name.lower()
            or card.lower() in self.excluded_cards
            or real_name.lower() in self.excluded_cards
        ):
            return False

        if not is_legal:
            return False

        if (
            _key(card) in self._combo_blocked
            or _key(real_name) in self._combo_blocked
        ):
            return False

        if str(bracket) in ("1", "2", "3") and (
            card.lower() in self.rules.get("avoid_below_4", set())
            or real_name.lower() in self.rules.get("avoid_below_4", set())
        ):
            if verbose:
                print(f"   -> Bracket {bracket} avoids combo piece (below bracket 4). Excluded '{card}'.")
            return False

        if str(bracket) in ("1", "2", "3", "4") and (
            card.lower() in self.rules.get("avoid_below_5", set())
            or real_name.lower() in self.rules.get("avoid_below_5", set())
        ):
            if verbose:
                print(f"   -> Bracket {bracket} avoids combo piece (below bracket 5). Excluded '{card}'.")
            return False

        if is_gc and gc_count >= max_gc:
            if verbose:
                print(f"   -> Bracket {bracket} Game Changer cap reached. Excluded '{card}'.")
            return False

        if is_gc and self._is_fast_mana(real_name):
            if str(bracket) not in {str(b) for b in self._bracket_rule("fastmana_allowed_brackets")}:
                if verbose:
                    print(f"   -> Bracket {bracket} forbids Permanent Fast Mana. Excluded '{card}'.")
                return False
            if str(bracket) == "4":
                picked = sum(1 for c in self._selected_pool if self._is_fast_mana(c))
                if picked >= self.MAX_FAST_MANA_BRACKET_4:
                    if verbose:
                        print(f"   -> Bracket 4 fast mana cap reached. Excluded '{card}'.")
                    return False

        max_tutors_allowed = self._max_tutors_for_bracket(bracket) if max_tutors is None else max_tutors
        is_land = "land" in ((scry_data[1] or "").lower())
        if max_tutors_allowed is not None and not is_land and self._counts_toward_tutor_cap(real_name):
            current_tutors = self._count_tutors_in_decklist(self._current_deck_list) if tutor_count is None else tutor_count
            if self._current_deck_list is None and tutor_count is None:
                current_tutors = sum(1 for c in self._selected_pool if self._counts_toward_tutor_cap(c))
            if current_tutors >= max_tutors_allowed:
                if verbose:
                    print(f"   -> Bracket {bracket} tutor cap reached ({max_tutors_allowed}). Excluded '{card}'.")
                return False

        return True

    def _fetch_game_changers(self):
        gc_cache_file = os.path.join(self.cache_dir, "scryfall_game_changers.pkl")

        if os.path.exists(gc_cache_file):
            if time.time() - os.path.getmtime(gc_cache_file) < self.game_changer_cache_ttl_seconds:
                return self._load_cache(gc_cache_file)

        print("Fetching latest Game Changers list from Scryfall API...")
        gc_list = set()
        url = self._setting("scryfall_game_changers_url")

        try:
            while url:
                time.sleep(self.scryfall_request_delay_seconds)
                response = requests.get(
                    url,
                    headers={"User-Agent": self.user_agent},
                    timeout=self.scryfall_timeout_seconds,
                )
                if response.status_code == 200:
                    data = response.json()
                    for card in data.get("data", []):
                        gc_list.add(card["name"].lower())
                    url = data.get("next_page") if data.get("has_more") else None
                else:
                    break

            if gc_list:
                self._save_cache(gc_list, gc_cache_file)
                return gc_list
        except Exception:
            pass

        if os.path.exists(gc_cache_file):
            return self._load_cache(gc_cache_file)
        return set()

    def _load_cache(self, filepath, ttl_seconds=None):
        if os.path.exists(filepath):
            if ttl_seconds and (time.time() - os.path.getmtime(filepath) > ttl_seconds):
                print(f"Cache expired for {os.path.basename(filepath)}. Fetching fresh data...")
                return {}
            with open(filepath, "rb") as f:
                return pickle.load(f)
        return {}

    def _save_cache(self, cache_dict, filepath):
        temp_path = filepath + ".tmp"
        with open(temp_path, "wb") as f:
            pickle.dump(cache_dict, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp_path, filepath)

    def _save_scryfall_cache(self):
        if self._scryfall_cache_dirty:
            self._save_cache(self.scryfall_cache, self.scryfall_cache_file)
            self._scryfall_cache_dirty = 0

    def _mark_scryfall_cache_dirty(self):
        self._scryfall_cache_dirty += 1
        flush_every = int(getattr(self, "scryfall_cache_flush_every", self._setting("scryfall_cache_flush_every")))
        if self._scryfall_cache_dirty >= flush_every:
            self._save_scryfall_cache()

    def _load_snapshots(self):
        return load_yaml_data(self.snapshot_file)

    def _find_new_cards(self, snapshot_key, deck_list):
        """Return cards absent from the previous run's list and save the current list.

        Returns None when no earlier snapshot exists, so a first run is not
        reported as entirely new.
        """
        current = {
            entry.split(" ", 1)[1]: category
            for category, entries in deck_list.items()
            for entry in entries
        }
        snapshots = self._load_snapshots()
        previous = snapshots.get(snapshot_key)
        snapshots[snapshot_key] = sorted(current)
        try:
            save_yaml_data(self.snapshot_file, snapshots)
        except (OSError, yaml.YAMLError) as e:
            print(f"   -> Warning: Failed to save decklist snapshot: {e}")
        if previous is None:
            return None
        return sorted((name, cat) for name, cat in current.items() if name not in set(previous))

    def _save_recommended_deck(self, commander_name, bracket, deck_list):
        """Persist the full recommended list (with counts) for other scripts to read."""
        path = os.path.join(os.path.dirname(self.snapshot_file), "recommended_decks.yaml")
        decks = load_yaml_data(path)
        decks = {
            key: value for key, value in decks.items()
            if value.get("commander") != commander_name
        }
        decks[f"{commander_name}|{bracket}"] = {
            "commander": commander_name,
            "bracket": bracket,
            "updated": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "deck": {category: entries for category, entries in deck_list.items() if entries},
        }
        try:
            save_yaml_data(path, decks)
        except (OSError, yaml.YAMLError) as e:
            print(f"   -> Warning: Failed to save recommended deck: {e}")

    def _refresh_needed_cards(self):
        """Rebuild the shared needed-cards file from cards missing in the Moxfield cache.

        The dip detector and Mighty Meeple scanner both read this file.
        """
        base_dir = os.path.dirname(self.cache_dir)
        decks_dir = os.path.join(base_dir, "moxfield_cache", "decks")
        recommended_file = os.path.join(self.cache_dir, "recommended_decks.yaml")
        if not os.path.isdir(decks_dir) or not os.path.exists(recommended_file):
            return
        try:
            changes = build_changes(
                recommended_file, decks_dir,
                load_keep_cards(self.card_data_file),
                auditor=bracket_rules.BracketAuditor(self.cache_dir),
            )
            needed = write_needed_cards(changes, self.needed_cards_file)
            save_yaml_data(os.path.join(self.cache_dir, "deck_changes.yaml"), changes)
            print(f"\n{len(needed)} recommended cards are missing from your Moxfield decks; "
                  f"run mtg_deck_changes.py for per-deck adds and cuts.")
        except (OSError, ValueError, KeyError, yaml.YAMLError) as e:
            print(f"   -> Warning: Failed to update needed cards file: {e}")

    def auto_scroll_to_bottom(self, page, max_scrolls=None):
        if max_scrolls is None:
            max_scrolls = int(self._setting("auto_scroll_max_scrolls"))
        wait_ms = int(self._setting("auto_scroll_wait_ms"))
        load_more_timeout_ms = int(self._setting("auto_scroll_load_more_timeout_ms"))
        last_height = page.evaluate("document.body.scrollHeight")
        for _ in range(max_scrolls):
            page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            page.wait_for_timeout(wait_ms)

            # Click any pagination / "Load More" button if edhtop16 batches at 48 entries
            load_more = page.locator("button:has-text('Load More'), button:has-text('Show More')").first
            if load_more.count() > 0 and load_more.is_visible():
                try:
                    load_more.click(timeout=load_more_timeout_ms)
                    page.wait_for_timeout(wait_ms)
                except Exception:
                    pass

            new_height = page.evaluate("document.body.scrollHeight")
            if new_height == last_height:
                return
            last_height = new_height
        print(f"Warning: Auto-scroll reached its {max_scrolls}-step limit; continuing with loaded links.")

    def get_topdeck_urls(self, page, commander_url, force_refresh=False):
        if commander_url in self.topdeck_cache and not force_refresh:
            return self.topdeck_cache[commander_url]

        page.goto(commander_url, wait_until="domcontentloaded", timeout=int(self._setting("page_load_timeout_ms")))
        page.wait_for_timeout(int(self._setting("page_wait_ms")))
        self.auto_scroll_to_bottom(page)

        all_links = page.evaluate("() => Array.from(document.querySelectorAll('a')).map(a => a.href)")
        potential_decks = list(set(link for link in all_links if "/decklist/" in link.lower()))

        urls = [f"{link}?format=topdeck" for link in potential_decks]
        self.topdeck_cache[commander_url] = urls
        self._save_cache(self.topdeck_cache, self.urls_cache_file)
        return urls

    def _bracket_rule(self, key):
        """Read a bracket_rules value from this scanner's config (or the loaded config)."""
        rules = (getattr(self, "config_data", None) or CONFIG).get("bracket_rules") or _BRACKET_DEFAULTS
        return rules[key]

    def _game_changer_category_rank(self, card, bracket=None):
        """Tie-break rank for a card's Game Changer category (lower is better)."""
        priority = tuple(self._bracket_rule("game_changer_category_priority"))
        category = getattr(self, "game_changer_categories", {}).get(_key(card))
        if category == "fastmana" and str(bracket) not in {
            str(b) for b in self._bracket_rule("fastmana_allowed_brackets")
        }:
            return len(priority)
        try:
            return priority.index(category)
        except ValueError:
            return len(priority)

    def _ranked_cards(self, card_counter, bracket=None):
        """Most popular first; ties broken by Game Changer category, then permanents."""
        ranked = []
        pending = []
        for card, count in card_counter.most_common():
            if pending and pending[0][1] != count:
                ranked.extend(self._permanents_first(pending, bracket))
                pending = []
            pending.append((card, count))
        ranked.extend(self._permanents_first(pending, bracket))
        return ranked

    def _permanents_first(self, tied, bracket=None):
        if len(tied) < 2:
            return tied

        def is_spell(item):
            type_line = self.get_scryfall_data(item[0])[1]
            return "Instant" in type_line or "Sorcery" in type_line

        return sorted(tied, key=lambda item: (self._game_changer_category_rank(item[0], bracket), is_spell(item)))

    def _card_interaction_roles(self, card_name):
        classifier = getattr(self, "interaction_classifier", None)
        if classifier is None:
            return ()
        return classifier.classify(card_name)

    def _load_moxfield_keep_context(self, commander_name):
        """Return ``(keep_names, current_cards)`` for the commander's Moxfield deck cache."""
        cache_dir = getattr(
            self, "cache_dir",
            os.getenv("CACHE_ROOT", os.path.abspath(os.path.dirname(__file__)))
            + os.sep + "mtg_scanner_cache",
        )
        card_data_file = getattr(
            self, "card_data_file", os.path.join(cache_dir, "card_data.yaml")
        )
        keep_by_deck = load_keep_cards(card_data_file)
        decks_dir = os.path.join(os.path.dirname(cache_dir), "moxfield_cache", "decks")
        deck_file = None
        if os.path.isdir(decks_dir):
            for filename in os.listdir(decks_dir):
                candidate = os.path.join(decks_dir, filename)
                if filename.endswith(".txt") and parse_moxfield_deck(candidate)[0] == normalize_card(commander_name):
                    deck_file = candidate
                    break
        if not deck_file or not os.path.isfile(deck_file):
            return set(), {}
        _, current_cards = parse_moxfield_deck(deck_file)
        keep_names = keep_by_deck.get("*", set()) | keep_by_deck.get(
            os.path.splitext(os.path.basename(deck_file))[0].lower(), set()
        )
        return keep_names, current_cards

    def _deck_interaction_summary(self, deck_list):
        """Return (total_interaction_count, role_counter) across non-Commander cards."""
        total = 0
        role_counts = Counter()
        for category, entries in deck_list.items():
            if category == "Commander":
                continue
            for entry in entries:
                name = entry.split(" ", 1)[1].rstrip(" *")
                roles = self._card_interaction_roles(name)
                if roles:
                    total += int(entry.split(" ", 1)[0])
                    role_counts.update(roles)
        return total, role_counts

    def _ranked_interaction_candidates(self, card_counter, bracket):
        """Rank interaction cards by popularity, prioritizing cheap stack answers in Brackets 4-5."""
        classifier = getattr(self, "interaction_classifier", None)
        candidates = []
        for card, count in card_counter.items():
            roles = self._card_interaction_roles(card)
            if not roles:
                continue
            if classifier is not None:
                slow_wipe, first_tie, second_tie = classifier.backfill_priority(card, bracket)
            else:
                slow_wipe, first_tie, second_tie = 0, 0, 0
            sort_key = (
                (slow_wipe, -count, first_tie, second_tie, card.lower())
                if str(bracket) in ("4", "5")
                else (-count, first_tie, second_tie, card.lower())
            )
            candidates.append((sort_key, card, count, roles))
        candidates.sort(key=lambda item: item[0])
        return [(card, count, roles) for _, card, count, roles in candidates]

    def _resolve_two_card_combos(self, pool, card_counter, commander_name, bracket,
                                 max_gc, target_non_basics, target_spells):
        """Brackets 1-3 forbid two-card combos: drop both pieces and refill."""
        if str(bracket) not in ("1", "2", "3"):
            return
        auditor = bracket_rules.BracketAuditor(self.cache_dir)
        for _ in range(10):
            combos = auditor.two_card_combos(commander_name, pool)
            changed = False
            for names in combos:
                keys = {_key(n) for n in names}
                members = [c for c in pool if _key(c) in keys]
                if len(members) < 2:
                    continue
                for card in members:
                    pool.remove(card)
                self._combo_blocked |= keys
                print(f"   -> Bracket {bracket} two-card combo ({' + '.join(names)}). Dropped both pieces.")
                changed = True
            if not changed:
                return
            self._refill_pool(pool, card_counter, commander_name, bracket,
                              max_gc, target_non_basics, target_spells)

    def _refill_pool(self, pool, card_counter, commander_name, bracket,
                     max_gc, target_non_basics, target_spells):
        def tally():
            lands = spells = gcs = 0
            for card in pool:
                data = self.get_scryfall_data(card)
                if self.categorize_card(data[1]) == "Land":
                    lands += 1
                else:
                    spells += 1
                gcs += bool(data[3])
            return lands, spells, gcs

        lands, spells, gcs = tally()
        for card, _ in self._ranked_cards(card_counter, bracket):
            if lands >= target_non_basics and spells >= target_spells:
                break
            if (
                card in pool
                or card in self.ui_noise
                or card.lower() == commander_name.lower()
                or card.lower() in self.excluded_cards
            ):
                continue
            data = self.get_scryfall_data(card)
            if not self._is_card_allowed(card, data, commander_name, bracket, gcs, max_gc):
                continue
            if self.categorize_card(data[1]) == "Land":
                if lands >= target_non_basics:
                    continue
                lands += 1
            else:
                if spells >= target_spells:
                    continue
                spells += 1
            pool.append(card)
            gcs += bool(data[3])

    def get_scryfall_data(self, card_name):
        real_name, type_line, is_legal, is_gc, category = self._get_scryfall_data(card_name)
        # Optional local legality overrides win over the Scryfall card record.
        lowered = {real_name.lower(), card_name.lower()}
        if lowered & self.rules["unbanned"]:
            is_legal = True
        if lowered & self.rules["banned"]:
            is_legal = False
        is_gc = bool(lowered & self.game_changers)
        return real_name, type_line, is_legal, is_gc, category

    def _get_scryfall_data(self, card_name):
        if card_name in self.scryfall_cache:
            return self.scryfall_cache[card_name]

        time.sleep(self.scryfall_request_delay_seconds)

        named_url = self._setting("scryfall_named_url")
        url = f"{named_url}?exact={quote(card_name)}"
        try:
            response = requests.get(
                url, headers={"User-Agent": self.user_agent}, timeout=self.scryfall_timeout_seconds
            )

            if response.status_code != 200:
                time.sleep(self.scryfall_request_delay_seconds)
                url = f"{named_url}?fuzzy={quote(card_name)}"
                response = requests.get(
                    url, headers={"User-Agent": self.user_agent}, timeout=self.scryfall_timeout_seconds
                )

            if response.status_code == 200:
                res_data = response.json()
                type_line = res_data.get("type_line", "")
                if "card_faces" in res_data and not type_line:
                    type_line = res_data["card_faces"][0].get("type_line", "")

                legalities = res_data.get("legalities", {})
                is_legal = legalities.get("commander") == "legal"

                if "Sticker" in type_line or "Attraction" in type_line:
                    is_legal = False

                real_name = res_data.get("name", card_name)
                is_gc = (
                    real_name.lower() in self.game_changers
                    or card_name.lower() in self.game_changers
                )

                result = (real_name, type_line, is_legal, is_gc)
                result += (res_data.get("game_changer_category"),)
                self.scryfall_cache[card_name] = result
                self._mark_scryfall_cache_dirty()
                return result
        except Exception:
            pass

        is_gc = card_name.lower() in self.game_changers
        result = (card_name, "", True, is_gc, None)
        self.scryfall_cache[card_name] = result
        self._mark_scryfall_cache_dirty()
        return result

    def categorize_card(self, type_line):
        if not type_line:
            return "Creature"
        return next(
            (t for t in self.type_hierarchy if t.lower() in type_line.lower()),
            "Artifact",
        )

    def _select_recent_decks(self, page, commander_url):
        search_steps = [tuple(step) for step in self._setting("recent_search_windows")]
        parsed = urlparse(commander_url)
        other_params = [
            (key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
            if key not in ("timePeriod", "minEventSize")
        ]
        attempted = {}
        urls = []
        valid = []

        for time_period, min_size in search_steps:
            query = urlencode(other_params + [
                ("timePeriod", time_period), ("minEventSize", str(min_size)),
            ])
            target_url = urlunparse(parsed._replace(query=query))
            print(f"   -> Checking {time_period}, {min_size}+ players...", flush=True)
            urls = list(dict.fromkeys(self.get_topdeck_urls(page, target_url)))
            valid = []
            for i, url in enumerate(urls, 1):
                self._debug(f"   -> [DEBUG] Processing deck {i}/{len(urls)}.")
                if url not in attempted:
                    if i % 10 == 0:
                        print(f"      ...scraping deck {i}/{len(urls)}", flush=True)
                    attempted[url] = self.deck_scraper.scrape_deck_data(page, url)
                cards, basics = attempted[url]
                if cards or sum(basics.values()):
                    valid.append((cards, basics))
                min_usable = int(getattr(self, "min_usable_decks", self._setting("min_usable_decks")))
                if len(valid) >= min_usable:
                    break
            print(f"   -> {time_period}, {min_size}+ players: {len(valid)}/{len(urls)} usable decklists.")
            min_usable = int(getattr(self, "min_usable_decks", self._setting("min_usable_decks")))
            if len(valid) >= min_usable:
                break
        min_usable = int(getattr(self, "min_usable_decks", self._setting("min_usable_decks")))
        if len(valid) < min_usable:
            print(f"Warning: Only {len(valid)} usable decklists found across the maximum range.")
        return urls, valid

    def analyze_commander(self, page, commander_url, bracket=None):
        bracket = bracket or DEFAULT_BRACKET
        name_match = re.search(r"commander/([^?]+)", commander_url)
        commander_name = unquote(name_match.group(1)) if name_match else "Unknown Commander"

        bracket_text = f" (Bracket {bracket})" if bracket else ""
        print(f"\n{'=' * 60}\nGathering Consensus Data for: {commander_name}{bracket_text}\n{'=' * 60}")

        urls, valid_decks = self._select_recent_decks(page, commander_url)
        if not valid_decks:
            print(f"\nNo valid decklists could be processed for {commander_name}.")
            return

        raw_card_counter = Counter()
        card_counter = Counter()
        deck_card_lists = []
        deck_basic_counts = []
        total_basics = {
            "mountain": 0, "forest": 0, "plains": 0, "island": 0, "swamp": 0, "wastes": 0,
        }
        valid_deck_count = len(valid_decks)

        for cards, b_counts in valid_decks:
            raw_card_counter.update(cards)
            deck_card_lists.append(cards)
            deck_basic_counts.append(b_counts)

            processed_cards = set()
            for c in cards:
                c_lower = c.lower()
                if c_lower in self.excluded_cards:
                    replacement = self.excluded_cards[c_lower]
                    if replacement:
                        processed_cards.add(replacement)
                else:
                    processed_cards.add(c)

            card_counter.update(processed_cards)

            for k in total_basics:
                total_basics[k] += b_counts.get(k, 0)

        print(f"Using {valid_deck_count} of {len(urls)} decklists for land averages.")

        nonbasic_land_cards = set()
        total_instants_all_decks = 0
        total_fetchable_targets = {
            "Plains": 0, "Island": 0, "Swamp": 0, "Mountain": 0, "Forest": 0,
        }

        for land, total in total_basics.items():
            if land.capitalize() in total_fetchable_targets:
                total_fetchable_targets[land.capitalize()] += total

        raw_unique_cards = [
            card for card in raw_card_counter.keys()
            if card not in self.ui_noise and card.lower() != commander_name.lower()
        ]

        print(f"\nAnalyzing {len(raw_unique_cards)} unique cards for averages...")

        failed_lookups = []

        for idx, card in enumerate(raw_unique_cards, 1):
            print(
                f"Checking Scryfall typelines {idx}/{len(raw_unique_cards)}...",
                end="\r",
                flush=True,
            )
            scry_data = self.get_scryfall_data(card)
            type_line, is_legal = scry_data[1], scry_data[2]

            if not is_legal:
                continue

            if not type_line:
                failed_lookups.append(card)

            cat = self.categorize_card(type_line)
            if cat == "Land":
                nonbasic_land_cards.add(card)
                for land_type in total_fetchable_targets.keys():
                    if re.search(rf"\b{land_type}\b", type_line, re.IGNORECASE):
                        total_fetchable_targets[land_type] += raw_card_counter[card]
            elif cat == "Instant":
                total_instants_all_decks += raw_card_counter[card]

        if raw_unique_cards:
            print(" " * 80, end="\r")

        if failed_lookups:
            self._debug("\n   -> [DEBUG] The following cards failed Scryfall lookups and defaulted to 'Creature':")
            for f_card in failed_lookups:
                self._debug(f"      * {f_card}")

        classifier = getattr(self, "interaction_classifier", None)
        if classifier is not None:
            classifier.prefetch(raw_unique_cards)
        interaction_cards = {
            card for card in raw_unique_cards if self._card_interaction_roles(card)
        }
        deck_interaction_counts = [
            sum(card in interaction_cards for card in cards)
            for cards in deck_card_lists
        ]
        fallback_interaction = getattr(self, "min_interaction", DEFAULT_MIN_INTERACTION)
        source_interaction = round(median(deck_interaction_counts)) if interaction_cards else 0
        target_min_interaction = max(fallback_interaction, source_interaction)

        deck_nonbasic_counts = [
            sum(card in nonbasic_land_cards for card in cards)
            for cards in deck_card_lists
        ]
        deck_land_counts = [
            sum(basic_counts.values()) + nonbasic
            for basic_counts, nonbasic in zip(deck_basic_counts, deck_nonbasic_counts)
        ]
        median_lands = round(median(deck_land_counts))
        median_nonbasics = round(median(deck_nonbasic_counts))
        # A bounded median is a pragmatic compromise, not a proven mana-base model.
        # Revisit with bracket-appropriate mana sources and modal land/spell usage.
        target_lands_min = int(getattr(self, "target_lands_min", self._setting("target_lands_min")))
        target_lands_max = int(getattr(self, "target_lands_max", self._setting("target_lands_max")))
        instant_max_overage = int(getattr(self, "instant_max_overage", self._setting("instant_max_overage")))
        target_total_lands = max(target_lands_min, min(target_lands_max, median_lands))
        dynamic_min_instants = round(total_instants_all_decks / valid_deck_count)
        dynamic_max_instants = dynamic_min_instants + instant_max_overage

        if interaction_cards and source_interaction >= fallback_interaction:
            interaction_label = f"{target_min_interaction}+ Interaction (source median: {source_interaction})"
        elif interaction_cards:
            interaction_label = (
                f"{target_min_interaction}+ Interaction "
                f"(source median: {source_interaction}, fallback: {fallback_interaction})"
            )
        else:
            interaction_label = f"{target_min_interaction}+ Interaction (fallback: {fallback_interaction})"

        print(
            f"Targeting: {target_total_lands} Lands (source median: {median_lands}) | "
            f"{dynamic_min_instants}-{dynamic_max_instants} Instants | {interaction_label}"
        )

        avg_basics = {}
        total_avg_basics = 0
        for land, total in total_basics.items():
            avg = round(total / valid_deck_count)
            if avg > 0:
                avg_basics[land.capitalize()] = avg
                total_avg_basics += avg

        avg_fetchable = {}
        for land_type, total in total_fetchable_targets.items():
            avg = round(total / valid_deck_count)
            if avg > 0:
                avg_fetchable[land_type] = avg

        # Averaged basics can fill every land slot (e.g. 32 Swamps in a 31-land target),
        # so reserve the typical non-basic count and scale the basics down to fit.
        basic_budget = max(0, target_total_lands - median_nonbasics)
        if total_avg_basics > basic_budget:
            scale = basic_budget / total_avg_basics
            avg_basics = {land: int(n * scale) for land, n in avg_basics.items()}
            leftover = basic_budget - sum(avg_basics.values())
            for land in sorted(avg_basics, key=lambda k: total_basics[k.lower()], reverse=True):
                if leftover <= 0:
                    break
                avg_basics[land] += 1
                leftover -= 1
            avg_basics = {land: n for land, n in avg_basics.items() if n > 0}
            total_avg_basics = sum(avg_basics.values())
            avg_fetchable = {
                land: min(n, avg_basics.get(land, 0)) for land, n in avg_fetchable.items()
            }
            avg_fetchable = {land: n for land, n in avg_fetchable.items() if n > 0}

        print(f"Targeting Average Fetchable Subtypes: {avg_fetchable}")

        if str(bracket) in ["1", "2"]:
            max_gc = 0
        elif str(bracket) == "3":
            max_gc = 3
        elif str(bracket) == "4":
            max_gc = 6
        else:
            max_gc = 100
        show_gc_marker = str(bracket) in ["3", "4"]

        target_non_basics = max(0, target_total_lands - total_avg_basics)
        target_spells = 99 - target_total_lands

        high_consensus_pool = []
        self._selected_pool = high_consensus_pool
        self._combo_blocked = set()
        gc_count = 0
        added_non_basics = 0
        added_spells = 0

        # Pass 1: Primary consensus selection (>= min_percentage)
        for card, count in self._ranked_cards(card_counter, bracket):
            if (
                card in self.ui_noise
                or card.lower() == commander_name.lower()
                or card.lower() in self.excluded_cards
            ):
                continue

            if (count / valid_deck_count) >= self.min_percentage:
                scry_data = self.get_scryfall_data(card)
                if not self._is_card_allowed(
                    card, scry_data, commander_name, bracket, gc_count, max_gc, verbose=True
                ):
                    continue

                cat = self.categorize_card(scry_data[1])
                if cat == "Land":
                    if added_non_basics < target_non_basics:
                        high_consensus_pool.append(card)
                        added_non_basics += 1
                        if scry_data[3]:
                            gc_count += 1
                else:
                    if added_spells < target_spells:
                        high_consensus_pool.append(card)
                        added_spells += 1
                        if scry_data[3]:
                            gc_count += 1

            if added_non_basics >= target_non_basics and added_spells >= target_spells:
                break

        # Prefer spells appearing in at least 5% of decks, then use rarer eligible spells.
        for minimum_frequency in (0.05, 0):
            for card, count in self._ranked_cards(card_counter, bracket):
                if added_spells >= target_spells:
                    break
                if (
                    card in high_consensus_pool
                    or card in self.ui_noise
                    or card.lower() == commander_name.lower()
                    or card.lower() in self.excluded_cards
                ):
                    continue

                if (count / valid_deck_count) >= minimum_frequency:
                    scry_data = self.get_scryfall_data(card)
                    if not self._is_card_allowed(
                        card, scry_data, commander_name, bracket, gc_count, max_gc, verbose=False
                    ):
                        continue

                    if self.categorize_card(scry_data[1]) != "Land":
                        high_consensus_pool.append(card)
                        added_spells += 1
                        if scry_data[3]:
                            gc_count += 1

        self._resolve_two_card_combos(
            high_consensus_pool, card_counter, commander_name, bracket,
            max_gc, target_non_basics, target_spells,
        )
        gc_count = sum(1 for c in high_consensus_pool if self.get_scryfall_data(c)[3])
        added_non_basics = sum(
            1 for c in high_consensus_pool
            if self.categorize_card(self.get_scryfall_data(c)[1]) == "Land"
        )
        added_spells = len(high_consensus_pool) - added_non_basics

        deck_list = {t: [] for t in self.type_order}
        deck_list["Commander"] = [f"1 {commander_name}"]
        self._current_deck_list = deck_list

        current_count = 1
        for card in high_consensus_pool:
            scry_data = self.get_scryfall_data(card)
            real_name, type_line = scry_data[0], scry_data[1]
            category = self.categorize_card(type_line)

            display_name = f"{real_name} *" if (show_gc_marker and scry_data[3]) else real_name
            deck_list[category].append(f"1 {display_name}")
            current_count += 1

        # Pass 3: Trim excess Instants and refill with non-Land, non-Instant spells
        current_instants = len(deck_list["Instant"])
        if current_instants > dynamic_max_instants:
            to_cut = current_instants - dynamic_max_instants
            cards_removed = 0
            current_interaction, _ = self._deck_interaction_summary(deck_list)
            for card in reversed(high_consensus_pool):
                if cards_removed >= to_cut:
                    break

                real_name, _, _, is_gc = self.get_scryfall_data(card)[:4]
                matched_item = next(
                    (
                        item for item in deck_list["Instant"]
                        if item.startswith("1 ") and item[2:].rstrip(" *") in (card, real_name)
                    ),
                    None,
                )
                if matched_item:
                    is_interaction = bool(self._card_interaction_roles(real_name))
                    if is_interaction and current_interaction <= target_min_interaction:
                        continue
                    deck_list["Instant"].remove(matched_item)
                    current_count -= 1
                    cards_removed += 1
                    if is_interaction:
                        current_interaction -= 1
                    if is_gc:
                        gc_count = max(0, gc_count - 1)
                    print(f"   -> Cut '{card}' (Instant) to meet maximum cap of {dynamic_max_instants}.")

            refill_needed = cards_removed
            for card, _ in self._ranked_cards(card_counter, bracket):
                if refill_needed == 0:
                    break
                if (
                    card in high_consensus_pool
                    or card in self.ui_noise
                    or card.lower() == commander_name.lower()
                    or card.lower() in self.excluded_cards
                ):
                    continue

                scry_data = self.get_scryfall_data(card)
                cat = self.categorize_card(scry_data[1])
                if cat not in ["Land", "Instant"]:
                    if not self._is_card_allowed(
                        card, scry_data, commander_name, bracket, gc_count, max_gc, verbose=False
                    ):
                        continue

                    real_name = scry_data[0]
                    display_name = (
                        f"{real_name} *" if (show_gc_marker and scry_data[3]) else real_name
                    )
                    deck_list[cat].append(f"1 {display_name}")
                    high_consensus_pool.append(card)
                    current_count += 1
                    refill_needed -= 1
                    if scry_data[3]:
                        gc_count += 1

        # Pass 4: Backfill missing Instants while strictly enforcing all exclusions
        current_instants = len(deck_list["Instant"])
        if current_instants < dynamic_min_instants:
            instant_deficit = dynamic_min_instants - current_instants
            current_interaction, _ = self._deck_interaction_summary(deck_list)
            interaction_needed = max(0, target_min_interaction - current_interaction)
            next_best_instants = []
            eligible_instants = []
            for card, _ in self._ranked_cards(card_counter, bracket):
                if (
                    card in high_consensus_pool
                    or card in self.ui_noise
                    or card.lower() == commander_name.lower()
                    or card.lower() in self.excluded_cards
                ):
                    continue

                scry_data = self.get_scryfall_data(card)
                if self.categorize_card(scry_data[1]) == "Instant":
                    if not self._is_card_allowed(
                        card, scry_data, commander_name, bracket, gc_count, max_gc, verbose=False
                    ):
                        continue
                    eligible_instants.append((card, scry_data))

            if interaction_needed > 0:
                eligible_instants.sort(
                    key=lambda item: (0 if self._card_interaction_roles(item[0]) else 1)
                )

            for card, scry_data in eligible_instants:
                if not self._is_card_allowed(
                    card, scry_data, commander_name, bracket, gc_count, max_gc, verbose=False
                ):
                    continue
                next_best_instants.append(card)
                if scry_data[3]:
                    gc_count += 1
                if len(next_best_instants) == instant_deficit:
                    break

            instants_to_add = len(next_best_instants)
            cards_removed = 0
            for allow_interaction_cut in (False, True):
                for card in reversed(high_consensus_pool):
                    if cards_removed >= instants_to_add:
                        break

                    real_name, _, _, is_gc = self.get_scryfall_data(card)[:4]
                    if not allow_interaction_cut and self._card_interaction_roles(real_name):
                        continue
                    for category in self.type_order:
                        if category in ["Land", "Commander", "Instant"]:
                            continue

                        matched_item = next(
                            (
                                item for item in deck_list[category]
                                if item.startswith("1 ") and item[2:].rstrip(" *") in (card, real_name)
                            ),
                            None,
                        )
                        if matched_item:
                            deck_list[category].remove(matched_item)
                            current_count -= 1
                            cards_removed += 1
                            if is_gc:
                                gc_count = max(0, gc_count - 1)
                            print(f"   -> Cut '{card}' for required average Instants.")
                            break

            for card in next_best_instants:
                scry_data = self.get_scryfall_data(card)
                real_name = scry_data[0]
                display_name = (
                    f"{real_name} *" if (show_gc_marker and scry_data[3]) else real_name
                )
                deck_list["Instant"].append(f"1 {display_name}")
                current_count += 1
                print(f"   -> Added '{card}' (Instant) to meet dynamic average.")

        # Pass 4b: Backfill missing interaction using source popularity (fallback: min_interaction)
        # Account for allowed Moxfield keep_cards that will be pinned in consolidation so we
        # don't cut consensus staples (like Urborg) only to exceed the target with kept cards.
        keep_names_preview, keep_current_cards = self._load_moxfield_keep_context(commander_name)
        in_deck_preview = {
            normalize_card(entry.split(" ", 1)[1].rstrip(" *"))
            for entries in deck_list.values()
            for entry in entries
        }
        queued_keep_interaction = 0
        for keep_name, (k_display, k_count) in keep_current_cards.items():
            if keep_name not in keep_names_preview or keep_name in in_deck_preview:
                continue
            k_scry = self.get_scryfall_data(k_display)
            if not self._is_card_allowed(
                k_display, k_scry, commander_name, bracket, gc_count, max_gc
            ):
                continue
            if self._card_interaction_roles(k_scry[0]) or self._card_interaction_roles(k_display):
                queued_keep_interaction += k_count

        current_interaction, _ = self._deck_interaction_summary(deck_list)
        effective_interaction = current_interaction + queued_keep_interaction
        if effective_interaction < target_min_interaction:
            fetch_land_names = set(getattr(self, "fetch_land_names", self._setting("fetch_land_names")))
            fetchable_subtypes = tuple(getattr(self, "basic_land_types", self._setting("basic_land_types")))
            in_deck_names = {
                normalize_card(entry.split(" ", 1)[1].rstrip(" *"))
                for category, entries in deck_list.items()
                for entry in entries
            }

            def _find_non_interaction_spell_cut():
                for candidate in reversed(high_consensus_pool):
                    c_real, _, _, c_gc = self.get_scryfall_data(candidate)[:4]
                    if self._card_interaction_roles(c_real) or self._card_interaction_roles(candidate):
                        continue
                    for category in self.type_order:
                        if category in ["Land", "Commander"]:
                            continue
                        matched_item = next(
                            (
                                item for item in deck_list[category]
                                if item.startswith("1 ") and item[2:].rstrip(" *") in (candidate, c_real)
                            ),
                            None,
                        )
                        if matched_item:
                            return candidate, c_real, category, matched_item, c_gc
                return None

            def _find_utility_land_cut():
                for entry in reversed(deck_list["Land"]):
                    parts = entry.split(" ", 1)
                    if parts[0] != "1":
                        continue
                    l_name = parts[1].rstrip(" *")
                    if l_name.lower() in fetch_land_names:
                        continue
                    if self._card_interaction_roles(l_name):
                        continue
                    l_type = self.get_scryfall_data(l_name)[1]
                    if any(re.search(rf"\b{ft}\b", l_type, re.IGNORECASE) for ft in fetchable_subtypes):
                        continue
                    return entry, l_name, self.get_scryfall_data(l_name)[3]
                return None

            for card, _, roles in self._ranked_interaction_candidates(card_counter, bracket):
                if effective_interaction >= target_min_interaction:
                    break
                if (
                    card in self.ui_noise
                    or card.lower() == commander_name.lower()
                    or card.lower() in self.excluded_cards
                ):
                    continue
                scry_data = self.get_scryfall_data(card)
                real_name, type_line, _, is_gc = scry_data[:4]
                if (
                    normalize_card(card) in in_deck_names
                    or normalize_card(real_name) in in_deck_names
                ):
                    continue
                if not self._is_card_allowed(
                    card, scry_data, commander_name, bracket, gc_count, max_gc, verbose=False
                ):
                    continue

                cat = self.categorize_card(type_line)
                if cat == "Land":
                    land_cut = _find_utility_land_cut()
                    if not land_cut:
                        continue
                    cut_entry, cut_name, cut_is_gc = land_cut
                    deck_list["Land"].remove(cut_entry)
                    in_deck_names.discard(normalize_card(cut_name))
                    if cut_is_gc:
                        gc_count = max(0, gc_count - 1)
                    print(
                        f"   -> Cut '{cut_name}' (Utility Land) for interaction target "
                        f"({target_min_interaction})."
                    )
                else:
                    spell_cut = _find_non_interaction_spell_cut()
                    if not spell_cut:
                        break
                    cut_card, cut_real, cut_cat, cut_item, cut_is_gc = spell_cut
                    deck_list[cut_cat].remove(cut_item)
                    in_deck_names.discard(normalize_card(cut_card))
                    in_deck_names.discard(normalize_card(cut_real))
                    if cut_is_gc:
                        gc_count = max(0, gc_count - 1)
                    print(
                        f"   -> Cut '{cut_card}' for interaction target "
                        f"({target_min_interaction})."
                    )

                display_name = f"{real_name} *" if (show_gc_marker and is_gc) else real_name
                deck_list[cat].append(f"1 {display_name}")
                in_deck_names.add(normalize_card(card))
                in_deck_names.add(normalize_card(real_name))
                if is_gc:
                    gc_count += 1
                effective_interaction += 1
                print(
                    f"   -> Added '{real_name}' ({cat}, {', '.join(roles)}) "
                    f"to meet interaction target ({target_min_interaction})."
                )

        # Pass 5: Ensure the target land slots remain available
        current_lands = len(deck_list["Land"])
        slots_remaining = 100 - current_count
        if (current_lands + slots_remaining) < target_total_lands:
            deficit = target_total_lands - (current_lands + slots_remaining)
            cards_removed = 0
            for allow_interaction_cut in (False, True):
                for card in reversed(high_consensus_pool):
                    if cards_removed >= deficit:
                        break

                    real_name, _, _, is_gc = self.get_scryfall_data(card)[:4]
                    if not allow_interaction_cut and self._card_interaction_roles(real_name):
                        continue
                    for category in self.type_order:
                        if category in ["Land", "Commander", "Instant"]:
                            continue
                        matched_item = next(
                            (
                                item for item in deck_list[category]
                                if item.startswith("1 ") and item[2:].rstrip(" *") in (card, real_name)
                            ),
                            None,
                        )
                        if matched_item:
                            deck_list[category].remove(matched_item)
                            current_count -= 1
                            slots_remaining += 1
                            cards_removed += 1
                            if is_gc:
                                gc_count = max(0, gc_count - 1)
                            print(f"   -> Cut '{card}' for required land target.")
                            break

        # =====================================================================
        # BASIC LAND INJECTION
        # =====================================================================
        sorted_basics = sorted(total_basics.items(), key=lambda x: x[1], reverse=True)
        basic_types_to_use = [k.capitalize() for k, v in sorted_basics if v > 0]

        if not basic_types_to_use:
            basic_types_to_use = list(getattr(self, "basic_types_for_fill", self._setting("basic_types_for_fill")))

        land_slots = min(slots_remaining, max(0, target_total_lands - current_lands))
        for basic_name in basic_types_to_use:
            if avg_basics.get(basic_name, 0) > 0 and land_slots > 0:
                allocated = min(avg_basics[basic_name], land_slots)

                found_existing = False
                for i, entry in enumerate(deck_list["Land"]):
                    if entry.endswith(f" {basic_name}"):
                        old_count = int(entry.split(" ", 1)[0])
                        deck_list["Land"][i] = f"{old_count + allocated} {basic_name}"
                        found_existing = True
                        break
                if not found_existing:
                    deck_list["Land"].append(f"{allocated} {basic_name}")

                slots_remaining -= allocated
                land_slots -= allocated

        if land_slots > 0:
            distribution = {b: 0 for b in basic_types_to_use}
            idx = 0
            while land_slots > 0:
                distribution[basic_types_to_use[idx % len(basic_types_to_use)]] += 1
                slots_remaining -= 1
                land_slots -= 1
                idx += 1

            for basic_name, count in distribution.items():
                if count > 0:
                    found = False
                    for i, entry in enumerate(deck_list["Land"]):
                        if entry.endswith(f" {basic_name}"):
                            old_count = int(entry.split(" ", 1)[0])
                            deck_list["Land"][i] = f"{old_count + count} {basic_name}"
                            found = True
                            break
                    if not found:
                        deck_list["Land"].append(f"{count} {basic_name}")

        # =====================================================================
        # FETCHABLE TARGET SAFETY NET
        # =====================================================================
        current_fetchables = {land: 0 for land in getattr(self, "basic_land_types", self._setting("basic_land_types"))}
        fetch_land_names = set(getattr(self, "fetch_land_names", self._setting("fetch_land_names")))

        for land_entry in deck_list["Land"]:
            parts = land_entry.split(" ", 1)
            count = int(parts[0])
            land_name = parts[1]

            scry_data = self.get_scryfall_data(land_name)
            type_line = scry_data[1]

            for ft in current_fetchables.keys():
                if re.search(rf"\b{ft}\b", type_line, re.IGNORECASE):
                    current_fetchables[ft] += count

        deficits = {
            k: v - current_fetchables.get(k, 0)
            for k, v in avg_fetchable.items()
            if v > current_fetchables.get(k, 0)
        }

        if deficits:
            replaceable_lands = []
            for land_entry in deck_list["Land"]:
                parts = land_entry.split(" ", 1)
                count = int(parts[0])
                land_name = parts[1]
                scry_data = self.get_scryfall_data(land_name)
                type_line = scry_data[1]

                is_fetch = land_name.lower() in fetch_land_names
                has_subtype = any(
                    re.search(rf"\b{ft}\b", type_line, re.IGNORECASE)
                    for ft in current_fetchables.keys()
                )

                if not is_fetch and not has_subtype:
                    for _ in range(count):
                        replaceable_lands.append(land_name)

            replaceable_lands.reverse()
            # Cut non-interaction utility lands before interaction lands (e.g. channel/MDFC lands).
            replaceable_lands.sort(key=lambda l_name: bool(self._card_interaction_roles(l_name)))

            for ft, def_val in list(deficits.items()):
                while def_val > 0 and replaceable_lands:
                    to_cut = replaceable_lands.pop(0)
                    for i, entry in enumerate(deck_list["Land"]):
                        count_text, entry_name = entry.split(" ", 1)
                        if entry_name == to_cut:
                            old_count = int(count_text)
                            if old_count > 1:
                                deck_list["Land"][i] = f"{old_count - 1} {to_cut}"
                            else:
                                deck_list["Land"].pop(i)
                            break

                    basic_added = False
                    for i, entry in enumerate(deck_list["Land"]):
                        if entry.endswith(f" {ft}"):
                            old_count = int(entry.split(" ", 1)[0])
                            deck_list["Land"][i] = f"{old_count + 1} {ft}"
                            basic_added = True
                            break
                    if not basic_added:
                        deck_list["Land"].append(f"1 {ft}")

                    print(
                        f"   -> Cut '{to_cut}' (Utility Land) for Basic '{ft}' "
                        f"to meet fetchable subtype targets."
                    )
                    def_val -= 1

        # =====================================================================
        # FINAL CONSOLIDATION PASS
        # =====================================================================
        # Existing cards on the keep list occupy recommendation slots. Pin them
        # from the latest Moxfield cache, then make room in the same card type.
        keep_names, current_cards = self._load_moxfield_keep_context(commander_name)
        if current_cards:
            recommended_names = {
                normalize_card(entry.split(" ", 1)[1].rstrip(" *"))
                for entries in deck_list.values() for entry in entries
            }
            for keep_name, (display_name, count) in current_cards.items():
                if keep_name not in keep_names or keep_name in recommended_names:
                    continue
                scry_data = self.get_scryfall_data(display_name)
                if not self._is_card_allowed(
                    display_name, scry_data, commander_name, bracket, gc_count, max_gc
                ):
                    continue
                category = self.categorize_card(scry_data[1])
                if category not in deck_list or category == "Commander":
                    continue
                entry = f"{count} {scry_data[0]}"
                deck_list[category].append(entry)
                recommended_names.add(keep_name)
                recommended_names.add(normalize_card(scry_data[0]))
                slots_to_make = count
                non_land_order = tuple(dict.fromkeys(
                    (c for c in (category, "Creature", "Sorcery", "Artifact", "Enchantment", "Planeswalker", "Instant") if c != "Land" and c != "Commander")
                ))
                if category == "Land":
                    removal_passes = (
                        (("Land", False), ("Land", True))
                        + tuple((c, False) for c in non_land_order)
                        + tuple((c, True) for c in non_land_order)
                    )
                else:
                    # Exhaust non-land categories (non-interaction, then interaction)
                    # before ever cutting a land slot.
                    removal_passes = (
                        tuple((c, False) for c in non_land_order)
                        + tuple((c, True) for c in non_land_order)
                        + (("Land", False), ("Land", True))
                    )
                for remove_category, allow_interaction_cut in removal_passes:
                    if remove_category not in deck_list or remove_category == "Commander":
                        continue
                    for candidate in reversed(deck_list[remove_category][:]):
                        name = candidate.split(" ", 1)[1].rstrip(" *")
                        if normalize_card(name) in keep_names:
                            continue
                        if not allow_interaction_cut and self._card_interaction_roles(name):
                            continue
                        current_quantity = int(candidate.split(" ", 1)[0])
                        removed = min(slots_to_make, current_quantity)
                        if removed == current_quantity:
                            deck_list[remove_category].remove(candidate)
                        else:
                            deck_list[remove_category][deck_list[remove_category].index(candidate)] = (
                                f"{current_quantity - removed} {name}"
                            )
                        slots_to_make -= removed
                        if slots_to_make <= 0:
                            break
                    if slots_to_make <= 0:
                        break

        final_land_counts = Counter()
        for land_entry in deck_list["Land"]:
            parts = land_entry.split(" ", 1)
            count = int(parts[0])
            land_name = parts[1]
            final_land_counts[land_name] += count

        deck_list["Land"] = [f"{count} {name}" for name, count in final_land_counts.items()]

        total_cards = sum(int(entry.split(" ", 1)[0]) for entries in deck_list.values() for entry in entries)
        land_count = sum(final_land_counts.values())
        if (
            total_cards != self._setting("deck_size")
            or not self._setting("target_lands_min") <= land_count <= self._setting("target_lands_max")
        ):
            print(
                f"Warning: Could not build a complete deck within the land range: "
                f"{total_cards} cards, {land_count} lands."
            )

        print(f"\n\n### {commander_name} Meta Optimized Decklist")
        final_interaction, role_counts = self._deck_interaction_summary(deck_list)
        if final_interaction or interaction_cards:
            breakdown = ", ".join(f"{role}: {cnt}" for role, cnt in sorted(role_counts.items()))
            suffix = f" ({breakdown})" if breakdown else ""
            print(f"Interaction: {final_interaction}/{target_min_interaction} target{suffix}")
        new_cards = self._find_new_cards(f"{commander_name}|{bracket}", deck_list)
        self._save_recommended_deck(commander_name, bracket, deck_list)
        if new_cards:
            print(f"\n### New Since Last Run ({len(new_cards)})")
            for name, category in new_cards:
                print(f"{name} [{category}]")
        for category in self.type_order:
            cards_in_cat = deck_list[category]
            if cards_in_cat:
                cat_total = sum(int(c.split(" ", 1)[0]) for c in cards_in_cat)
                print(f"\n### {category} ({cat_total})")
                for card_entry in sorted(cards_in_cat, key=lambda x: x.split(" ", 1)[1]):
                    print(card_entry)
        self._save_scryfall_cache()

    def run(self):
        if not self.commander_targets:
            print(f"No URLs configured to scrape. Ensure your configuration file exists at: {self.config_file}")
            return

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(permissions=["clipboard-read", "clipboard-write"])
            page = context.new_page()

            for target in self.commander_targets:
                self.analyze_commander(page, target["url"], target.get("bracket"))

            browser.close()

        self._refresh_needed_cards()

def main(argv=None):
    parser = argparse.ArgumentParser(description="Analyze Commander decklists.")
    parser.add_argument(
        "--debug",
        action="store_true",
        help="show deck parsing and lookup diagnostics",
    )
    args = parser.parse_args(argv)
    scanner = MTGDeckScanner(debug=args.debug)
    scanner.run()


if __name__ == "__main__":
    main()
