"""Interaction classification and Scryfall metadata caching for MTGDeckScanner.

Uses curated Scryfall Tagger oracle tags plus compact oracle-text rules to sort
cards into the five cEDH interaction categories, cached separately from
``scryfall_data.pkl`` so its 5-tuple format stays intact.

Config is loaded from ``mtg_scanner_cache/mtg_interaction_config.yaml`` (or an
explicit path passed to ``load_interaction_config``/``InteractionClassifier``).
Missing config falls back to built-in defaults.
"""
import os
import pickle
import re
import time

import requests
import yaml

if __package__:
    from .mtg_bracket_rules import _key as normalize_name
else:
    from mtg_bracket_rules import _key as normalize_name

DEFAULT_CONFIG = {
    "min_interaction": 14,
    "tag_cache_ttl_seconds": 7 * 86400,
    "user_agent": "EDH-Builder-Script/1.0",
    "scryfall_request_delay_seconds": 0.1,
    "scryfall_timeout_seconds": 20,
    "scryfall_search_url": "https://api.scryfall.com/cards/search",
    "scryfall_collection_url": "https://api.scryfall.com/cards/collection",
    "meta_cache_filename": "scryfall_card_meta.pkl",
    "tags_cache_filename": "scryfall_interaction_tags.pkl",
    "categories": ["stack_interaction", "protection", "spot_removal", "board_wipe", "stax_hate"],
    "stack_roles": ["stack_interaction", "protection"],
    "oracle_tag_queries": {
        "stack_interaction": ["otag:counterspell", "otag:change-target", "otag:stifle"],
        "protection": ["otag:silence", "otag:protects-permanent"],
        "spot_removal": ["otag:edict"],
        "stax_hate": ["otag:rule-of-law", "otag:hatebear", "otag:graveyard-hate"],
    },
    "excluded_non_interaction": [
        "aetherflux reservoir", "archivist of oghma", "consecrated sphinx",
        "esper sentinel", "faerie mastermind", "ledger shredder", "mystic remora",
        "pollywog prodigy", "rhystic study", "smothering tithe", "tataru taru",
        "trouble in pairs",
    ],
    "patterns": {
        "qualifier": r"(?:(?:non\w+|attacking|blocking|tapped|untapped|legendary|mono\w+|face-down|colorless|multicolored|activated|triggered)\s+)*",
        "noun": (
            r"(?:artifacts?|enchantments?|creatures?|planeswalkers?|permanents?|spells?|lands?|nonland|nonbasic)"
            r"(?:(?:,\s*|\s+(?:or|and/or)\s+)(?:artifacts?|enchantments?|creatures?|planeswalkers?|permanents?|spells?|lands?))*"
        ),
        "rules": {
            "stack_interaction": [
                r"\bcounter target (?:spell|activated|triggered|noncreature|creature|instant|sorcery|artifact|enchantment|legendary|planeswalker)",
                r"\bcounter that spell\b",
                r"\bchange the target of target (?:spell|activated|triggered|ability)",
                r"\bchoose new targets for target spell\b",
                r"\bexile (?:target|any number of target) spells?\b",
            ],
            "protection": [
                r"\b(?:your opponents|opponents|players) can't cast spells (?:during|this turn)\b",
                r"\byou can't lose the game\b",
                r"\bspells you control can't be countered\b",
                r"\bcan't be countered by (?:blue|black|red|white|green)\b",
                r"\bcan't be the target of spells or abilities your opponents control\b",
                r"\b(?:target (?:creature|permanent)|(?:creatures|permanents) you control|all creatures|you and permanents you control|you) (?:gains?|have) (?:hexproof|indestructible|shroud|protection from)\b[^.]*\buntil end of turn\b",
                r"\bphases? out\b",
            ],
            "stax_hate": [
                r"\b(?:your opponents|opponents|players|each player) can't (?:cast|search|draw more than)\b",
                r"\bif an opponent would search a library\b",
                r"\b(?:permanent|creature|artifact) cards in graveyards\b[^.]*\bcan't enter\b",
                r"\bdon't cause abilities to trigger\b",
                r"\bnonbasic lands are mountains\b",
                r"\bcosts? \{\d+\} more to cast\b",
                r"\bactivated abilities of (?:artifacts|creatures|planeswalkers|enchantments|lands|sources with the chosen name)(?:, (?:and |or )?(?:artifacts|creatures|planeswalkers|enchantments|lands))* (?:and (?:artifacts|creatures|planeswalkers|enchantments|lands) )?can't be activated\b",
                r"\bif no mana was spent to cast it, counter that spell\b",
                r"\bexile (?:all|target player's|each opponent's|each player's) graveyards?\b",
                r"\bexile up to \w+ target cards? from (?:a|an opponent's|target player's) graveyard\b",
                r"\bputs? all the cards from (?:their|target player's) graveyard on the bottom of their library\b",
            ],
            "spot_removal": [
                r"\btarget creature gets -(?:\d+|x)/-(?:\d+|x)\b",
                r"\bwhenever a creature deals damage to you, destroy it\b",
                r"\b(?:each|target) (?:opponent|player) sacrifices (?:a|an|one|two|three|x) (?:(?:non\w+|attacking|tapped|legendary)\s+)*(?:creature|planeswalker|permanent|artifact|enchantment|nonland)",
                r"\bdeals? (?:\d+|x) damage (?:divided as you choose )?(?:to|among) (?:any number of |up to \w+ )?(?:any target|target (?:(?:attacking|blocking|tapped|untapped|nonflying|flying|non\w+)\s+)*(?:creature|planeswalker)(?! it's blocking))",
                r"\breturn (?:up to \w+ )?target {QUAL}{NOUN}[^.]*?\bto (?:its|their) owner's hand\b",
            ],
            "board_wipe": [
                r"\b(?:destroy|exile) (?:all|each) (?:(?:non\w+|attacking|tapped|other|face-down)\s+)*(?:creatures|nonland|artifacts|enchantments|permanents)\b",
                r"\ball creatures get -(?:\d+|x)/-(?:\d+|x)\b",
                r"\bdeals? (?:\d+|x) damage to each creature\b",
                r"\breturn all (?:nonland )?permanents(?: you don't control)? to their owners' hands\b",
                r"\boverload\s+\{[^}]+\}",
            ],
        },
        "spot_destroy_exile": r"\b(?:destroy|exile) (?:up to \w+ )?target {QUAL}{NOUN}\b(?! (?:card )?from (?:a|your|target player's|an opponent's) graveyard)",
        "graveyard_from": r"\bcard\b[^.]*\bfrom (?:a|your|an opponent's|target player's) graveyard\b",
        "reminder": r"\([^)]*\)",
        "free_alt": [
            r"\brather than pay this spell's mana cost\b",
            r"\bwithout paying this spell's mana cost\b",
            r"\bif you control a commander, you may cast this spell\b",
            r"\bif an opponent (?:has )?cast three or more spells\b",
            r"\bif you control a (?:plains|island|swamp|mountain|forest)\b[^.]*without paying",
            r"\bpay \d+ life rather than pay\b",
            r"\bexile a (?:white|blue|black|red|green) card from your hand\b",
        ],
        "one_sided": [
            r"\byou don't control\b",
            r"\boverload\b",
            r"\bwith mana value \d+ or less\b",
        ],
    },
}


def _deep_merge(base, override):
    merged = dict(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def _default_cache_dir():
    return os.path.join(os.getenv("CACHE_ROOT", os.path.abspath(os.path.dirname(__file__))), "mtg_scanner_cache")


def load_interaction_config(cache_dir=None, config_path=None):
    """Load interaction config from cache, merged over built-in defaults."""
    config = dict(DEFAULT_CONFIG)
    base_dir = cache_dir or _default_cache_dir()
    path = config_path or os.path.join(base_dir, "mtg_interaction_config.yaml")
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}
            if isinstance(data, dict):
                nested = data.get("interaction")
                if isinstance(nested, dict):
                    data = nested
                config = _deep_merge(DEFAULT_CONFIG, data)
        except Exception:
            config = dict(DEFAULT_CONFIG)
    return config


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
        "spot_destroy_exile": re.compile(fmt(patterns.get("spot_destroy_exile", r"$^"))),
        "graveyard_from": re.compile(fmt(patterns.get("graveyard_from", r"$^"))),
        "reminder": re.compile(fmt(patterns.get("reminder", r"$^"))),
        "free_alt": re.compile(fmt(patterns.get("free_alt", r"$^"))),
        "one_sided": re.compile(fmt(patterns.get("one_sided", r"$^"))),
    }


_CONFIG = load_interaction_config()
DEFAULT_MIN_INTERACTION = int(_CONFIG["min_interaction"])
TAG_CACHE_TTL_SECONDS = int(_CONFIG["tag_cache_ttl_seconds"])
USER_AGENT = str(_CONFIG["user_agent"])
CATEGORIES = tuple(_CONFIG["categories"])
STACK_ROLES = frozenset(_CONFIG["stack_roles"])
ORACLE_TAG_QUERIES = {k: tuple(v) for k, v in (_CONFIG.get("oracle_tag_queries") or {}).items()}
EXCLUDED_NON_INTERACTION = frozenset(str(x).lower() for x in (_CONFIG.get("excluded_non_interaction") or []))
_PATTERNS = _compile_patterns(_CONFIG.get("patterns") or {})
_RULES = _PATTERNS["rules"]
_SPOT_DESTROY_EXILE_RE = _PATTERNS["spot_destroy_exile"]
_GRAVEYARD_FROM_RE = _PATTERNS["graveyard_from"]
_REMINDER_RE = _PATTERNS["reminder"]
_FREE_ALT_RE = _PATTERNS["free_alt"]
_ONE_SIDED_RE = _PATTERNS["one_sided"]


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
        self.request_delay = float(self.config.get("scryfall_request_delay_seconds", 0.1))
        self.request_timeout = float(self.config.get("scryfall_timeout_seconds", 20))
        self.tag_cache_ttl_seconds = int(self.config.get("tag_cache_ttl_seconds", TAG_CACHE_TTL_SECONDS))
        self.search_url = str(self.config.get("scryfall_search_url", "https://api.scryfall.com/cards/search"))
        self.collection_url = str(self.config.get("scryfall_collection_url", "https://api.scryfall.com/cards/collection"))
        self.oracle_tag_queries = {k: tuple(v) for k, v in (self.config.get("oracle_tag_queries") or ORACLE_TAG_QUERIES).items()}
        self.meta_cache_file = os.path.join(cache_dir, self.config.get("meta_cache_filename", "scryfall_card_meta.pkl"))
        self.tags_cache_file = os.path.join(cache_dir, self.config.get("tags_cache_filename", "scryfall_interaction_tags.pkl"))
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
        for i in range(0, len(missing), 75):
            pending = missing[i : i + 75]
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
