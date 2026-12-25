"""Interaction classification and Scryfall metadata caching for MTGDeckScanner.

Uses curated Scryfall Tagger oracle tags plus compact oracle-text rules to sort
cards into the five cEDH interaction categories, cached separately from
``scryfall_data.pkl`` so its 5-tuple format stays intact.
"""
import os
import pickle
import re
import time

import requests

if __package__:
    from .mtg_bracket_rules import _key as normalize_name
else:
    from mtg_bracket_rules import _key as normalize_name

DEFAULT_MIN_INTERACTION = 12
TAG_CACHE_TTL_SECONDS = 7 * 86400
USER_AGENT = "EDH-Builder-Script/1.0"
CATEGORIES = ("stack_interaction", "protection", "spot_removal", "board_wipe", "stax_hate")
STACK_ROLES = frozenset({"stack_interaction", "protection"})

# Valid Scryfall Tagger tags (`change-target` = redirect; `rule-of-law`+`hatebear` = stax).
ORACLE_TAG_QUERIES = {
    "stack_interaction": ("otag:counterspell", "otag:change-target", "otag:stifle"),
    "protection": ("otag:silence", "otag:protects-permanent"),
    "spot_removal": ("otag:edict",),
    "stax_hate": ("otag:rule-of-law", "otag:hatebear", "otag:graveyard-hate"),
}

# Draw engines / wincons excluded even when Scryfall groups them with hatebears.
EXCLUDED_NON_INTERACTION = frozenset({
    "aetherflux reservoir", "archivist of oghma", "consecrated sphinx",
    "esper sentinel", "faerie mastermind", "ledger shredder", "mystic remora",
    "pollywog prodigy", "rhystic study", "smothering tithe", "tataru taru",
    "trouble in pairs",
})

_QUAL = r"(?:(?:non\w+|attacking|blocking|tapped|untapped|legendary|mono\w+|face-down|colorless|multicolored|activated|triggered)\s+)*"
_NOUN = (
    r"(?:artifacts?|enchantments?|creatures?|planeswalkers?|permanents?|spells?|lands?|nonland|nonbasic)"
    r"(?:(?:,\s*|\s+(?:or|and/or)\s+)(?:artifacts?|enchantments?|creatures?|planeswalkers?|permanents?|spells?|lands?))*"
)
_RULES = {
    "stack_interaction": re.compile(
        r"\bcounter target (?:spell|activated|triggered|noncreature|creature|instant|sorcery|artifact|enchantment|legendary|planeswalker)"
        r"|\bcounter that spell\b|\bchange the target of target (?:spell|activated|triggered|ability)"
        r"|\bchoose new targets for target spell\b|\bexile (?:target|any number of target) spells?\b"
    ),
    "protection": re.compile(
        r"\b(?:your opponents|opponents|players) can't cast spells (?:during|this turn)\b"
        r"|\byou can't lose the game\b|\bspells you control can't be countered\b"
        r"|\bcan't be countered by (?:blue|black|red|white|green)\b"
        r"|\bcan't be the target of spells or abilities your opponents control\b"
        r"|\b(?:target (?:creature|permanent)|(?:creatures|permanents) you control|all creatures|you and permanents you control|you)"
        r" (?:gains?|have) (?:hexproof|indestructible|shroud|protection from)\b[^.]*\buntil end of turn\b|\bphases? out\b"
    ),
    "stax_hate": re.compile(
        r"\b(?:your opponents|opponents|players|each player) can't (?:cast|search|draw more than)\b"
        r"|\bif an opponent would search a library\b|\b(?:permanent|creature|artifact) cards in graveyards\b[^.]*\bcan't enter\b"
        r"|\bdon't cause abilities to trigger\b|\bnonbasic lands are mountains\b|\bcosts? \{\d+\} more to cast\b"
        r"|\bactivated abilities of (?:artifacts|creatures|planeswalkers|enchantments|lands|sources with the chosen name)"
        r"(?:, (?:and |or )?(?:artifacts|creatures|planeswalkers|enchantments|lands))* (?:and (?:artifacts|creatures|planeswalkers|enchantments|lands) )?can't be activated\b"
        r"|\bif no mana was spent to cast it, counter that spell\b"
        r"|\bexile (?:all|target player's|each opponent's|each player's) graveyards?\b"
        r"|\bexile up to \w+ target cards? from (?:a|an opponent's|target player's) graveyard\b"
        r"|\bputs? all the cards from (?:their|target player's) graveyard on the bottom of their library\b"
    ),
    "spot_removal": re.compile(
        r"\btarget creature gets -(?:\d+|x)/-(?:\d+|x)\b|\bwhenever a creature deals damage to you, destroy it\b"
        r"|\b(?:each|target) (?:opponent|player) sacrifices (?:a|an|one|two|three|x) "
        r"(?:(?:non\w+|attacking|tapped|legendary)\s+)*(?:creature|planeswalker|permanent|artifact|enchantment|nonland)"
        r"|\bdeals? (?:\d+|x) damage (?:divided as you choose )?(?:to|among) "
        r"(?:any number of |up to \w+ )?(?:any target|target (?:(?:attacking|blocking|tapped|untapped|nonflying|flying|non\w+)\s+)*(?:creature|planeswalker)(?! it's blocking))"
        rf"|\breturn (?:up to \w+ )?target {_QUAL}{_NOUN}[^.]*?\bto (?:its|their) owner's hand\b"
    ),
    "board_wipe": re.compile(
        r"\b(?:destroy|exile) (?:all|each) (?:(?:non\w+|attacking|tapped|other|face-down)\s+)*(?:creatures|nonland|artifacts|enchantments|permanents)\b"
        r"|\ball creatures get -(?:\d+|x)/-(?:\d+|x)\b|\bdeals? (?:\d+|x) damage to each creature\b"
        r"|\breturn all (?:nonland )?permanents(?: you don't control)? to their owners' hands\b|\boverload\s+\{[^}]+\}"
    ),
}
_SPOT_DESTROY_EXILE_RE = re.compile(
    rf"\b(?:destroy|exile) (?:up to \w+ )?target {_QUAL}{_NOUN}\b(?! (?:card )?from (?:a|your|target player's|an opponent's) graveyard)"
)
_GRAVEYARD_FROM_RE = re.compile(r"\bcard\b[^.]*\bfrom (?:a|your|an opponent's|target player's) graveyard\b")
_REMINDER_RE = re.compile(r"\([^)]*\)")
_FREE_ALT_RE = re.compile(
    r"\brather than pay this spell's mana cost\b|\bwithout paying this spell's mana cost\b"
    r"|\bif you control a commander, you may cast this spell\b|\bif an opponent (?:has )?cast three or more spells\b"
    r"|\bif you control a (?:plains|island|swamp|mountain|forest)\b[^.]*without paying"
    r"|\bpay \d+ life rather than pay\b|\bexile a (?:white|blue|black|red|green) card from your hand\b"
)
_ONE_SIDED_RE = re.compile(r"\byou don't control\b|\boverload\b|\bwith mana value \d+ or less\b")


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

    def __init__(self, cache_dir, session=None):
        self.cache_dir, self.session = cache_dir, session or requests
        self.meta_cache_file = os.path.join(cache_dir, "scryfall_card_meta.pkl")
        self.tags_cache_file = os.path.join(cache_dir, "scryfall_interaction_tags.pkl")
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
        names, url, params = set(), "https://api.scryfall.com/cards/search", {"q": f"{query} game:paper"}
        while url:
            time.sleep(0.1)
            r = self.session.get(url, params=params, headers={"User-Agent": USER_AGENT}, timeout=20)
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
        cached = self._load(self.tags_cache_file, TAG_CACHE_TTL_SECONDS)
        if cached and set(ORACLE_TAG_QUERIES).issubset(cached):
            self._tags = cached
            return self._tags
        tags = {cat: set() for cat in ORACLE_TAG_QUERIES}
        try:
            for cat, queries in ORACLE_TAG_QUERIES.items():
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
                    time.sleep(0.1)
                    r = self.session.post(
                        "https://api.scryfall.com/cards/collection",
                        json={"identifiers": [{"name": n} for n in pending]},
                        headers={"User-Agent": USER_AGENT}, timeout=20,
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
