"""Commander bracket rules shared by the deck scanner and the deck-changes report.

Rules follow the December 14, 2026 Commander update. Local YAML keeps personal
scanner preferences; Game Changer categories and legality come from Scryfall.
"""
import os
import pickle
import unicodedata

import yaml
import requests

SPELLBOOK_URL = "https://backend.commanderspellbook.com/estimate-bracket"
MAX_GAME_CHANGERS = {"1": 0, "2": 0, "3": 3, "4": 6}
UNLIMITED = 100
DEFAULT_BRACKET = 5  # decks with no configured bracket are treated as Bracket 5
MAX_FAST_MANA_BRACKET_4 = 3


def max_game_changers(bracket):
    return MAX_GAME_CHANGERS.get(str(bracket), UNLIMITED)


def _key(name):
    name = unicodedata.normalize("NFKD", str(name).rstrip(" *"))
    name = "".join(ch for ch in name if not unicodedata.combining(ch))
    return name.split(" // ")[0].strip().lower()


def _search_paths(cache_dir, filename):
    return [
        os.path.join(cache_dir, filename),
        os.path.join(os.path.abspath(os.path.dirname(__file__)), filename),
    ]


def load_commander_rules(cache_dir, filename="commander_rules.yaml"):
    """Load local overrides for Game Changers, legality and fast mana."""
    rules = {
        "gc_add": set(), "gc_remove": set(), "unbanned": set(),
        "banned": set(), "avoid_below_4": set(), "permanent_fast_mana": set(),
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
        rules["permanent_fast_mana"] = names(data.get("permanent_fast_mana"))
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
                SPELLBOOK_URL, json=payload, timeout=60,
                headers={"User-Agent": "EDH-Builder-Script/1.0"},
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
