"""Compare scanner recommendations with the cached Moxfield decks.

Moxfield is edited by hand, so the workflow is: scan, review the changes this
script reports, edit Moxfield, re-run moxfield_deck_downloader.py, then run this
again. The cards still missing from Moxfield become the shared needed-cards
list that the dip detector and Mighty Meeple scanner watch. Purchase targets
are synced to that list so cards that drop out of the change report are skipped.
"""
import argparse
import os
import re
import unicodedata
from collections import Counter
from datetime import datetime
from pathlib import Path

import yaml

try:
    from .mtg_scanner_tool import DEFAULT_BRACKET, BracketAuditor
except ImportError:
    try:
        from mtg_scanner_tool import DEFAULT_BRACKET, BracketAuditor
    except ImportError:
        from magic_game_scripts.mtg_scanner_tool import DEFAULT_BRACKET, BracketAuditor

SCRIPT_DIR = Path(__file__).parent
CARD_DATA_PATH = SCRIPT_DIR / "mtg_scanner_cache" / "card_data.yaml"
LEGACY_DATA_PATHS = {
    "keep_cards": SCRIPT_DIR / "mtg_scanner_cache" / "keep_cards.yaml",
    "excluded_cards": SCRIPT_DIR / "mtg_scanner_cache" / "excluded_cards.txt",
    "needed_cards": SCRIPT_DIR / "mtg_scanner_cache" / "needed_cards.txt",
    "purchase_targets": SCRIPT_DIR / "mtg_scanner_cache" / "purchase_targets.yaml",
    "target_configs": (
        SCRIPT_DIR / "tcgplayer_cache" / "tcgplayer_config.yaml",
        SCRIPT_DIR / "meeple_cache" / "meeple_config.yaml",
    ),
}


def _default_data():
    return {
        "keep_cards": {"all": [], "decks": {}},
        "too_expensive_cards": [],
        "excluded_cards": [],
        "needed_cards": [],
        "purchase_targets": [],
    }


def _as_list(value):
    if value is None:
        return []
    return list(value) if isinstance(value, (list, tuple, set)) else [value]


def _normalize_target(target):
    normalized = dict(target)
    normalized["name"] = str(normalized.get("name", "")).strip()
    normalized["max_price"] = float(normalized.get("max_price", 50.0))
    for field in ("excluded_conditions", "excluded_terms"):
        normalized[field] = _as_list(normalized.get(field))
    normalized.setdefault("skip_card", False)
    normalized.setdefault("owned_enough", False)
    return normalized


def _merge_targets(target_lists):
    by_name = {}
    for targets in target_lists:
        for target in targets or []:
            if not isinstance(target, dict) or not target.get("name"):
                continue
            incoming = _normalize_target(target)
            key = incoming["name"].casefold()
            if key not in by_name:
                by_name[key] = incoming
                continue

            current = by_name[key]
            current["max_price"] = min(current["max_price"], incoming["max_price"])
            current["skip_card"] = bool(current["skip_card"] or incoming["skip_card"])
            current["owned_enough"] = bool(current["owned_enough"] or incoming["owned_enough"])
            for field in ("excluded_conditions", "excluded_terms"):
                values = current[field]
                existing = {str(value).casefold() for value in values}
                for value in incoming[field]:
                    if str(value).casefold() not in existing:
                        values.append(value)
                        existing.add(str(value).casefold())
            for field, value in incoming.items():
                if field not in current:
                    current[field] = value

    return sorted(by_name.values(), key=lambda target: target["name"].casefold())


def _normalize_needed_cards(cards):
    by_name = {}
    for card in _as_list(cards):
        name = re.sub(r"^\d+x?\s+", "", str(card).strip(), flags=re.IGNORECASE).strip()
        if name:
            by_name.setdefault(name.casefold(), name)
    return sorted(by_name.values(), key=str.casefold)


def _normalize_data(data):
    normalized = _default_data()
    if not isinstance(data, dict):
        return normalized

    keep = data.get("keep_cards") or {}
    if isinstance(keep, dict):
        normalized["keep_cards"] = {
            "all": [str(name) for name in _as_list(keep.get("all"))],
            "decks": {
                str(deck): [str(name) for name in _as_list(names)]
                for deck, names in (keep.get("decks") or {}).items()
            },
        }
    for field in ("too_expensive_cards", "excluded_cards"):
        normalized[field] = [
            str(line).strip() for line in _as_list(data.get(field))
            if str(line).strip()
        ]
    normalized["needed_cards"] = _normalize_needed_cards(data.get("needed_cards"))
    normalized["purchase_targets"] = _merge_targets([data.get("purchase_targets")])
    owned_enough = {
        target["name"].casefold()
        for target in normalized["purchase_targets"]
        if target["owned_enough"]
    }
    normalized["needed_cards"] = [
        name for name in normalized["needed_cards"] if name.casefold() not in owned_enough
    ]
    return normalized


def _read_yaml(path):
    path = Path(path)
    if not path.exists():
        return None
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def load_yaml_data(path, default=None):
    """Load a dict-shaped YAML cache file, falling back when missing or malformed."""
    fallback = {} if default is None else default
    try:
        loaded = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return fallback
    return loaded if isinstance(loaded, dict) else fallback


def save_yaml_data(path, data):
    """Write a cache data structure as readable YAML."""
    with open(path, "w", encoding="utf-8") as f:
        yaml.safe_dump(data, f, sort_keys=False, allow_unicode=True)


def _read_legacy_data(legacy_paths):
    data = _default_data()
    keep = _read_yaml(legacy_paths.get("keep_cards")) if legacy_paths.get("keep_cards") else None
    if isinstance(keep, dict):
        data["keep_cards"] = {"all": keep.get("all") or [], "decks": keep.get("decks") or {}}

    excluded_path = legacy_paths.get("excluded_cards")
    if excluded_path and Path(excluded_path).exists():
        data["excluded_cards"] = [
            line.strip() for line in Path(excluded_path).read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]

    needed_path = legacy_paths.get("needed_cards")
    if needed_path and Path(needed_path).exists():
        data["needed_cards"] = _normalize_needed_cards(
            Path(needed_path).read_text(encoding="utf-8").splitlines()
        )

    target_lists = []
    targets_path = legacy_paths.get("purchase_targets")
    if targets_path:
        config = _read_yaml(targets_path) or {}
        target_lists.append(config.get("purchase_targets", config.get("targets", [])))
    for config_path in legacy_paths.get("target_configs", ()):
        config = _read_yaml(config_path) or {}
        target_lists.append(config.get("targets", []))
    data["purchase_targets"] = _merge_targets(target_lists)
    return _normalize_data(data)


def _remove_legacy_targets(path):
    config = _read_yaml(path)
    if config is None or "targets" not in config:
        return
    config.pop("targets")
    Path(path).write_text(yaml.safe_dump(config, sort_keys=False, allow_unicode=True), encoding="utf-8")


def save_card_data(data, path=CARD_DATA_PATH):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    normalized = _normalize_data(data)
    path.write_text(yaml.safe_dump(normalized, sort_keys=False, allow_unicode=True), encoding="utf-8")
    return normalized


def load_card_data(path=CARD_DATA_PATH, legacy_paths=None):
    path = Path(path)
    if legacy_paths is None:
        legacy_paths = LEGACY_DATA_PATHS if path.resolve() == CARD_DATA_PATH.resolve() else {}

    if path.exists():
        return _normalize_data(_read_yaml(path))

    data = _read_legacy_data(legacy_paths)
    save_card_data(data, path)
    for config_path in legacy_paths.get("target_configs", ()):
        _remove_legacy_targets(config_path)
    return data


def load_excluded_cards(path=CARD_DATA_PATH):
    return load_card_data(path)["excluded_cards"]


def load_needed_cards(path=CARD_DATA_PATH):
    return load_card_data(path)["needed_cards"]


def save_needed_cards(cards, path=CARD_DATA_PATH):
    data = load_card_data(path)
    data["needed_cards"] = _normalize_needed_cards(cards)
    return save_card_data(data, path)["needed_cards"]


def load_purchase_targets(path=CARD_DATA_PATH):
    return load_card_data(path)["purchase_targets"]


def save_purchase_targets(targets, path=CARD_DATA_PATH):
    data = load_card_data(path)
    data["purchase_targets"] = _merge_targets([targets])
    return save_card_data(data, path)["purchase_targets"]


BASICS = {"plains", "island", "swamp", "mountain", "forest", "wastes"}
PRINTING_SUFFIX = re.compile(r"\s+\([A-Za-z0-9]+\)\s+\S+(\s+\*[FE]\*)?$")


def normalize(name):
    name = unicodedata.normalize("NFKD", name.rstrip(" *"))
    name = "".join(ch for ch in name if not unicodedata.combining(ch))
    return name.split(" // ")[0].strip().lower()


def parse_moxfield_deck(path):
    """Return (commander, {normalized name: (display name, count)})."""
    cards = {}
    commander = None
    with open(path, encoding="utf-8") as f:
        for line in f:
            match = re.match(r"^(\d+)x?\s+(.+?)\s*$", line)
            if not match:
                continue
            count, name = int(match.group(1)), PRINTING_SUFFIX.sub("", match.group(2)).strip()
            key = normalize(name)
            if commander is None:
                commander = key
            shown, seen = cards.get(key, (name, 0))
            cards[key] = (shown, seen + count)
    return commander, cards


def load_moxfield_decks(decks_dir):
    decks = {}
    for filename in sorted(os.listdir(decks_dir)):
        if filename.endswith(".txt"):
            path = os.path.join(decks_dir, filename)
            commander, cards = parse_moxfield_deck(path)
            if commander:
                decks[commander] = {
                    "file": os.path.splitext(filename)[0],
                    "cards": cards,
                    "synced": datetime.fromtimestamp(os.path.getmtime(path)),
                }
    return decks


def _interleaved_cards(deck):
    """Yield (name, count) by rank across categories so no category dominates the top."""
    grouped = []
    for category, entries in deck.items():
        if category == "Commander":
            continue
        parsed = []
        for entry in entries:
            count, name = entry.split(" ", 1)
            parsed.append((name.rstrip(" *"), int(count)))
        grouped.append(parsed)
    for index in range(max((len(group) for group in grouped), default=0)):
        for group in grouped:
            if index < len(group):
                yield group[index]


def recommended_cards(deck):
    cards = {}
    for name, count in _interleaved_cards(deck):
        key = normalize(name)
        shown, seen = cards.get(key, (name, 0))
        cards[key] = (shown, seen + count)
    return cards


def load_keep_cards(path):
    """Read shared keep-card data: `all` applies to every deck, `decks` maps deck names to lists."""
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if "keep_cards" in data:
        data = data["keep_cards"] or {}
    keep = {"*": {normalize(n) for n in data.get("all") or []}}
    for deck, names in (data.get("decks") or {}).items():
        keep[str(deck).lower()] = {normalize(n) for n in names or []}
    return keep


def _balance_adds(adds, cuts, basics):
    """Cap adds to the slots freed by cuts and net basic-land reductions."""
    basic_delta = sum(want - have for _, have, want in basics)
    slots = max(0, len(cuts) - basic_delta)
    return list(adds)[:slots]


def compare(recommended, current, keep=frozenset()):
    """Return (adds, cuts, basics) for cards to add, cut, and adjust in basics.

    Basic-land changes are reported in ``basics`` as (name, have, want). Cards on
    ``keep`` stay in the deck, so ``_balance_adds`` caps the returned adds to the
    slots actually freed by cuts and basic-land reductions.
    """
    adds, cuts, basics = [], [], []
    for key in list(recommended) + [key for key in current if key not in recommended]:
        rec_name, want = recommended.get(key, (None, 0))
        cur_name, have = current.get(key, (None, 0))
        if key in BASICS:
            if want != have:
                basics.append((rec_name or cur_name, have, want))
        elif want and not have:
            adds.append(rec_name)
        elif have and not want and key not in keep:
            cuts.append(cur_name)
    return adds, sorted(cuts), sorted(basics)


def build_changes(recommended_file, decks_dir, keep_cards=None, auditor=None):
    keep_cards = keep_cards or {}
    with open(recommended_file, encoding="utf-8") as f:
        scans = yaml.safe_load(f) or {}
    decks = load_moxfield_decks(decks_dir)
    changes = {}
    for entry in scans.values():
        commander = normalize(entry["commander"])
        deck = decks.get(commander)
        if deck is None:
            changes[entry["commander"]] = {"error": "no matching Moxfield deck in cache"}
            continue
        keep = keep_cards.get("*", set()) | keep_cards.get(deck["file"].lower(), set())
        recommended = recommended_cards(entry["deck"])
        adds, cuts, basics = compare(recommended, {
            key: value for key, value in deck["cards"].items() if key != commander
        }, keep)
        scanned = datetime.fromisoformat(entry["updated"])
        violations = []
        bracket = entry.get("bracket") or DEFAULT_BRACKET
        if auditor is not None:
            violations = auditor.violations(
                [name for key, (name, _) in deck["cards"].items() if key != commander],
                bracket,
                commander=entry["commander"],
                preferred=set(recommended),
            )
            # Rule breakers are cut even when the card is on the keep list.
            cuts = sorted(set(cuts) | {card for card, _ in violations})
        changes[entry["commander"]] = {
            "deck_file": deck["file"],
            "bracket": bracket,
            "scanned": entry["updated"],
            "moxfield_synced": deck["synced"].isoformat(timespec="seconds"),
            "moxfield_older_than_scan": deck["synced"] < scanned,
            "add": _balance_adds(adds, cuts, basics),
            "cut": cuts,
            "violations": [{"card": c, "reason": r} for c, r in violations],
            "basics": [{"name": n, "have": h, "want": w} for n, h, w in basics],
        }
    return changes


def _sync_purchase_targets(data, needed):
    """Make the current deck-change adds the active shopping list.

    Targets that drop out of `needed_cards` are marked `skip_card: true` with
    `skip_reason: not_needed`, keeping their price and exclusion settings so
    they resume if they become needed again. Explicit user skips (without that
    reason) are preserved.
    """
    owned_enough = {
        target["name"].casefold()
        for target in data["purchase_targets"]
        if target["owned_enough"]
    }
    active = [name for name in needed if name.casefold() not in owned_enough]
    active_keys = {name.casefold() for name in active}

    by_key = {target["name"].casefold(): target for target in data["purchase_targets"]}
    for key, target in by_key.items():
        if key in active_keys:
            if target.get("skip_reason") == "not_needed":
                target["skip_card"] = False
                target.pop("skip_reason", None)
                target.setdefault("source", "deck_changes")
        elif not target.get("skip_card"):
            target["skip_card"] = True
            target["skip_reason"] = "not_needed"

    for name in active:
        if name.casefold() not in by_key:
            target = {"name": name, "max_price": 50.0, "source": "deck_changes"}
            data["purchase_targets"].append(target)
            by_key[name.casefold()] = target

    data["needed_cards"] = active
    return data


def write_needed_cards(changes, needed_file):
    needed = sorted({name for c in changes.values() for name in c.get("add", [])}, key=str.lower)
    if Path(needed_file).suffix.lower() == ".txt":
        return save_needed_cards(needed, needed_file)
    data = load_card_data(needed_file)
    _sync_purchase_targets(data, needed)
    return save_card_data(data, needed_file)["needed_cards"]


def print_changes(changes):
    for commander, change in changes.items():
        print(f"\n=== {commander} ===")
        if "error" in change:
            print(f"  {change['error']}")
            continue
        print(f"  Moxfield deck: {change['deck_file']} (synced {change['moxfield_synced']}, "
              f"scanned {change['scanned']})")
        basic_delta = sum(b["want"] - b["have"] for b in change["basics"])
        effective_cuts = len(change["cut"]) - basic_delta
        print(f"  Add ({len(change['add'])}): {'; '.join(change['add']) or 'none'}")
        print(f"  Cut ({len(change['cut'])}): {'; '.join(change['cut']) or 'none'}"
              f"  [{effective_cuts} slot{'s' if effective_cuts != 1 else ''} incl. basic lands]")
        if change.get("bracket"):
            violations = change.get("violations", [])
            print(f"  Bracket {change['bracket']} violations ({len(violations)}): "
                  f"{'none' if not violations else ''}")
            for item in violations:
                print(f"    - {item['card']}: {item['reason']}")
        for basic in change["basics"]:
            print(f"  Basics: {basic['name']} {basic['have']} -> {basic['want']}")


def main(argv=None, base_dir=None):
    base_dir = base_dir or os.path.dirname(os.path.abspath(__file__))
    scanner_cache = os.path.join(base_dir, "mtg_scanner_cache")
    parser = argparse.ArgumentParser(
        description="Report adds and cuts between scanner recommendations and cached Moxfield decks."
    )
    parser.add_argument("--deck", help="only show decks whose commander contains this text")
    args = parser.parse_args(argv)

    recommended_file = os.path.join(scanner_cache, "recommended_decks.yaml")
    if not os.path.exists(recommended_file):
        print(f"No recommendations found at {recommended_file}. Run mtg_scanner_tool.py first.")
        return 1

    changes = build_changes(
        recommended_file,
        os.path.join(base_dir, "moxfield_cache", "decks"),
        load_keep_cards(os.path.join(scanner_cache, "card_data.yaml")),
        BracketAuditor(scanner_cache),
    )
    needed = write_needed_cards(changes, os.path.join(scanner_cache, "card_data.yaml"))
    save_yaml_data(os.path.join(scanner_cache, "deck_changes.yaml"), changes)

    shown = {
        commander: change for commander, change in changes.items()
        if not args.deck or args.deck.lower() in commander.lower()
    }
    print_changes(shown)
    print(f"\n{len(needed)} cards missing from Moxfield decks written to card_data.yaml.")
    if any(c.get("moxfield_older_than_scan") for c in changes.values()):
        print("Moxfield cache predates the latest scan for some decks; edits made on Moxfield "
              "only appear after running moxfield_deck_downloader.py.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
