"""Compare scanner recommendations with the cached Moxfield decks.

Moxfield is edited by hand, so the workflow is: scan, review the changes this
script reports, edit Moxfield, re-run moxfield_deck_downloader.py, then run this
again. The cards still missing from Moxfield become the shared needed-cards
list that the dip detector and Mighty Meeple scanner watch.
"""
import argparse
import json
import os
import re
import unicodedata
from collections import Counter
from datetime import datetime

import yaml

try:
    from .mtg_bracket_rules import DEFAULT_BRACKET, BracketAuditor
except ImportError:
    from mtg_bracket_rules import DEFAULT_BRACKET, BracketAuditor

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


def recommended_cards(deck):
    cards = {}
    for category, entries in deck.items():
        if category == "Commander":
            continue
        for entry in entries:
            count, name = entry.split(" ", 1)
            name = name.rstrip(" *")
            key = normalize(name)
            shown, seen = cards.get(key, (name, 0))
            cards[key] = (shown, seen + int(count))
    return cards


def load_keep_cards(path):
    """Read keep_cards.yaml: `all` applies to every deck, `decks` maps a deck file name to a list."""
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    keep = {"*": {normalize(n) for n in data.get("all") or []}}
    for deck, names in (data.get("decks") or {}).items():
        keep[str(deck).lower()] = {normalize(n) for n in names or []}
    return keep


def compare(recommended, current, keep=frozenset()):
    adds, cuts, basics = [], [], []
    for key, (name, count) in recommended.items():
        have = current.get(key, (name, 0))[1]
        if key in BASICS:
            if count != have:
                basics.append((name, have, count))
        elif have == 0:
            adds.append(name)
    for key, (name, _) in current.items():
        if key not in BASICS and key not in recommended and key not in keep:
            cuts.append(name)
    return sorted(adds), sorted(cuts), sorted(basics)


def build_changes(recommended_file, decks_dir, keep_cards=None, auditor=None):
    keep_cards = keep_cards or {}
    with open(recommended_file, encoding="utf-8") as f:
        scans = json.load(f)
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
            "add": adds,
            "cut": cuts,
            "violations": [{"card": c, "reason": r} for c, r in violations],
            "basics": [{"name": n, "have": h, "want": w} for n, h, w in basics],
        }
    return changes


def write_needed_cards(changes, needed_file):
    needed = sorted({name for c in changes.values() for name in c.get("add", [])}, key=str.lower)
    with open(needed_file, "w", encoding="utf-8") as f:
        f.writelines(f"1 {name}\n" for name in needed)
    return needed


def print_changes(changes):
    for commander, change in changes.items():
        print(f"\n=== {commander} ===")
        if "error" in change:
            print(f"  {change['error']}")
            continue
        print(f"  Moxfield deck: {change['deck_file']} (synced {change['moxfield_synced']}, "
              f"scanned {change['scanned']})")
        print(f"  Add ({len(change['add'])}): {'; '.join(change['add']) or 'none'}")
        print(f"  Cut ({len(change['cut'])}): {'; '.join(change['cut']) or 'none'}")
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

    recommended_file = os.path.join(scanner_cache, "recommended_decks.json")
    if not os.path.exists(recommended_file):
        print(f"No recommendations found at {recommended_file}. Run mtg_scanner_tool.py first.")
        return 1

    changes = build_changes(
        recommended_file,
        os.path.join(base_dir, "moxfield_cache", "decks"),
        load_keep_cards(os.path.join(scanner_cache, "keep_cards.yaml")),
        BracketAuditor(scanner_cache),
    )
    needed = write_needed_cards(changes, os.path.join(scanner_cache, "needed_cards.txt"))
    with open(os.path.join(scanner_cache, "deck_changes.json"), "w", encoding="utf-8") as f:
        json.dump(changes, f, indent=2, ensure_ascii=False)

    shown = {
        commander: change for commander, change in changes.items()
        if not args.deck or args.deck.lower() in commander.lower()
    }
    print_changes(shown)
    print(f"\n{len(needed)} cards missing from Moxfield decks written to needed_cards.txt.")
    if any(c.get("moxfield_older_than_scan") for c in changes.values()):
        print("Moxfield cache predates the latest scan for some decks; edits made on Moxfield "
              "only appear after running moxfield_deck_downloader.py.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
