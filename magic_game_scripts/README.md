# Magic: The Gathering tools

Run these commands from the repository root. Install the project dependencies
from the main README, including Playwright's Chromium browser for the deck
scanner. The tools access external websites and can take time to populate their
caches; review prices and availability before making purchasing decisions.

## Workflow

![MTG tools workflow](docs/workflow.svg)

## Commander deck scanner

Create `magic_game_scripts\mtg_scanner_cache\mtg_scanner_config.yaml` with
commander URLs to analyze, for example:

```yaml
commander_urls:
  - "https://edhtop16.com/commander/Example"
  - url: "https://edhtop16.com/commander/Another"
    bracket: 2
```

Replace the example URLs with actual commander pages. Run:

```powershell
python .\magic_game_scripts\mtg_scanner_tool.py
python .\magic_game_scripts\mtg_scanner_tool.py --debug
```

The scanner uses Scryfall and deck data, and caches results in
`mtg_scanner_cache`. Each run starts with the latest three-month window and
widens the event-size and time filters only when fewer than 30 usable decklists
are available. Separate tournament entries count separately, even for identical
decklists; player identity is not verified. Each search window reports a
summary; use `--debug` for individual deck diagnostics. TopDeck listing URLs are cached for
seven days. It warns if the maximum range still has fewer than 30. The land
target is the source median limited to 27-31, counting spell/land cards as lands;
the instant target is calculated from the usable source decks. When too few
eligible spells are available to fill a 100-card deck without exceeding the
land target, the scanner warns and leaves the deck incomplete. Older deck caches
are refreshed to correct previously misparsed card names, so the first run after
upgrading may take longer. Add excluded card names, one per line, to
`mtg_scanner_cache\excluded_cards.txt`; `old name -> replacement` entries
specify substitutions. Optional `bracket_2_exclusions.yaml` can group lists of
card names under `bracket_2_exclusions` by reason. Setting `CACHE_ROOT` moves
the scanner's `mtg_scanner_cache` under that directory. Each
run saves the final list per commander and bracket in
`mtg_scanner_cache\decklist_snapshots.json`; later runs print a
"New Since Last Run" section at the top of the list with cards that were not in
the previous run (nothing is shown on the first run). The companion
`mtg_deck_scraper.py` is used by the scanner and is not a standalone CLI.

## Deck changes (scanner vs. Moxfield)

```powershell
python .\magic_game_scripts\mtg_deck_changes.py
python .\magic_game_scripts\mtg_deck_changes.py --deck magda
```

Each scanner run saves the full recommended lists (with counts) to
`mtg_scanner_cache\recommended_decks.json`. This tool compares them with the
cached Moxfield decks and prints the cards to add, cards to cut, and basic-land
count changes per deck. It also writes `mtg_scanner_cache\deck_changes.json` and
rewrites `mtg_scanner_cache\needed_cards.txt` with only the recommended cards
missing from your Moxfield decks; the dip detector and Mighty Meeple scanner
read that file. The scanner refreshes both files at the end of each run.

Moxfield is edited by hand: scan, review the changes, edit the decks on
Moxfield, run `moxfield_deck_downloader.py`, then run this tool again. Applied
swaps drop out of the lists and the needed-cards file shrinks. Decks are matched
to recommendations by the commander on the first line of the cached list.

### Cards you want to keep

List cards you never want suggested as cuts in `magic_game_scripts\keep_cards.yaml`.
Use `all` for every deck, or `decks` keyed by the Moxfield cache file name
(`marwyn`, `azami`, ...). Kept cards still show up if the scanner recommends them;
they are just never reported under Cut.

## Moxfield deck downloader

List your decks in `magic_game_scripts\moxfield_cache\moxfield_decks.yaml`
(created empty on first run); `name` is optional and sets the output filename:

```yaml
decks:
  - url: "https://moxfield.com/decks/lDLqRbLGGEO9qK4Pd6CWsw"
    name: winota
  - "https://moxfield.com/decks/another_id"
```

```powershell
python .\magic_game_scripts\moxfield_deck_downloader.py
python .\magic_game_scripts\moxfield_deck_downloader.py --maybeboard
```

Each deck is saved as a plain decklist in `moxfield_cache\decks\<name>.txt`
(commander first) in Moxfield's export format, keeping the printing and finish:
`1 Command Tower (SLD) 7030 *F*` (`*F*` foil, `*E*` etched, no marker for
non-foil). `review_mighty_meeple.py` can import these files; it currently reads
only the card name. The script calls
Moxfield's JSON API with a browser User-Agent; no browser is needed.

## Price dip detector

```powershell
python .\magic_game_scripts\mtg_dip_detector.py
```

The detector downloads MTGJSON data and checks staples and historical prices.
Cards in `mtg_scanner_cache\needed_cards.txt` (the recommended cards missing
from your Moxfield decks) get relaxed thresholds and a `NEEDED` source; the
report's `For Deck` column names the decks that want each one, using
`deck_changes.json`.
It stores data in `mtg_cache` and writes reports and TCGplayer import lists to
`mtg_dip_output`, both relative to this directory regardless of the current
working directory. It can use substantial disk space and network bandwidth.

## Mighty Meeple inventory

```powershell
python .\magic_game_scripts\review_mighty_meeple.py "C:\Decks\my_deck.txt"
```

Replace the example with a text decklist path. Run without an argument to shop
for the cards in `mtg_scanner_cache\needed_cards.txt` only; the review shows
which decks need each card, and your Moxfield printings are listed for
comparison. Add `--all-decks` to also target every card in your cached Moxfield
decks. You can also add targets to `meeple_cache\meeple_config.yaml`. The script
creates an empty configuration on first run. Imported names are added as targets
with a default maximum price; the interactive review produces cart links for
selected matches.
Inventory and review state are stored in `meeple_cache`.

The cache directories and newly generated output are Git-ignored; back them up
independently if needed. The dated sample reports in `mtg_dip_output` are tracked.
Run the Magic tests with `python -m pytest magic_game_scripts\tests`.
