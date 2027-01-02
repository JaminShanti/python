# Magic: The Gathering tools

Run these commands from the repository root. Install the project dependencies
from the main README, including Playwright's Chromium browser for the deck
scanner. The tools access external websites and can take time to populate their
caches; review prices and availability before making purchasing decisions.

## Workflow

![MTG tools workflow](docs/workflow.svg)

Typical order (sections below follow it):

1. Run the commander deck scanner.
2. Run the Moxfield deck downloader, then deck changes, to see what to add and cut.
3. Edit your decks on Moxfield by hand.
4. Re-run the downloader and deck changes; applied swaps drop out of the lists.
5. Shop for what's still needed with the price dip detector and Mighty Meeple.
6. Optionally compare foreign language and alternate printings with the
   TCGplayer variant scanner.

## Commander deck scanner

Copy `magic_game_scripts\mtg_scanner_tool.sample.yaml` to
`magic_game_scripts\mtg_scanner_cache\mtg_scanner_config.yaml` (the first run
creates it from the sample if missing) and add commander URLs to analyze, for
example:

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
target is the source median limited to 28-31, counting spell/land cards as lands;
the instant target is calculated from the usable source decks. When too few
eligible spells are available to fill a 100-card deck without exceeding the
land target, the scanner warns and leaves the deck incomplete. Older deck caches
are refreshed to correct previously misparsed card names, so the first run after
upgrading may take longer. Add excluded card names, one per line, to
`excluded_cards` in `mtg_scanner_cache\card_data.yaml`. Put cards you like but
currently cannot afford in `too_expensive_cards`; both lists are excluded from
recommendations. `old name -> replacement` entries specify substitutions. Brackets follow the
December 14, 2026 Commander update. The scanner enforces the Game Changer cap
(none in Brackets 1-2, 3 in Bracket 3, 6 in Bracket 4, unlimited in Bracket 5),
no Permanent Fast Mana in Bracket 3 and at most 3 in Bracket 4. Ties in
popularity are broken by Game Changer category (`advantage`, `fastmana` in
brackets where it is allowed, `disruption`, `tutor`, `combo`), then permanents
over instants and sorceries; configure `game_changer_category_priority` and
`fastmana_allowed_brackets` under `bracket_rules` in
`mtg_scanner_cache\mtg_scanner_config.yaml`. For Brackets 1-3 it also
asks Commander Spellbook about the picked list and drops both pieces of any
definite two-card combo, then refills the slots; if the service is unreachable
the check is skipped. It does not filter extra turns or land denial; the
deck-changes report checks those.
Cards listed under `avoid_below_bracket_4` in `commander_rules.yaml` (for
example Walking Ballista) are skipped in Brackets 1-3 only. Cards listed under
`avoid_below_bracket_5` are skipped in Brackets 1-4. Tutors are also
limited in Brackets 1-3 (`max_tutors_below_bracket_4`, default 3) using
Scryfall `otag:tutor` plus an oracle-text fallback; land-search tutors (e.g.
Expedition Map, Path to Exile) are exempt from that cap.
All scanner settings, interaction rules, and bracket rules live in the checked-in
`mtg_scanner_tool.sample.yaml` beside `mtg_scanner_tool.py`; no config defaults
are hardcoded in the script. Your copy in
`mtg_scanner_cache\mtg_scanner_config.yaml` holds `commander_urls` plus those
sections. Local card overrides (Game Changer additions/removals, banned cards,
`avoid_below_bracket_4`, `avoid_below_bracket_5`,
`max_tutors_below_bracket_4`, and the Permanent Fast
Mana list) stay in `mtg_scanner_cache\commander_rules.yaml`.
Game Changers are marked `*` in Brackets 3-4.
`mtg_scanner_cache\commander_rules.yaml` layers Game Changer additions and
removals, forced legality and the Permanent Fast Mana list over Scryfall, which
can lag announcements. Setting `CACHE_ROOT` moves
the scanner's `mtg_scanner_cache` under that directory. Each
run saves the final list per commander and bracket in
`mtg_scanner_cache\decklist_snapshots.yaml`; later runs print a
"New Since Last Run" section at the top of the list with cards that were not in
the previous run (nothing is shown on the first run). The companion
`mtg_deck_scraper.py` is used by the scanner and is not a standalone CLI.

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

## Deck changes (scanner vs. Moxfield)

Run the Moxfield deck downloader first so the cached decks are current.

```powershell
python .\magic_game_scripts\mtg_deck_changes.py
python .\magic_game_scripts\mtg_deck_changes.py --deck magda
```

Each scanner run saves the full recommended lists (with counts) to
`mtg_scanner_cache\recommended_decks.yaml`. This tool compares them with the
cached Moxfield decks and prints the cards to add, cards to cut, and basic-land
count changes per deck. Add and cut counts match once basic-land changes are
included: `len(add) == len(cut) - basics_delta`. Kept cards (below) stay in the
deck and therefore take slots away from adds, so only the highest-ranked adds
that fit are listed and included in `needed_cards`. It also writes
`mtg_scanner_cache\deck_changes.yaml` and rewrites `needed_cards` in
`mtg_scanner_cache\card_data.yaml` with only the recommended cards missing from
your Moxfield decks; the dip detector and Mighty Meeple scanner read that file.
The scanner refreshes both at the end of each run. It also syncs
`purchase_targets` in `card_data.yaml`: cards that drop out of the change report
are marked `skip_card: true` (`skip_reason: not_needed`) so the buying scripts
stop shopping for them, and they resume automatically if they become needed
again. Price limits and exclusion rules are kept.

Moxfield is edited by hand: scan, review the changes, edit the decks on
Moxfield, run `moxfield_deck_downloader.py`, then run this tool again. Applied
swaps drop out of the lists and the needed-cards file shrinks. Decks are matched
to recommendations by the commander on the first line of the cached list.

For decks whose scanner config sets a `bracket`, the report also lists bracket
violations in your Moxfield deck, using only official rules: Game Changers over
the bracket's limit, Permanent Fast Mana, and banned cards. When a limit is
exceeded only the excess cards are flagged, starting with cards the scanner did
not recommend. They are added to
Cut, even if they are in `keep_cards`. Commander Spellbook
(`mtg_scanner_tool.py`) is also queried for definite two-card combos, multiple
extra-turn cards and mass land denial; if it is unreachable, those checks are
skipped. Decks without a configured
bracket are treated as Bracket 5, which only flags banned cards.

### Cards you want to keep

List cards you never want suggested as cuts under `keep_cards` in
`magic_game_scripts\mtg_scanner_cache\card_data.yaml`. Use `all` for every deck,
or `decks` keyed by the Moxfield cache file name (`marwyn`, `azami`, ...). Kept
cards still show up if the scanner recommends them; they are just never reported
under Cut and take slots away from the Add list.

## Price dip detector

```powershell
python .\magic_game_scripts\mtg_dip_detector.py
```

The detector downloads MTGJSON data and checks staples and historical prices.
Every reported card must be a real drop (at least 25% and $1.00 off its high).
Cards in `needed_cards` in `mtg_scanner_cache\card_data.yaml` (the recommended
cards missing from your Moxfield decks) get a `NEEDED` source; the report's
`For Deck` column names the decks that want each one, using `deck_changes.yaml`.
Cards listed in `too_expensive_cards` are shown as `PRICE_WATCH`. Legacy
`old card -> replacement` entries in `excluded_cards`, and standalone entries
marked `# price watch`, are also supported; other standalone exclusions are
ignored by price tracking.
It stores data in `mtg_cache` and writes reports and TCGplayer mass-entry lists to
`mtg_dip_output`, both relative to this directory regardless of the current
working directory. The `TCG PID` column and `TCGplayer_Import_*.txt` use the exact
TCGplayer numeric product ID (`qty-pid`) from MTGJSON so borderless, extended art,
and other alternative printings are matched instead of the default name-based
printing, and the console prints ready-to-paste Mass Entry links. Dips without a
TCGplayer product ID are left out of the mass-entry list. It can use substantial
disk space and network bandwidth.

## Mighty Meeple inventory

```powershell
python .\magic_game_scripts\review_mighty_meeple.py "C:\Decks\my_deck.txt"
```

Replace the example with a text decklist path. Run without an argument to shop
for the cards in `needed_cards` in `mtg_scanner_cache\card_data.yaml` only; the review shows
which decks need each card, and your Moxfield printings are listed for
comparison. Add `--all-decks` to also target every card in your cached Moxfield
decks. Add `--cheapest` to skip the interactive review and add the lowest-priced
matching listing for each target to the cart automatically; this mode does not
read or update the saved review progress in `meeple_cache`.
Purchase targets shared with TCGplayer are stored in
`mtg_scanner_cache\purchase_targets.yaml`; imported names are added there with a
default maximum price. Existing target entries in the Meeple and TCGplayer
configs are migrated to that file on first run. The interactive review produces
cart links for selected matches.
Inventory and review state are stored in `meeple_cache`.

## TCGplayer variant scanner

This scanner is part of the deck-building and buying workflow: find good prices
for cards you want, then decide whether to buy them from Mighty Meeple, your
local store, or TCGplayer. Mighty Meeple is useful for local purchases, but its
inventory and TCGplayer listings are separate; compare the options before
buying. Since TCGplayer's normal printing pages can miss less common treatments
and foreign-language copies are harder to search for, this tool also searches
for those listings, including English alternate versions and less common
products found through broader product-name searches. It compares delivered
listing cost (item price plus shipping) and, when an English listing is
available, only keeps a foreign-language listing if it is at least 30% cheaper
by default. That discount accounts for the fact that foreign cards are harder
to resell and your local store will not take them. If the scan finds no English
baseline, it marks the foreign result as having no baseline instead of applying
the discount rule. Change `foreign_min_discount_pct` in the config to adjust
the threshold. English alternate versions are still useful local-store or
TCGplayer options and do not need to meet the foreign-card discount.

By default, scanning focuses on cards your decks still need, based on
`needed_cards` in `mtg_scanner_cache\card_data.yaml` and the deck change report. Imported
Moxfield deck printings appear for comparison. It reads and creates
`tcgplayer_cache\tcgplayer_config.yaml` for provider settings. Add explicit
targets to the shared `mtg_scanner_cache\purchase_targets.yaml` file:

```yaml
targets:
  - name: Sol Ring
    max_price: 15
```

Cards outside `needed_cards` are skipped by the sync described above; use
`--card` to shop for a specific card even if it is not currently needed.

Run it from the repository root:

```powershell
python .\magic_game_scripts\tcgplayer_variant_scanner.py
python .\magic_game_scripts\tcgplayer_variant_scanner.py --no-review
python .\magic_game_scripts\tcgplayer_variant_scanner.py "C:\Decks\my_deck.txt"
python .\magic_game_scripts\tcgplayer_variant_scanner.py --card "Sol Ring"
python .\magic_game_scripts\tcgplayer_variant_scanner.py --from-cache
python .\magic_game_scripts\tcgplayer_variant_scanner.py --cheapest
```

An optional decklist imports its cards as targets. Shared target rules, including
maximum prices, skip flags, exclusions and `owned_enough`, are stored in
`mtg_scanner_cache\purchase_targets.yaml`; cache TTL and search settings remain
provider-specific. Use `--all-decks` to scan
every configured and cached Moxfield card; without it, existing deck cards are
comparison data and the scan focuses on needed cards. Repeat `--card` to limit
the scan to specific names. `--force` ignores cached search and listing data.
Interactive review is enabled in a terminal by default; `--no-review` exports
all matches directly. For a while, choose listing numbers as usual; when you
want to stop reviewing each card, enter `m` at a card prompt to choose the
cheapest match for that card and every remaining card that has matches. The
normal `p` (lower this card's price limit) option remains available before
switching to that shortcut. Use `--cheapest` to start
in that mode and automatically choose the cheapest eligible listing for each
card without per-card prompts; saved target price limits and skip flags still
apply. The scanner writes its listing cache, review state, CSV
report and TCGplayer mass-entry list under `tcgplayer_cache`. The interactive
review lets you select the specific listings you may want to buy; it does not
put every search result in your cart automatically. When review finishes,
English picks are collected into TCGplayer Mass Entry links and a text import
file. Foreign picks are printed separately with product links filtered by
language, printing and condition because Mass Entry does not preserve their
language. Use `--open-foreign` to open the saved foreign picks individually in
your browser. Check each seller, shipping and total before buying.

The cache directories and newly generated output are Git-ignored; back them up
independently if needed. Generated reports in `mtg_dip_output` are Git-ignored too.
Run the Magic tests with `python -m pytest magic_game_scripts\tests`.
