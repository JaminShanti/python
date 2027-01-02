import gzip, json, logging, os, pickle, re
from collections import Counter
from datetime import datetime, timedelta
from urllib.parse import quote
import numpy as np, pandas as pd, requests
import yaml
import warnings
from pathlib import Path
from requests.exceptions import RequestsDependencyWarning
if __package__:
    from .mtg_deck_changes import load_card_data, load_yaml_data
else:
    from mtg_deck_changes import load_card_data, load_yaml_data
warnings.filterwarnings("ignore", category=RequestsDependencyWarning)
from bs4 import BeautifulSoup
from tqdm import tqdm

try:
    import matplotlib.pyplot as plt
    from matplotlib.backends.backend_pdf import PdfPages

    HAS_MATPLOTLIB = True
except ImportError:
    HAS_MATPLOTLIB = False

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger(__name__)


class MTGDipDetector:
    def __init__(self, cache_dir=None, output_dir=None, high_window=45, min_dip=25.0,
                 min_drop=1.00, min_set_age=60, min_historical_high=4.00):
        base_dir = Path(__file__).resolve().parent
        self.cache_dir = os.path.abspath(cache_dir if cache_dir is not None else base_dir / 'mtg_cache')
        self.output_dir = os.path.abspath(output_dir if output_dir is not None else base_dir / 'mtg_dip_output')
        os.makedirs(self.cache_dir, exist_ok=True)
        os.makedirs(self.output_dir, exist_ok=True) # Ensure output directory exists

        self.high_window, self.min_dip = high_window, min_dip
        self.min_drop, self.min_set_age = min_drop, min_set_age
        self.min_historical_high = min_historical_high
        self.card_data_file = os.path.join(base_dir, 'mtg_scanner_cache', 'card_data.yaml')
        self.session = requests.Session()
        self.session.headers.update(
            {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
        )
        self.illegal_sets = {
            'WC97', 'WC98', 'WC99', 'WC00', 'WC01', 'WC02', 'WC03', 'WC04',
            'CED', 'CEI', 'UST', 'UNH', 'UGL', 'UND', 'UNF', 'PLIST', '30A'
        }
        self.ui_noise = {
            "staples", "rank", "count", "percent", "commander", "partner", "decklist",
            "filter", "share", "name", "price", "color", "type", "next", "previous",
            "search", "menu", "mountain", "forest", "island", "swamp", "plains",
            "vibrance", "themes", "reprints", "sets", "mana", "curve", "average", "recent"
        }

    def _fast_harvest(self, url, found_set):
        try:
            r = self.session.get(url, timeout=20)
            if r.status_code == 200:
                soup = BeautifulSoup(r.text, 'html.parser')
                for text in soup.stripped_strings:
                    low = text.lower()
                    if 3 < len(low) < 45 and not any(c.isdigit() for c in low):
                        if low not in self.ui_noise:
                            found_set.add(low)
                return len(found_set) >= 25
        except Exception:
            pass
        return False

    def _get_staples(self):
        cache = os.path.join(self.cache_dir, "staple_cache.json")
        if os.path.exists(cache):
            mtime = datetime.fromtimestamp(os.path.getmtime(cache))
            if (datetime.now() - mtime) < timedelta(hours=24):
                with open(cache, 'r', encoding='utf-8') as f:
                    d = json.load(f)
                    return set(d['top16']), set(d['rec'])

        logger.info("Harvesting fresh staples...")
        t16, rec = set(), set()
        self._fast_harvest("https://edhtop16.com/staples", t16)
        self._fast_harvest("https://edhrec.com/top", rec)
        if t16 and rec:
            with open(cache, 'w', encoding='utf-8') as f:
                json.dump({'top16': list(t16), 'rec': list(rec)}, f)
        else:
            logger.warning("Staples harvest incomplete; not caching empty results.")
        return t16, rec

    def _get_json(self, url, filename):
        gz = os.path.join(self.cache_dir, filename + ".gz")
        bin = os.path.join(self.cache_dir, filename + ".pkl")
        if os.path.exists(bin):
            mtime = datetime.fromtimestamp(os.path.getmtime(bin))
            if (datetime.now() - mtime) < timedelta(hours=24):
                with open(bin, 'rb') as f: return pickle.load(f)

        logger.info(f"Downloading {filename}...")
        r = self.session.get(url + ".gz", stream=True)
        try:
            r.raise_for_status()
            with open(gz, 'wb') as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024): f.write(chunk)
            with gzip.open(gz, 'rt', encoding='utf-8') as f:
                d = json.load(f).get("data", {})
        except Exception:
            if os.path.exists(gz):
                os.remove(gz)
            raise
        with open(bin, 'wb') as f:
            pickle.dump(d, f)
        return d

    def generate_tcg_import(self, df):
        """Write exact TCGplayer product IDs (qty-pid) for Mass Entry.

        Name-based imports resolve to the default printing, missing borderless,
        extended art, showcase, and other alternate-product treatments.
        """
        fname = os.path.join(self.output_dir, f"TCGplayer_Import_{datetime.now().strftime('%Y-%m-%d_%H-%M')}.txt")
        counts = Counter()
        missing = []
        for _, row in df.iterrows():
            pid = str(row.get("TCG PID") or "").strip()
            if pid.isdigit():
                counts[pid] += 1
            else:
                missing.append(row["Card Name"])
        if not counts:
            logger.warning("No TCGplayer product IDs available for mass entry.")
            return
        lines = [f"{qty}-{pid}" for pid, qty in counts.items()]
        with open(fname, 'w', encoding='utf-8') as f:
            f.write("\n".join(lines) + "\n")
        for i, chunk in enumerate([lines[j:j + 40] for j in range(0, len(lines), 40)], 1):
            url = f"https://www.tcgplayer.com/massentry?productline=Magic&c={quote('||'.join(chunk), safe='|-')}"
            print(f"Mass Entry Link {i} ({len(chunk)} printings):\n{url}")
        logger.info(f"TCGplayer mass entry list saved: {fname}")
        if missing:
            logger.warning(f"Skipped {len(missing)} dips without a TCGplayer product ID: {', '.join(missing)}")

    def generate_pdf(self, df):
        if not HAS_MATPLOTLIB:
            return
        # Timestamp for filenames
        ts = datetime.now().strftime('%Y-%m-%d_%H-%M')
        pdf_f = os.path.join(self.output_dir, f"MTG_Dips_{ts}.pdf")
        png_f = os.path.join(self.output_dir, f"MTG_Dips_{ts}.png")

        # Table layout calculations (header/footer space reserved in inches so
        # title text never overlaps the table regardless of row count)
        row_h, head_h, header_h, footer_h = 0.35, 0.4, 0.9, 0.35
        total_h = (len(df) * row_h) + head_h + header_h + footer_h

        # Use a dark background and modern font
        with plt.style.context('dark_background'):
            plt.rcParams['font.family'] = 'sans-serif'
            plt.rcParams['font.size'] = 11

            fig, ax = plt.subplots(figsize=(12, total_h), facecolor='#1a1a1a')
            ax.axis('off')

            # Prepare dataframe for display
            pdf_df = df.copy()
            pdf_df['Price'] = pdf_df['Price'].map('${:,.2f}'.format)
            pdf_df['High Ref'] = pdf_df['High Ref'].map('${:,.2f}'.format)
            pdf_df['Dip %'] = pdf_df['Dip %'].map('{:.1f}%'.format)

            # Title and footer
            plt.suptitle(
                "MTG GLOBAL & STAPLE DIPS (TCGplayer Market Data)",
                fontsize=26, fontweight='bold', color='#ffffff', y=1 - 0.30 / total_h
            )
            fig.text(
                0.5, 1 - 0.65 / total_h, f"Report Generated: {datetime.now().strftime('%B %d, %Y')}",
                ha='center', fontsize=14, color='#aaaaaa'
            )

            # Table positioning
            t_bot = footer_h / total_h
            t_height = (total_h - header_h - footer_h) / total_h
            table = ax.table(
                cellText=pdf_df.values,
                colLabels=pdf_df.columns,
                cellLoc='center',
                loc='center',
                bbox=[0, t_bot, 1, t_height]
            )

            table.auto_set_font_size(False)
            table.set_fontsize(11)
            table.auto_set_column_width(col=list(range(len(pdf_df.columns))))

            # Cell styling
            for (r, c), cell in table.get_celld().items():
                cell.set_edgecolor('#333333')
                if r == 0:
                    cell.set_text_props(weight='bold', color='white')
                    cell.set_facecolor('#2e7d32')
                else:
                    cell.set_text_props(color='#e0e0e0')
                    cell.set_facecolor('#262626' if r % 2 == 0 else '#1e1e1e')
                    if c == pdf_df.columns.get_loc('Dip %'):
                        cell.set_text_props(weight='bold', color='#ff5252')
                if c == pdf_df.columns.get_loc('Card Name'):
                    cell.set_text_props(ha='left')

            # Footer note
            fig.text(
                0.5, 0.15 / total_h, "Data: MTGJSON, EDHREC, EDHTOP16", ha='center',
                fontsize=10, color='#666666', style='italic'
            )

            # Save options – high‑resolution PNG and PDF with tight bounding box
            save_kwargs = {
                'bbox_inches': 'tight',
                'pad_inches': 0.02,
                'facecolor': '#1a1a1a',
                'dpi': 300,
            }
            with PdfPages(pdf_f) as pdf:
                pdf.savefig(fig, **save_kwargs)
            plt.savefig(png_f, **save_kwargs)
            plt.close(fig)
            logger.info(f"Report saved: {png_f}")

    def _get_needed_cards(self):
        try:
            data = load_card_data(self.card_data_file)
            names = {
                str(card).split(" // ")[0].strip().lower()
                for card in data["needed_cards"]
                if str(card).strip()
            }
            owned = {
                str(target.get("name", "")).split(" // ")[0].strip().lower()
                for target in data["purchase_targets"]
                if target.get("owned_enough")
            }
            names -= owned
        except (OSError, yaml.YAMLError):
            return set()
        return names

    def _get_price_watch_cards(self):
        """Return cards intentionally deferred for future price dips."""
        names = set()
        card_data = load_card_data(self.card_data_file)
        for line in card_data["too_expensive_cards"]:
            old_name = line.split("->", 1)[0].split("#", 1)[0].strip()
            if old_name:
                names.add(old_name.split(" // ")[0].strip().lower())

        # Preserve the legacy price-watch syntax while users migrate their data.
        for line in card_data["excluded_cards"]:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            is_replacement = "->" in line
            price_marked = "# price watch" in line.lower()
            if not is_replacement and not price_marked:
                continue
            old_name = line.split("->", 1)[0].split("#", 1)[0].strip()
            if old_name:
                names.add(old_name.split(" // ")[0].strip().lower())
        return names

    def _get_needed_decks(self):
        """Map needed card names to the decks that want them, from the scanner's change report."""
        path = Path(self.card_data_file).with_name("deck_changes.yaml")
        decks = {}
        changes = load_yaml_data(path)
        for commander, change in changes.items():
            short_name = commander.split(",")[0]
            for name in change.get("add", []):
                key = name.split(" // ")[0].strip().lower()
                names = decks.setdefault(key, [])
                if short_name not in names:
                    names.append(short_name)
        return decks

    def get_market_dips(self):
        t16, rec = self._get_staples()
        needed = self._get_needed_cards()
        price_watch = self._get_price_watch_cards()
        needed_decks = self._get_needed_decks()
        if needed:
            logger.info(f"Watching {len(needed)} needed cards from the scanner.")
        if price_watch:
            logger.info(f"Watching {len(price_watch)} excluded high-price cards for future dips.")

        ids = self._get_json("https://mtgjson.com/api/v5/AllIdentifiers.json", "AllIdentifiers")
        prices = self._get_json("https://mtgjson.com/api/v5/AllPrices.json", "AllPrices")
        sets = self._get_json("https://mtgjson.com/api/v5/SetList.json", "SetList")

        rel_dates = {s['code']: s['releaseDate'] for s in sets if 'code' in s and 'releaseDate' in s}
        date_limit = (datetime.now() - timedelta(days=self.high_window)).strftime("%Y-%m-%d")
        now_dt = datetime.now()

        n_to_p = {}
        for uuid, c in ids.items():
            name, layout = c.get("name", "").lower(), c.get("layout", "")
            bad_layouts = {
                "token", "double_faced_token", "art_series",
                "emblem", "planar", "vanguard"
            }
            if layout in bad_layouts or c.get("language") != "English":
                continue
            if c.get("setCode") not in self.illegal_sets:
                n_to_p.setdefault(name, []).append({
                    'uuid': uuid, 'name': c.get("name"), 'set': c.get("setCode"),
                    'tcg_pid': (c.get("identifiers") or {}).get("tcgplayerProductId") or "",
                })

        results = []
        for name, printings in tqdm(n_to_p.items(), desc="Analyzing Global Dips"):
            is_needed = name.split(" // ")[0] in needed
            is_price_watch = name.split(" // ")[0] in price_watch
            proc = []
            for p in printings:
                try:
                    hist = prices[p['uuid']]['paper']['tcgplayer']['retail']['normal']
                    v_hist = [float(v) for d, v in hist.items() if d >= date_limit]
                    if not v_hist: continue

                    l_date = max(hist.keys())
                    curr, vals = float(hist[l_date]), sorted(v_hist)
                    high, med = vals[int(len(vals) * 0.80)], np.median(vals)

                    if high > med * 1.8: high = med * 1.15
                    if curr < 1.00 and high > 5.00: continue
                    if curr < 5.00 and high > 25.00: continue
                    if high < self.min_historical_high: continue

                    rel = rel_dates.get(p['set'], "2000-01-01")
                    stable = (now_dt - datetime.strptime(rel, "%Y-%m-%d")).days >= self.min_set_age
                    fresh = (now_dt - datetime.strptime(l_date, "%Y-%m-%d")).days <= 10
                    proc.append({
                        **p, 'curr': curr, 'high': high, 'stable': stable, 'fresh': fresh
                    })
                except KeyError:
                    continue

            if not proc: continue
            g_med = np.median([p['high'] for p in proc])
            for p in proc:
                if p['high'] > g_med * 3.0: p['high'] = g_med

            stable_p = [p for p in proc if p['stable']]
            if not stable_p:
                continue

            s_med = np.median([p['high'] for p in stable_p])
            s_filt = [p for p in stable_p if p['high'] <= s_med * 2.0]
            st_ref = min(s_filt if s_filt else stable_p, key=lambda x: x['high'])

            for p in proc:
                if not p['fresh']: continue
                analysis, h_ref, r_set = None, 0, ""

                if not p['stable']:
                    if p['curr'] <= st_ref['high'] * (1 - self.min_dip / 100):
                        analysis, h_ref, r_set = "Reprint", st_ref['high'], st_ref['set']
                elif p['curr'] <= p['high'] * (1 - self.min_dip / 100):
                    analysis, h_ref, r_set = "Market Drop", p['high'], p['set']

                drop_amount = h_ref - p['curr']
                is_real_drop = bool(analysis) and drop_amount >= self.min_drop
                if is_real_drop:
                    src = "NEEDED" if is_needed else ("PRICE_WATCH" if is_price_watch else (
                        "edhtop16" if name in t16 else ("edhrec" if name in rec else "Global"))
                    )
                    base_name = name.split(" // ")[0]
                    results.append({
                        "Card Name": p['name'], "Set": p['set'], "TCG PID": p['tcg_pid'],
                        "Analysis": analysis,
                        "Source": src,
                        "For Deck": ", ".join(needed_decks.get(base_name, [])) if is_needed else "",
                        "Price": p['curr'], "High Ref": h_ref,
                        "Ref Set": "" if r_set == p['set'] else r_set,
                        "Dip %": round(((h_ref - p['curr']) / h_ref * 100), 2)
                    })

        df = pd.DataFrame(results)
        if df.empty: return logger.info("No dips found.")
        df = df.sort_values("Dip %", ascending=False).drop_duplicates(subset=['Card Name', 'Analysis'])

        print(f"\n[REPORT] MTG Global & Staple Dips:\n{df.to_string(index=False)}")
        self.generate_pdf(df)
        self.generate_tcg_import(df)


if __name__ == "__main__":
    MTGDipDetector().get_market_dips()
