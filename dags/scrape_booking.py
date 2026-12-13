"""Scrape Booking.com search-result prices for a destination and date windows.

Pipeline mode (Airflow KubernetesPodOperator, writes to the shared NFS volume):

    python scrape_booking.py --destination "Predeal, Romania" \
        --window 2026-12-20:2026-12-27 --window 2027-01-02:2027-01-05 \
        --out-dir /opt/airflow/data/booking/predeal/<run_id>

    Writes into --out-dir (or $OUT_DIR):
        <checkin>_<checkout>.jsonl   one per window, written atomically
        manifest.json                per-window status and row counts
        _SUCCESS                     written last, only if every window succeeded

    The directory is a pure function of the DAG run, so downstream tasks
    rebuild the same path from the template; no XCom and no sidecar needed.
    A window with 0 rows is a valid result and is recorded as such in the
    manifest; a missing _SUCCESS means the output did not land.

Ad-hoc mode (one window, local file or stdout):

    python scrape_booking.py --destination "Predeal, Romania" \
        --checkin 2026-11-15 --checkout 2026-11-22 --output prices.csv

Each run launches its own fresh, anonymous headless Chromium: no login,
no saved profile and no cookies carried between runs. Pass --headed to
watch it locally.

Exit codes: 0 all windows scraped (possibly with 0 rows), 1 at least one
window failed, 2 bad arguments.

Requires: pip install playwright && playwright install --with-deps chromium
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

# NOTE: playwright is imported lazily, inside Browser.__enter__, NOT here.
# This file lives in the Airflow dags/ folder, where the dag-processor imports
# every .py just to discover DAG objects. The Airflow image has no playwright,
# so a module-level import fails at PARSE time and the file is reported as a
# broken DAG on every parse cycle. booking_scraper.py defers its import for the
# same reason. The scrape itself runs in the Playwright image via KPO — see
# booking_dag.py.

log = logging.getLogger("booking_scraper")

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
FIELDS = ["destination", "checkin", "checkout", "nights", "name", "room",
          "total_price", "price_per_night", "currency", "score", "location",
          "url", "raw_price", "scraped_at"]

MANIFEST = "manifest.json"
SUCCESS = "_SUCCESS"
MANIFEST_VERSION = 1

EXTRACT_JS = """() => [...document.querySelectorAll('[data-testid="property-card"]')].map(c => {
  const t = s => (c.querySelector(s)?.innerText || '').trim();
  return {
    name: t('[data-testid="title"]'),
    location: t('[data-testid="address"]'),
    rating: t('[data-testid="review-score"]'),
    room: t('[data-testid="recommended-units"] h4')
          || t('[data-testid="recommended-units"]').split('\\n')[0],
    price: t('[data-testid="price-and-discounted-price"]'),
    url: (c.querySelector('a[data-testid="title-link"]')?.href || '').split('?')[0],
  };
})"""


# --------------------------------------------------------------------------- #
# Parsing helpers
# --------------------------------------------------------------------------- #

def build_url(destination: str, checkin: date, checkout: date,
              adults: int, rooms: int, currency: str) -> str:
    params = {
        "ss": destination,
        "checkin": checkin.isoformat(),
        "checkout": checkout.isoformat(),
        "group_adults": adults,
        "no_rooms": rooms,
        "group_children": 0,
        "selected_currency": currency,
        "lang": "en-gb",
    }
    return "https://www.booking.com/searchresults.html?" + urlencode(params)


def _parse_price(text: str) -> int | None:
    # Last number in the price block is the current (possibly discounted) price;
    # commas/dots/spaces are thousands separators.
    nums = re.findall(r"\d[\d.,\s]*\d|\d", text)
    return int(re.sub(r"\D", "", nums[-1])) if nums else None


def _parse_score(text: str) -> float | None:
    m = re.search(r"\b(\d{1,2}[.,]\d)\b", text)
    return float(m.group(1).replace(",", ".")) if m else None


def parse_window(text: str) -> tuple[date, date]:
    """'2026-12-20:2026-12-27' -> (checkin, checkout)."""
    try:
        a, b = text.split(":")
        checkin, checkout = date.fromisoformat(a), date.fromisoformat(b)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"window must be CHECKIN:CHECKOUT (YYYY-MM-DD:YYYY-MM-DD), got {text!r}")
    if checkout <= checkin:
        raise argparse.ArgumentTypeError(f"checkout must be after checkin in {text!r}")
    return checkin, checkout


def window_filename(checkin: date, checkout: date) -> str:
    return f"{checkin.isoformat()}_{checkout.isoformat()}.jsonl"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------- #
# Browser
# --------------------------------------------------------------------------- #

SIGNIN_DISMISS = (
    'button[aria-label="Dismiss sign-in info."], '
    '[role="dialog"] button[aria-label*="Dismiss" i], '
    '[role="dialog"] button[aria-label*="Close" i]'
)


def _accept_cookies(page) -> None:
    btn = page.locator("#onetrust-accept-btn-handler")
    try:
        btn.first.click(timeout=5000)
    except Exception:
        pass  # banner not shown (or already accepted in this context)


def _dismiss_popups(page) -> None:
    """Close the sign-in / Genius prompt Booking shows anonymous visitors."""
    page.keyboard.press("Escape")
    btn = page.locator(SIGNIN_DISMISS)
    try:
        if btn.count() and btn.first.is_visible():
            btn.first.click(timeout=2000)
    except Exception:
        pass  # popup vanished between the check and the click


def _load_all_results(page, max_rounds: int = 60, patience: int = 3) -> None:
    """Infinite-scroll (and click "Load more" if shown) until no new cards appear."""
    prev, stale = -1, 0
    for _ in range(max_rounds):
        _dismiss_popups(page)
        page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
        page.wait_for_timeout(2000)
        btn = page.locator('button:has-text("Load more results")')
        if btn.count() and btn.first.is_visible():
            btn.first.click()
            page.wait_for_timeout(2000)
        count = page.locator('[data-testid="property-card"]').count()
        stale = stale + 1 if count == prev else 0
        if stale >= patience:
            break
        prev = count
    log.info("Loaded %d property cards", prev)


def _no_results(page) -> bool:
    """True if Booking rendered its 'no properties found' state instead of cards."""
    h1 = page.locator("h1").first
    text = h1.inner_text() if h1.count() else ""
    return bool(re.search(r"\b0 properties\b|no properties found", text, re.I))


def scrape_window(context, destination: str, checkin: date, checkout: date,
                  adults: int, rooms: int, currency: str) -> list[dict]:
    """Scrape one checkin/checkout window in a fresh page of an open context."""
    nights = (checkout - checkin).days
    url = build_url(destination, checkin, checkout, adults, rooms, currency)
    log.info("Fetching %s", url)

    page = context.new_page()
    try:
        page.goto(url, wait_until="domcontentloaded", timeout=60000)
        _accept_cookies(page)
        _dismiss_popups(page)
        try:
            page.wait_for_selector('[data-testid="property-card"]', timeout=45000)
        except Exception:
            # A genuinely empty search is a valid result; anything else
            # (block page, layout change, timeout) is a failure.
            if _no_results(page):
                log.info("Booking reports no properties for %s..%s", checkin, checkout)
                return []
            raise
        log.info("Search header: %s", page.locator("h1").first.inner_text())
        _load_all_results(page)
        raw = page.evaluate(EXTRACT_JS)
    finally:
        page.close()

    scraped_at = _now()
    rows = []
    for r in raw:
        total = _parse_price(r["price"])
        rows.append({
            "destination": destination,
            "checkin": checkin.isoformat(),
            "checkout": checkout.isoformat(),
            "nights": nights,
            "name": r["name"],
            "room": r["room"],
            "total_price": total,
            "price_per_night": round(total / nights) if total else None,
            "currency": currency,
            "score": _parse_score(r["rating"]),
            "location": r["location"],
            "url": r["url"],
            "raw_price": r["price"],
            "scraped_at": scraped_at,
        })
    rows.sort(key=lambda x: (x["total_price"] is None, x["total_price"] or 0))
    log.info("Scraped %d properties for %s..%s", len(rows), checkin, checkout)
    return rows


class Browser:
    """Context manager yielding a fresh, anonymous Chromium context.

    No user profile and no stored cookies: every run starts as a
    first-time visitor, so the cookie banner and sign-in prompt are
    handled on each page instead of relying on a logged-in session.
    """

    def __init__(self, headless: bool):
        self.headless = headless

    def __enter__(self):
        from playwright.sync_api import sync_playwright

        # Extra Chromium flags, space-separated. Set in the pod but not locally:
        # Chromium refuses its own sandbox when it cannot create user
        # namespaces, which is the case in a container without SYS_ADMIN, so a
        # pod run needs --no-sandbox. Local runs keep the sandbox enabled.
        extra_args = os.environ.get("BOOKING_CHROMIUM_ARGS", "").split()

        self._pw = sync_playwright().start()
        try:
            self._browser = self._pw.chromium.launch(
                headless=self.headless,
                args=["--disable-blink-features=AutomationControlled",
                      *extra_args],
            )
            return self._browser.new_context(
                user_agent=USER_AGENT,
                locale="en-GB",
                timezone_id="Europe/Bucharest",
                viewport={"width": 1366, "height": 900},
                extra_http_headers={"Accept-Language": "en-GB,en;q=0.9"},
            )
        except Exception:
            self._pw.stop()
            raise

    def __exit__(self, *exc):
        try:
            self._browser.close()
        finally:
            self._pw.stop()


# --------------------------------------------------------------------------- #
# Output
# --------------------------------------------------------------------------- #

def _atomic_write(path: Path, write) -> None:
    """Write via a temp file in the same directory, fsync, then os.replace.

    Readers on the NFS volume see either the old file or the complete new
    one, never a partial write.
    """
    tmp = path.with_name(f".{path.name}.tmp")
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        write(f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def write_jsonl(rows: list[dict], path: Path) -> None:
    def _w(f):
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    _atomic_write(path, _w)


def write_json(obj, path: Path) -> None:
    _atomic_write(path, lambda f: json.dump(obj, f, ensure_ascii=False, indent=1))


def prepare_out_dir(out_dir: Path) -> None:
    """Create the run directory and clear output from a previous try.

    A retry of the same DAG run reuses the same directory, so stale window
    files and an old _SUCCESS must not survive. Only files this script
    writes are removed.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    for p in out_dir.iterdir():
        if p.is_file() and (p.suffix == ".jsonl" or p.name in (MANIFEST, SUCCESS)
                            or p.name.endswith(".tmp")):
            p.unlink()


def run_pipeline(args) -> int:
    out_dir = Path(args.out_dir)
    if not out_dir.is_absolute():
        log.error("--out-dir must be absolute, got %s", out_dir)
        return 2
    prepare_out_dir(out_dir)

    manifest = {
        "version": MANIFEST_VERSION,
        "destination": args.destination,
        "adults": args.adults,
        "rooms": args.rooms,
        "currency": args.currency,
        "started_at": _now(),
        "finished_at": None,
        "complete": False,
        "windows": [],
    }
    failed = 0
    with Browser(headless=not args.headed) as context:
        for checkin, checkout in args.window:
            entry = {"checkin": checkin.isoformat(), "checkout": checkout.isoformat(),
                     "file": window_filename(checkin, checkout)}
            try:
                rows = scrape_window(context, args.destination, checkin, checkout,
                                     args.adults, args.rooms, args.currency)
                write_jsonl(rows, out_dir / entry["file"])
                entry.update(status="ok", rows=len(rows))
            except Exception as e:  # keep going: one bad window shouldn't hide the rest
                log.exception("Window %s..%s failed", checkin, checkout)
                entry.update(status="error", rows=None, error=f"{type(e).__name__}: {e}"[:500])
                failed += 1
            manifest["windows"].append(entry)
            write_json(manifest, out_dir / MANIFEST)  # progress survives a crash

    manifest["finished_at"] = _now()
    manifest["complete"] = failed == 0
    write_json(manifest, out_dir / MANIFEST)

    if failed:
        log.error("%d of %d windows failed; not writing %s", failed, len(args.window), SUCCESS)
        return 1
    # Written last: its presence means every window file listed in the manifest landed.
    write_json({"finished_at": manifest["finished_at"],
                "rows": sum(w["rows"] for w in manifest["windows"])},
               out_dir / SUCCESS)
    log.info("Wrote %d windows to %s", len(manifest["windows"]), out_dir)
    return 0


def write_output(rows: list[dict], path: str) -> None:
    if path == "-":
        json.dump(rows, sys.stdout, ensure_ascii=False, indent=1)
    elif path.endswith(".csv"):
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS)
            w.writeheader()
            w.writerows(rows)
    elif path.endswith(".jsonl"):
        write_jsonl(rows, Path(path))
    else:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(rows, f, ensure_ascii=False, indent=1)


def run_adhoc(args) -> int:
    with Browser(headless=not args.headed) as context:
        rows = scrape_window(context, args.destination, args.checkin, args.checkout,
                             args.adults, args.rooms, args.currency)
    if not rows:
        log.warning("No results scraped")
    write_output(rows, args.output)
    return 0


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--destination", required=True, help='e.g. "Predeal, Romania"')
    ap.add_argument("--adults", type=int, default=2)
    ap.add_argument("--rooms", type=int, default=1)
    ap.add_argument("--currency", default="RON")
    ap.add_argument("--headed", action="store_true", help="show the browser window")

    pipe = ap.add_argument_group("pipeline mode")
    pipe.add_argument("--window", action="append", type=parse_window, default=[],
                      metavar="CHECKIN:CHECKOUT", help="repeatable, e.g. 2026-12-20:2026-12-27")
    pipe.add_argument("--out-dir", default=os.environ.get("OUT_DIR"),
                      help="run directory on the shared volume (default: $OUT_DIR)")

    adhoc = ap.add_argument_group("ad-hoc mode")
    adhoc.add_argument("--checkin", type=date.fromisoformat, help="YYYY-MM-DD")
    adhoc.add_argument("--checkout", type=date.fromisoformat, help="YYYY-MM-DD")
    adhoc.add_argument("--output", default="-", help=".csv, .json, .jsonl or - for stdout")

    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(message)s")

    if args.window:
        if not args.out_dir:
            ap.error("--window needs --out-dir or $OUT_DIR")
        if args.checkin or args.checkout:
            ap.error("use either --window (pipeline) or --checkin/--checkout (ad-hoc), not both")
        return run_pipeline(args)

    if not (args.checkin and args.checkout):
        ap.error("give --window ... --out-dir, or --checkin and --checkout")
    if args.checkout <= args.checkin:
        ap.error("checkout must be after checkin")
    return run_adhoc(args)


if __name__ == "__main__":
    sys.exit(main())
