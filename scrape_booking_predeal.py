"""Scrape Booking.com search-result prices for a destination and date range.

Usage:
    python scrape_booking_predeal.py --destination "Predeal, Romania" \
        --checkin 2026-11-15 --checkout 2026-11-22 --output prices.csv

By default a headless Chromium is launched (suitable for Airflow workers).
Pass --cdp-url http://localhost:9222 to attach to an already-running,
logged-in browser instead.

Requires: pip install playwright && playwright install --with-deps chromium
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import re
import sys
from datetime import date
from urllib.parse import urlencode

from playwright.sync_api import sync_playwright

log = logging.getLogger("booking_scraper")

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
FIELDS = ["destination", "checkin", "checkout", "nights", "name", "room",
          "total_price", "price_per_night", "currency", "score", "location",
          "url", "raw_price"]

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


def _load_all_results(page, max_rounds: int = 60, patience: int = 3) -> None:
    """Infinite-scroll (and click "Load more" if shown) until no new cards appear."""
    prev, stale = -1, 0
    for _ in range(max_rounds):
        page.keyboard.press("Escape")  # dismiss sign-in / promo dialogs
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


def scrape(destination: str, checkin: date, checkout: date, adults: int = 2,
           rooms: int = 1, currency: str = "RON", cdp_url: str | None = None,
           headless: bool = True) -> list[dict]:
    if checkout <= checkin:
        raise ValueError("checkout must be after checkin")
    nights = (checkout - checkin).days
    url = build_url(destination, checkin, checkout, adults, rooms, currency)
    log.info("Fetching %s", url)

    with sync_playwright() as p:
        if cdp_url:
            browser = p.chromium.connect_over_cdp(cdp_url)
            context = browser.contexts[0]
        else:
            browser = p.chromium.launch(headless=headless)
            context = browser.new_context(user_agent=USER_AGENT, locale="en-GB",
                                          viewport={"width": 1366, "height": 900})
        page = context.new_page()
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=60000)
            consent = page.locator("#onetrust-accept-btn-handler")
            if consent.count():
                consent.first.click()
            page.wait_for_selector('[data-testid="property-card"]', timeout=45000)
            header = page.locator("h1").first.inner_text()
            log.info("Search header: %s", header)
            _load_all_results(page)
            raw = page.evaluate(EXTRACT_JS)
        finally:
            page.close()
            if not cdp_url:
                browser.close()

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
        })
    rows.sort(key=lambda x: (x["total_price"] is None, x["total_price"] or 0))
    log.info("Scraped %d properties", len(rows))
    return rows


def write_output(rows: list[dict], path: str) -> None:
    if path == "-":
        json.dump(rows, sys.stdout, ensure_ascii=False, indent=1)
    elif path.endswith(".csv"):
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS)
            w.writeheader()
            w.writerows(rows)
    else:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(rows, f, ensure_ascii=False, indent=1)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--destination", required=True, help='e.g. "Predeal, Romania"')
    ap.add_argument("--checkin", required=True, type=date.fromisoformat, help="YYYY-MM-DD")
    ap.add_argument("--checkout", required=True, type=date.fromisoformat, help="YYYY-MM-DD")
    ap.add_argument("--adults", type=int, default=2)
    ap.add_argument("--rooms", type=int, default=1)
    ap.add_argument("--currency", default="RON")
    ap.add_argument("--output", default="-", help=".csv, .json, or - for stdout (default)")
    ap.add_argument("--cdp-url", help="attach to an existing browser, e.g. http://localhost:9222")
    ap.add_argument("--headed", action="store_true", help="show the browser window")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(message)s")
    rows = scrape(args.destination, args.checkin, args.checkout, args.adults,
                  args.rooms, args.currency, args.cdp_url, headless=not args.headed)
    if not rows:
        log.error("No results scraped")
        return 1
    write_output(rows, args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
