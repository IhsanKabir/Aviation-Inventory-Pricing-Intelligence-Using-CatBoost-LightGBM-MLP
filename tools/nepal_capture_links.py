"""Nepal Airlines capture links - the slow part of a HAR, made click-only.

Nepal Airlines (book-nac.crane.aero) can't be searched by a program (Cloudflare),
so you search in your browser and save the HAR. This prints the ready-made search
links for the routes and dates you give, so you don't type searches into the site:

  1. open your browser, open DevTools (F12) -> Network, tick "Preserve log";
  2. open each link below (middle-click = new tab is fine), let the results load,
     and on the cheapest fare click through to the cart for its tax breakdown;
  3. with every link done, right-click any request -> "Save all as HAR with
     content", name it nepal.har, and drop it in your capture folder.

One HAR holds the whole session - every search and cart above - so you save once.

    python tools/nepal_capture_links.py KTM-KUL 2027-01-12
    python tools/nepal_capture_links.py KTM-KUL,KUL-KTM 2027-01-12..2027-01-20
    python tools/nepal_capture_links.py KTM-KUL 2027-01-12 --currency USD
"""
from __future__ import annotations

import sys
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from modules import crane_ibe as C  # noqa: E402


def _dates(token: str) -> list:
    if ".." in token:
        a, b = token.split("..", 1)
        start = datetime.strptime(a, "%Y-%m-%d").date()
        end = datetime.strptime(b, "%Y-%m-%d").date()
        if end < start:
            start, end = end, start
        return [start + timedelta(days=i) for i in range((end - start).days + 1)]
    return [datetime.strptime(token, "%Y-%m-%d").date()]


def _parse(argv: list) -> tuple:
    routes, days, currency = [], [], "NPR"
    rest = list(argv)
    for i, a in enumerate(rest):
        if a == "--currency" and i + 1 < len(rest):
            currency = rest[i + 1].upper()
        elif "-" in a and "/" not in a and len(a) <= 15 and a[:3].isalpha():
            routes += [tuple(r.upper().split("-")) for r in a.split(",") if "-" in r]
        elif a[:4].isdigit():
            days += _dates(a)
    if not routes:
        routes = [("KTM", "KUL")]
    if not days:
        days = [date.today() + timedelta(days=21)]
    return routes, days, currency


def main(argv: list) -> int:
    routes, days, currency = _parse(argv)
    pairs = [(o, d, day) for (o, d) in routes for day in days]
    print(f"Nepal Airlines capture links - {len(pairs)} search(es), {currency}\n")
    print("In your browser: DevTools (F12) > Network > tick 'Preserve log', then open each:\n")
    for o, d, day in pairs:
        print(f"  {o}-{d}  {day:%d %b %Y}")
        print(f"    {C.landing_url(o, d, day, currency)}")
    print("\nThen: click the cheapest fare on each to reach its cart (for the tax")
    print("breakdown), and 'Save all as HAR with content' as nepal.har into your folder.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
