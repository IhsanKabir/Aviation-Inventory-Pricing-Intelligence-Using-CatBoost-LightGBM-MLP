"""Can Nepal Airlines' booking site be searched without a browser? (RUN THIS YOURSELF)

This is the one step that touches book-nac.crane.aero. It makes the same requests your
browser made in the saved HAR - one search, single-threaded, a pause between requests:

  1. the booking page for the search (gives the session),
  2. the results page (flights and the cheapest fare per cabin),
  3. with --breakdown: the cheapest Economy fare put in the cart, and the cart
     (fare basis, base fare, YR, each tax).

It prints whether Cloudflare let it through, each step's HTTP status, and what was
found. It never prints cookies or the session ids.

    python tools/test_nepal_live.py                         # KTM-KUL, 3 weeks out
    python tools/test_nepal_live.py KUL-KTM 2027-01-20
    python tools/test_nepal_live.py KTM-KUL 2027-01-12 --breakdown
    python tools/test_nepal_live.py --currency USD --save   # --save keeps the pages in
                                                            # output/manual_sessions/nepal_probe/
"""
from __future__ import annotations

import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from modules import crane_ibe as C  # noqa: E402

PAUSE_SEC = 2.0                  # between requests, like a person clicking
TIMEOUT_SEC = 30
SAVE_DIR = ROOT / "output" / "manual_sessions" / "nepal_probe"   # git-ignored
BROWSER = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Upgrade-Insecure-Requests": "1",
}
AJAX = {"Accept": "*/*", "X-Requested-With": "XMLHttpRequest"}


def _args(argv: list) -> dict:
    out = {"origin": "KTM", "destination": "KUL", "day": date.today() + timedelta(days=21),
           "currency": "NPR", "breakdown": "--breakdown" in argv, "save": "--save" in argv}
    rest = [a for a in argv if a not in ("--breakdown", "--save")]
    for i, a in enumerate(rest):
        if a == "--currency" and i + 1 < len(rest):
            out["currency"] = rest[i + 1].upper()
        elif len(a) == 7 and a[3] == "-" and a.replace("-", "").isalpha():
            out["origin"], out["destination"] = a.upper().split("-")
        elif len(a) == 10 and a[4] == "-":
            out["day"] = datetime.strptime(a, "%Y-%m-%d").date()
    return out


def _get(session: requests.Session, step: str, url: str, extra: dict, referer: str,
         save: bool):
    """One request; -> (page, problem). Prints the step's status line."""
    headers = {"Referer": referer, **extra} if referer else dict(extra)
    try:
        r = session.get(url, headers=headers, timeout=TIMEOUT_SEC)
    except requests.RequestException as exc:
        print(f"  {step:<9} FAILED: {type(exc).__name__}: {exc}")
        return "", "network error"
    page = r.text or ""
    problem = C.blocked(r.status_code, dict(r.headers), page)
    print(f"  {step:<9} HTTP {r.status_code}  {len(page):>7} chars"
          + (f"  <- BLOCKED: {problem}" if problem else ""))
    if save:
        SAVE_DIR.mkdir(parents=True, exist_ok=True)
        (SAVE_DIR / f"{step}.html").write_text(page, encoding="utf-8")
    time.sleep(PAUSE_SEC)
    return page, problem


def _print_results(results: list) -> None:
    if not results:
        print("  no flights on the results page (none that day, or the page changed)")
    for it in results:
        legs = "  ".join(f"{x.flight} {x.origin}-{x.destination} {x.day} {x.departs}-{x.arrives}"
                         for x in it.legs)
        fares = "  ".join(f"{f.cabin.title()} {f.price:,.0f} {f.currency}"
                          + (f" (last {f.seats})" if f.seats else "") for f in it.fares)
        print(f"  {legs}  [{it.stops}]\n      {fares or 'no fares shown'}")


def _breakdown(session, sid_cid, results, referer, save) -> None:
    economy = [(i, f) for i, it in enumerate(results) for f in it.fares if f.cabin == "ECONOMY"]
    if not economy:
        print("  no Economy fare to put in the cart")
        return
    journey, fare = min(economy, key=lambda x: x[1].price)
    _sid, cid = sid_cid
    select, problem = _get(session, "select", C.select_url(cid, fare.fare_id, journey), AJAX,
                           referer, save)
    if problem:
        return
    basket, problem = _get(session, "basket", C.basket_url(cid), AJAX, referer, save)
    if problem:
        return
    b = C.parse_basket(basket, C.parse_fare_basis(select))
    if not b:
        print("  the cart page had no price breakdown")
        return
    codes = ", ".join(f"{k} {v:,.0f}" for k, v in b.codes.items())
    print(f"  fare basis {b.fare_basis or '?'} (class {b.rbd or '?'}): base {b.airfare:,.0f}, "
          f"taxes {b.total_tax or 0:,.0f}, total {b.total or 0:,.0f} {b.currency}\n"
          f"      codes: {codes}")


def main(argv: list) -> int:
    a = _args(argv)
    print(f"Nepal Airlines live test: {a['origin']}-{a['destination']} {a['day']} "
          f"({a['currency']}){'  + breakdown' if a['breakdown'] else ''}\n")
    session = requests.Session()
    session.headers.update(BROWSER)

    landing = C.landing_url(a["origin"], a["destination"], a["day"], a["currency"])
    page, problem = _get(session, "booking", landing, {}, "", a["save"])
    ids = C.session_ids(page) if not problem else None
    cookies = sorted(c.name for c in session.cookies)
    print(f"            cookies set: {', '.join(cookies) or 'none'}   session ids: "
          f"{'found' if ids else 'NOT found'}")
    if problem or not ids:
        print("\nVERDICT: blocked at the first page - a plain program can't search this "
              "site; it would need a real browser (or HAR captures).")
        return 2

    results_url = C.search_url(*ids, a["origin"], a["destination"], a["day"], a["currency"])
    page, problem = _get(session, "results", results_url, {}, landing, a["save"])
    if problem:
        print("\nVERDICT: the first page worked but the search was blocked.")
        return 2
    results = C.parse_results(page)
    print()
    _print_results(results)
    if a["breakdown"] and results:
        print()
        _breakdown(session, ids, results, results_url, a["save"])
    print(f"\nVERDICT: {'WORKS' if results else 'REACHED THE SITE, NO FLIGHTS READ'} - "
          f"{len(results)} itinerary(ies) without a browser."
          + ("" if results else " Re-run with --save and send the files in "
             "output/manual_sessions/nepal_probe/ (or try another date)."))
    return 0 if results else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
