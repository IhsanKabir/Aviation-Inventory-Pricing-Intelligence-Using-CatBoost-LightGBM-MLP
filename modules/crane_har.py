"""Nepal Airlines (Hitit "Crane") HAR -> repo-standard offer rows for the Fare tab.

Crane's site can't be searched by a plain program (Cloudflare blocks the first
request with a managed challenge), so the browser does the searching and this reads
the pages it saved. One HAR holds a whole session: many searches, and the cart pages
for the fares the user clicked. From it this builds one offer per (itinerary, cabin):

  * the itinerary and the cheapest fare of each cabin come from the results pages;
  * the base fare and the tax breakdown (fare basis -> booking class, each tax, YR)
    come from a cart page, matched to the fare by equal total in the same currency -
    a cart total always equals the fare shown on the results page;
  * money is converted to BDT at the day's rate (Crane prices in NPR, MYR or
    whichever currency was captured), so RA sits beside the BDT sources. A fare in
    a currency with no known rate is skipped, with a note, rather than shown wrong.

The readers themselves live in modules.crane_ibe (shared with the live test tool);
this module only matches breakdowns, converts, and shapes the offer dicts.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qsl, urlsplit

from modules import crane_ibe as C
from modules import fx
from modules.har_io import load_har

AIRLINE = "RA"
_MONTHS = "%d %b %Y"


class _Rates:
    """BDT per 1 unit, from the day's market feed; only real rates, so a missing
    one skips its fares instead of converting at a wrong 1.0."""

    def __init__(self) -> None:
        self._bdt_per, _ = fx.market_rates()
        self.missing: set = set()

    def to_bdt(self, amount: float, currency: str) -> Optional[float]:
        if currency == "BDT":
            return amount
        rate = self._bdt_per.get(currency)
        if not rate:
            self.missing.add(currency)
            return None
        return amount * rate


def _entry_url(entry: dict) -> tuple:
    u = urlsplit((entry.get("request") or {}).get("url", ""))
    return u.path, dict(parse_qsl(u.query, keep_blank_values=True))


def _iso(day: str, clock: str) -> Optional[str]:
    """'12 Jan 2027' + '22:20' -> '2027-01-12T22:20:00'; None if the day is missing."""
    if not day:
        return None
    try:
        d = datetime.strptime(day, _MONTHS).date()
    except ValueError:
        return None
    return f"{d.isoformat()}T{clock or '00:00'}:00"


def _breakdowns(entries: list) -> dict:
    """{(currency, rounded total): Breakdown} for every cart page, with the fare
    basis taken from the selectFlight page just before it."""
    out: dict = {}
    last_basis = ""
    for entry in entries:
        path, _q = _entry_url(entry)
        body = (((entry.get("response") or {}).get("content") or {}).get("text")) or ""
        if path.endswith("/ibe/availability/selectFlight"):
            last_basis = C.parse_fare_basis(body) or last_basis
        elif path.endswith("/ibe/availability/basket"):
            b = C.parse_basket(body, last_basis)
            if b and b.total is not None:
                out.setdefault((b.currency, round(b.total)), b)
            last_basis = ""
    return out


def _stops(itinerary) -> int:
    text = (itinerary.stops or "").lower()
    if "nonstop" in text or "non-stop" in text or "direct" in text:
        return 0
    digits = "".join(c for c in text if c.isdigit())
    return int(digits) if digits else max(len(itinerary.legs) - 1, 0)


def _offer(itinerary, fare, trip: str, rates: _Rates,
           breakdown) -> Optional[dict[str, Any]]:
    gross = rates.to_bdt(fare.price, fare.currency)
    if gross is None or gross <= 0:
        return None
    out = itinerary.legs[0]
    last = itinerary.legs[-1]
    row: dict[str, Any] = {
        "channel": "crane", "persona": "B2C", "airline": AIRLINE,
        "flight_number": out.flight[2:] if out.flight.startswith(AIRLINE) else out.flight,
        "origin": out.origin, "destination": last.destination if trip == "OW" else out.destination,
        "departure": _iso(out.day, out.departs),
        "arrival": _iso(out.arrival_day or out.day, out.arrives),
        "stops": _stops(itinerary) if trip == "OW" else 0,
        "cabin_class": fare.cabin.title(),
        "gross_total_bdt": round(gross),
        "seat_available": fare.seats,
        "trip_type": trip,
    }
    if trip == "RT" and len(itinerary.legs) > 1:
        ret = itinerary.legs[1]
        row.update({
            "destination": out.destination,
            "stops": 0,
            "return_departure": _iso(ret.day, ret.departs),
            "return_flight_number": ret.flight[2:] if ret.flight.startswith(AIRLINE) else ret.flight,
            "return_airline": AIRLINE,
        })
    if breakdown is not None:
        base = rates.to_bdt(breakdown.airfare or 0, breakdown.currency)
        codes = []
        for code, amount in breakdown.codes.items():
            bdt = rates.to_bdt(amount, breakdown.currency)
            if bdt is not None:
                codes.append((code, round(bdt)))
        # Tax total is every itemised code, surcharges (YR) included: the engine
        # reads Gross = Base + Tax and breaks out YQ/YR separately, and a total
        # short of the codes would be flagged as "codes don't add up".
        row.update({
            "base_fare_bdt": round(base) if base else 0,
            "tax_total": sum(a for _c, a in codes),
            "taxes_breakdown": codes,
            "rbd": breakdown.rbd,
        })
    return row


def parse_har(har_path: str) -> list[dict[str, Any]]:
    """Offer rows (adult Economy/Business) from a book-nac.crane.aero HAR."""
    har = load_har(har_path)
    entries = list((har.get("log") or {}).get("entries", []))
    rates = _Rates()
    breakdowns = _breakdowns(entries)
    rows: list[dict[str, Any]] = []
    for entry in entries:
        path, query = _entry_url(entry)
        if not path.endswith("/ibe/availability/create"):
            continue
        body = (((entry.get("response") or {}).get("content") or {}).get("text")) or ""
        trip = "RT" if query.get("tripType") == "ROUND_TRIP" else "OW"
        for itinerary in C.parse_results(body):
            for fare in itinerary.fares:
                key = (fare.currency, round(fare.price))
                row = _offer(itinerary, fare, trip, rates, breakdowns.get(key))
                if row:
                    rows.append(row)
    return rows
