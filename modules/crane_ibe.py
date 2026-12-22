"""Hitit "Crane" booking engine (Nepal Airlines: book-nac.crane.aero) - requests and
page readers.

Crane renders its pages on the server, so a search is two page loads, not an API:

  1. GET /ibe/availability?<the whole search>   -> a page whose <body> carries the
     session ids (data-sid, data-cid);
  2. GET /ibe/availability/create?_sid&_cid&<search> -> the results page: one
     `js-journey` block per itinerary, each with its legs and the cheapest fare
     per cabin (price, currency, "Last n" seats, and the fare's id).

A fare's breakdown (fare basis, base, surcharges, each tax) is shown only once it
is in the cart: GET /ibe/availability/selectFlight?fareReferenceId=<fare id>, then
GET /ibe/availability/basket?page=content.

The same readers work on live pages and on pages saved in a HAR. Everything here is
plain-string parsing of Crane's fixed templates (stdlib only, nothing to bundle).
"""
from __future__ import annotations

import html
import re
from dataclasses import dataclass, field
from datetime import date
from typing import Optional
from urllib.parse import urlencode

HOST = "https://book-nac.crane.aero"
PASSENGER_TYPES = ("ADLT", "CHLD", "INFT", "NTNL")       # adult, child, infant, Nepalese

_BODY_IDS = re.compile(r"<body[^>]*\bdata-cid=\"([^\"]+)\"[^>]*\bdata-sid=\"([^\"]+)\"", re.S)
_JOURNEY = re.compile(r'<div class="js-journey"')
_FLIGHT_NO = re.compile(r'<span class="flight-no">\s*([A-Z0-9]{2})-?(\d{1,4})\s*</span>')
_TIME = re.compile(r'<span class="time">\s*(\d{1,2}:\d{2})\s*</span>')
_PORT = re.compile(r'<span class="port">\s*[^<]*\(([A-Z]{3})\)\s*</span>')
_DATE = re.compile(r'<span class="date">\s*(\d{1,2} [A-Z][a-z]{2} \d{4})\s*</span>')
_STOPS = re.compile(r'<span class="total-stop">\s*([^<]+?)\s*</span>')
_WITHIN_FARE = r"(?:(?!data-fare-id=).)*?"          # never run into the next fare item
_FARE = re.compile(
    r'data-fare-id="([^"]+)"' + _WITHIN_FARE + r'<span class="fare-type ([A-Z_]+)">'
    + _WITHIN_FARE + r'<span class="price(?:-best-offer)?\s*">\s*([\d,]+(?:\.\d+)?)\s*</span>'
    + _WITHIN_FARE + r'<span class="\s*currency(?:-best-offer)?">\s*([A-Z]{3})\s*</span>'
    r'(?:(?:(?!data-fare-id=).){0,600}?<span class="count">\s*(\d+)\s*</span>)?', re.S)
_AIRFARE = re.compile(r'base-fare-price">\s*<span[^>]*>\s*([\d,]+\.\d{2}) ([A-Z]{3})', re.S)
_TOTAL_TAX = re.compile(r'total-tax-price">\s*<span[^>]*>\s*([\d,]+\.\d{2}) ([A-Z]{3})', re.S)
# a tax or surcharge row: "Value Added Tax (T6)" / "Fuel Surcharge (YR)" and its amount
_CODE_ROW = re.compile(r'<th[^>]*>([^<]*?)\(([A-Z0-9]{2})\)\s*</th>\s*<td[^>]*>\s*'
                       r'(?:<span[^>]*>)?\s*([\d,]+\.\d{2}) ([A-Z]{3})', re.S)
_GRAND_TOTAL = re.compile(r'grand-total-price">\s*([\d,]+\.\d{2}) ([A-Z]{3})')
_FARE_BASIS = re.compile(r'reference\.?\s*code\W*\s*([A-Z][A-Z0-9]{2,9})\b', re.I)
_CHALLENGE = ("Just a moment", "cf-browser-verification", "challenges.cloudflare.com",
              "Attention Required! | Cloudflare", "cf-chl-")


@dataclass(frozen=True)
class Leg:
    flight: str                  # "RA415"
    origin: str
    destination: str
    departs: str                 # "22:20"
    arrives: str
    day: str                     # "12 Jan 2027" (departure)
    arrival_day: str = ""        # "13 Jan 2027"; "" when the page shows one date


@dataclass(frozen=True)
class Fare:
    cabin: str                   # "ECONOMY", "BUSINESS"
    price: float                 # the total for the passengers searched
    currency: str
    seats: Optional[int]         # "Last 2" -> 2; None when not shown
    fare_id: str                 # for selectFlight


@dataclass(frozen=True)
class Itinerary:
    legs: tuple
    stops: str                   # "Nonstop", "1 Stop", ...
    fares: tuple

    @property
    def flights(self) -> str:
        return "/".join(x.flight for x in self.legs)


@dataclass(frozen=True)
class Breakdown:
    fare_basis: str              # "MRTKULR"; its first letter is the booking class
    currency: str
    airfare: Optional[float]
    total_tax: Optional[float]
    codes: dict = field(default_factory=dict)   # {"YR": 13230.0, "T6": 6178.0, ...}
    total: Optional[float] = None

    @property
    def rbd(self) -> str:
        return self.fare_basis[:1]


# ── requests ──────────────────────────────────────────────────────────────────


def _passengers(adults: int, style: str) -> list:
    counts = (adults, 0, 0, 0)
    out = []
    for i, (kind, n) in enumerate(zip(PASSENGER_TYPES, counts)):
        if style == "brackets":
            out += [(f"passengerQuantities[{i}][passengerType]", kind),
                    (f"passengerQuantities[{i}][quantity]", str(n))]
        else:
            out += [(f"passengerQuantities[{i}].passengerType", kind),
                    (f"passengerQuantities[{i}].quantity", str(n))]
    return out


def landing_url(origin: str, destination: str, day: date, currency: str = "NPR",
                adults: int = 1) -> str:
    """The deep link the airline's own site opens (one way): sets up the session."""
    when = day.strftime("%d.%m.%Y")
    query = [("tripType", "ONE_WAY"), ("depPort", origin), ("arrPort", destination),
             ("departureDate", when), ("returnDate", when), ("currency", currency),
             ("lang", "en")] + _passengers(adults, "brackets")
    return f"{HOST}/ibe/availability?{urlencode(query)}"


def search_url(sid: str, cid: str, origin: str, destination: str, day: date,
               currency: str = "NPR", adults: int = 1) -> str:
    """The results page for a one-way search in the session (sid, cid)."""
    query = ([("_sid", sid), ("_cid", cid), ("currency", currency)]
             + _passengers(adults, "dots")
             + [("cabinClass", ""), ("tripType", "ONE_WAY"),
                ("flightRequestList[0].depPort", origin),
                ("flightRequestList[0].arrPort", destination),
                ("flightRequestList[0].date", day.strftime("%d %b %Y"))])
    return f"{HOST}/ibe/availability/create?{urlencode(query)}"


def select_url(cid: str, fare_id: str, journey: int = 0) -> str:
    query = [("_cid", cid), ("availIndex", str(journey)), ("fareReferenceId", fare_id),
             ("selectedPackageName", "")]
    return f"{HOST}/ibe/availability/selectFlight?{urlencode(query)}"


def basket_url(cid: str) -> str:
    return f"{HOST}/ibe/availability/basket?{urlencode([('_cid', cid), ('page', 'content')])}"


# ── page readers ──────────────────────────────────────────────────────────────


def blocked(status: int, headers: dict, page: str) -> Optional[str]:
    """Why a response is a Cloudflare block or challenge rather than Crane's page."""
    lowered = {str(k).lower(): str(v) for k, v in (headers or {}).items()}
    if lowered.get("cf-mitigated", "").lower() == "challenge":
        return "Cloudflare challenge (cf-mitigated: challenge)"
    marker = next((m for m in _CHALLENGE if m in (page or "")[:20000]), None)
    if marker:
        return f"Cloudflare challenge page ({marker!r})"
    if status in (403, 429, 503):
        return f"HTTP {status}"
    return None


def session_ids(page: str) -> Optional[tuple]:
    """(sid, cid) from a Crane page's <body>, or None."""
    m = _BODY_IDS.search(page or "")
    if m:
        return m.group(2), m.group(1)
    sid = re.search(r'\bdata-sid="([^"]+)"', page or "")
    cid = re.search(r'\bdata-cid="([^"]+)"', page or "")
    return (sid.group(1), cid.group(1)) if sid and cid else None


def _number(text: str) -> float:
    return float(text.replace(",", ""))


def _itinerary(chunk: str) -> Optional[Itinerary]:
    numbers = list(dict.fromkeys(f"{a}{n}" for a, n in _FLIGHT_NO.findall(chunk)))
    if not numbers:
        return None
    times, ports, days = _TIME.findall(chunk), _PORT.findall(chunk), _DATE.findall(chunk)
    legs = []
    for i, flight in enumerate(numbers):
        legs.append(Leg(flight=flight,
                        origin=ports[2 * i] if 2 * i < len(ports) else "",
                        destination=ports[2 * i + 1] if 2 * i + 1 < len(ports) else "",
                        departs=times[2 * i] if 2 * i < len(times) else "",
                        arrives=times[2 * i + 1] if 2 * i + 1 < len(times) else "",
                        day=days[2 * i] if 2 * i < len(days) else "",
                        arrival_day=days[2 * i + 1] if 2 * i + 1 < len(days) else ""))
    fares, seen = [], set()
    for fare_id, cabin, price, currency, seats in _FARE.findall(chunk):
        if fare_id in seen:
            continue
        seen.add(fare_id)
        fares.append(Fare(cabin=cabin, price=_number(price), currency=currency,
                          seats=int(seats) if seats else None, fare_id=html.unescape(fare_id)))
    stops = _STOPS.search(chunk)
    return Itinerary(legs=tuple(legs), stops=stops.group(1) if stops else "",
                     fares=tuple(fares))


def parse_results(page: str) -> list:
    """Every itinerary on a one-way results page (empty when none were found)."""
    starts = [m.start() for m in _JOURNEY.finditer(page or "")]
    out = []
    for i, start in enumerate(starts):
        end = starts[i + 1] if i + 1 < len(starts) else len(page)
        itinerary = _itinerary(page[start:end])
        if itinerary:
            out.append(itinerary)
    return out


def parse_fare_basis(select_page: str) -> str:
    text = re.sub(r"<[^>]+>", " ", select_page or "")
    m = _FARE_BASIS.search(html.unescape(text))
    return m.group(1) if m else ""


def parse_basket(page: str, fare_basis: str = "") -> Optional[Breakdown]:
    """The cart's price breakdown for one passenger, or None if it isn't there."""
    airfare = _AIRFARE.search(page or "")
    if not airfare:
        return None
    codes: dict = {}
    for _name, code, amount, _cur in _CODE_ROW.findall(page):
        codes.setdefault(code, _number(amount))        # desktop table first; skip repeats
    total_tax = _TOTAL_TAX.search(page)
    total = _GRAND_TOTAL.search(page)
    return Breakdown(fare_basis=fare_basis, currency=airfare.group(2),
                     airfare=_number(airfare.group(1)),
                     total_tax=_number(total_tax.group(1)) if total_tax else None,
                     codes=codes, total=_number(total.group(1)) if total else None)
