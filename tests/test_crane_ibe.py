"""Crane (Nepal Airlines) page readers and the live test tool, on small copies of
Crane's markup (the real pages carry a session, so they are not committed)."""
from __future__ import annotations

import sys
from datetime import date
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from modules import crane_ibe as C  # noqa: E402

LANDING = '<html><body data-cid="cid-1" data-sid="sid-1"><div id="crane"></div></body></html>'


def _leg(flight, dep_time, dep_port, dep_day, arr_time, arr_port, arr_day):
    return f'''
    <div class="info-row col-12">
      <div class="info-block left-info-block text-left">
        <div class="time-block"><span class="time">{dep_time}</span></div>
        <span class="port">Kathmandu ({dep_port})</span>
        <div class="date-block"><span class="date">{dep_day}</span></div>
      </div>
      <div class="middle-block"><span class="flight-no">{flight}</span>
        <span class="total-stop">Nonstop</span></div>
      <div class="info-block right-info-block text-right">
        <div class="time-block"><span class="time">{arr_time}</span></div>
        <span class="port">Kuala Lumpur ({arr_port})</span>
        <div class="date-block"><span class="date">{arr_day}</span><sup>+1</sup></div>
      </div>
      <div class="interline-info-label-sm"><span class="flight-no">{flight}</span></div>
    </div>'''


def _fare(fare_id, cabin, price, currency, seats=None, best=False):
    price_cls, cur_cls = ("price-best-offer ", " currency-best-offer") if best else ("price ", " currency")
    count = (f'<span><span>Last</span><span> </span><span class="count">{seats}</span></span>'
             if seats else "")
    return f'''
    <div aria-controls="a1" class="fare-item collapsed col-6 js-fare-item-selector"
         data-fare-filter-id="f{fare_id}" data-fare-id="{fare_id}" data-has-package="false">
      <div class="offer-info-block cabin-name-{cabin}">
        <span class="fare-type {cabin}"><span>{cabin}</span></span>
        <div class="price-block cabin-name-{cabin}">
          <span class="{price_cls}">{price}</span>
        </div>
        <span class="{cur_cls}">{currency}</span>
        {count}
      </div>
    </div>'''


RESULTS = ('<div class="scheduled-flights js-scheduled-flights-container">'
           '<div class="js-journey" data-stop-count="1" data-journeyType="OUTBOUND">'
           + _leg("RA-415", "22:20", "KTM", "12 Jan 2027", "05:10", "KUL", "13 Jan 2027")
           + _fare("eco-1", "ECONOMY", "55,422.00", "NPR", best=True)
           + _fare("bus-1", "BUSINESS", "72,718.00", "NPR", seats=2)
           + '</div><div class="js-journey" data-journeyType="OUTBOUND">'
           + _leg("RA-417", "10:00", "KTM", "12 Jan 2027", "16:50", "KUL", "12 Jan 2027")
           + _fare("eco-2", "ECONOMY", "49,000.00", "NPR", best=True)
           + '</div></div><div class="no_flight_div">No flights were found</div>')

BASKET = '''
<tr class="price-detail-bg-0 d-flex base-fare-row"><th class="base-fare-title">Airfare</th>
  <td class="base-fare-price"><span>38,775.00 NPR</span></td></tr>
<tr class="d-flex total-tax-row"><th class="total-tax-title">Total Taxes</th>
  <td class="total-tax-price"><span class="align-right w-auto">10,032.00 NPR</span></td></tr>
<tr class="d-flex tax-item-row"><th scope="row" class="tax-code-detail">Value Added Tax (T6) </th>
  <td class="tax-code-detail-price"><span class="align-right">6,377.00 NPR</span></td></tr>
<tr class="d-flex tax-item-row"><th scope="row" class="tax-code-detail">Nepal - Passenger Service Charge (NP) </th>
  <td class="tax-code-detail-price"><span class="align-right">2,655.00 NPR</span></td></tr>
<tr class="d-flex tax-item-row"><th scope="row" class="tax-code-detail">Nepal - Tourism Service Fee (NQ) </th>
  <td class="tax-code-detail-price"><span class="align-right">1,000.00 NPR</span></td></tr>
<tr class="d-flex total-surcharge-row"><th scope="row" class="total-surcharge-title">Fuel Surcharge (YR)</th>
  <td class="total-surcharge-price">6,615.00 NPR</td></tr>
<!-- the mobile table repeats the codes -->
<tr><th class="tax-code-detail">Value Added Tax (T6) </th><td><span>6,377.00 NPR</span></td></tr>
<tr class="price-detail-bg-0"><td class="full-price-total-text">Grand Total</td>
  <td class="border-0 rounded-right mobile-price-detail-grand-total-price">55,422.00 NPR</td></tr>
'''

SELECT = '<div>Change availability.fare.reference.code? <span>MOWKULR</span></div>'


def test_session_ids_come_from_the_page_body():
    assert C.session_ids(LANDING) == ("sid-1", "cid-1")
    assert C.session_ids("<html><body></body></html>") is None


def test_results_page_gives_each_itinerary_its_legs_and_cabin_fares():
    first, second = C.parse_results(RESULTS)
    assert first.flights == "RA415" and first.stops == "Nonstop"
    (leg,) = first.legs
    assert (leg.origin, leg.destination, leg.departs, leg.arrives, leg.day) == (
        "KTM", "KUL", "22:20", "05:10", "12 Jan 2027")
    assert [(f.cabin, f.price, f.currency, f.seats, f.fare_id) for f in first.fares] == [
        ("ECONOMY", 55422.0, "NPR", None, "eco-1"), ("BUSINESS", 72718.0, "NPR", 2, "bus-1")]
    assert [(f.cabin, f.price) for f in second.fares] == [("ECONOMY", 49000.0)]


def test_a_results_page_with_no_flights_reads_as_none():
    assert C.parse_results('<div class="no_flight_div">No flights were found</div>') == []


def test_basket_gives_the_fare_basis_base_each_tax_and_yr():
    b = C.parse_basket(BASKET, C.parse_fare_basis(SELECT))
    assert (b.fare_basis, b.rbd, b.currency) == ("MOWKULR", "M", "NPR")
    assert (b.airfare, b.total_tax, b.total) == (38775.0, 10032.0, 55422.0)
    assert b.codes == {"T6": 6377.0, "NP": 2655.0, "NQ": 1000.0, "YR": 6615.0}
    assert b.airfare + b.total_tax + b.codes["YR"] == b.total   # the parts add up


def test_urls_carry_the_search_the_site_expects():
    landing = dict(parse_qsl(urlsplit(C.landing_url("KTM", "KUL", date(2027, 1, 12))).query))
    assert landing["departureDate"] == "12.01.2027" and landing["tripType"] == "ONE_WAY"
    assert landing["passengerQuantities[0][passengerType]"] == "ADLT"
    search = dict(parse_qsl(urlsplit(C.search_url("s", "c", "KTM", "KUL",
                                                  date(2027, 1, 12))).query))
    assert (search["_sid"], search["_cid"]) == ("s", "c")
    assert search["flightRequestList[0].date"] == "12 Jan 2027"
    assert search["passengerQuantities[0].quantity"] == "1"


def test_cloudflare_blocks_are_recognised():
    assert C.blocked(200, {}, "<html>results</html>") is None
    assert "challenge" in C.blocked(403, {"cf-mitigated": "challenge"}, "")
    assert "Just a moment" in C.blocked(503, {}, "<title>Just a moment...</title>")
    assert C.blocked(429, {}, "") == "HTTP 429"


# ── the live test tool, with the network replaced by the pages above ──────────


class _Response:
    def __init__(self, text, status=200, headers=None):
        self.text, self.status_code, self.headers = text, status, headers or {}


def _fake_session(monkeypatch, pages):
    import requests

    calls = []

    def get(self, url, headers=None, timeout=None):
        path = urlsplit(url).path
        calls.append(path)
        return pages[path]

    monkeypatch.setattr(requests.Session, "get", get)
    return calls


def _tool():
    import importlib

    tool = importlib.import_module("tools.test_nepal_live")
    tool.PAUSE_SEC = 0
    return tool


def test_tool_reports_flights_and_a_breakdown_when_not_blocked(monkeypatch, capsys):
    calls = _fake_session(monkeypatch, {
        "/ibe/availability": _Response(LANDING),
        "/ibe/availability/create": _Response(RESULTS),
        "/ibe/availability/selectFlight": _Response(SELECT),
        "/ibe/availability/basket": _Response(BASKET)})
    assert _tool().main(["KTM-KUL", "2027-01-12", "--breakdown"]) == 0
    out = capsys.readouterr().out
    assert "VERDICT: WORKS - 2 itinerary(ies)" in out
    assert "Economy 55,422 NPR" in out and "Business 72,718 NPR (last 2)" in out
    assert "fare basis MOWKULR (class M)" in out and "YR 6,615" in out
    assert "sid-1" not in out and "cid-1" not in out        # session ids never printed
    assert calls[-2:] == ["/ibe/availability/selectFlight", "/ibe/availability/basket"]


def test_tool_says_plainly_when_cloudflare_blocks_the_first_page(monkeypatch, capsys):
    _fake_session(monkeypatch, {"/ibe/availability": _Response(
        "<title>Just a moment...</title>", 403, {"cf-mitigated": "challenge"})})
    assert _tool().main([]) == 2
    out = capsys.readouterr().out
    assert "BLOCKED: Cloudflare challenge" in out
    assert "VERDICT: blocked at the first page" in out
