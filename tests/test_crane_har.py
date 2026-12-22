"""The Nepal Airlines (Crane) HAR reader: results + cart pages -> Fare-tab rows,
converted to BDT. Built on small copies of Crane's markup (real pages carry a
session, so they aren't committed)."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from modules import crane_har  # noqa: E402
from market_engine.rows import from_connector  # noqa: E402
from market_engine import taxes as T  # noqa: E402
from tests.test_crane_ibe import BASKET, RESULTS, SELECT, _fare, _leg  # noqa: E402

# a round trip is ONE journey carrying both legs, then its fare
RT_RESULTS = ('<div class="scheduled-flights js-scheduled-flights-container">'
              '<div class="js-journey" data-journeyType="BOUND">'
              + _leg("RA-415", "22:20", "KTM", "12 Jan 2027", "05:10", "KUL", "13 Jan 2027")
              + _leg("RA-417", "10:00", "KUL", "12 Jan 2027", "16:50", "KTM", "12 Jan 2027")
              + _fare("rt-eco", "ECONOMY", "88,686.00", "NPR", best=True)
              + "</div></div>")


def _entry(path: str, body: str, query: str = "") -> dict:
    return {"request": {"url": f"https://book-nac.crane.aero{path}{query}"},
            "response": {"content": {"text": body}}}


def _har(tmp_path: Path, entries: list, name: str = "nepal.har") -> str:
    path = tmp_path / name
    path.write_text(json.dumps({"log": {"entries": entries}}), encoding="utf-8")
    return str(path)


@pytest.fixture
def rates(monkeypatch):
    # a fixed rate, so the test never touches the network and the maths is checkable
    monkeypatch.setattr(crane_har.fx, "market_rates", lambda timeout=8: ({"NPR": 0.80}, "2026-12-22"))


def test_results_become_one_row_per_cabin_converted_to_bdt(tmp_path, rates):
    har = _har(tmp_path, [_entry("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY")])
    rows = crane_har.parse_har(har)
    eco = next(r for r in rows if r["cabin_class"] == "Economy" and r["flight_number"] == "415")
    assert eco["airline"] == "RA" and eco["origin"] == "KTM" and eco["destination"] == "KUL"
    assert eco["gross_total_bdt"] == round(55422 * 0.80)      # NPR -> BDT
    assert eco["departure"] == "2027-01-12T22:20:00" and eco["trip_type"] == "OW"
    business = next(r for r in rows if r["cabin_class"] == "Business")
    assert business["seat_available"] == 2 and "base_fare_bdt" not in business  # no cart -> gross only


def test_a_cart_page_adds_base_class_and_each_tax(tmp_path, rates):
    # the cart's total (55,422) matches the Economy fare, so it attaches to it
    har = _har(tmp_path, [
        _entry("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY"),
        _entry("/ibe/availability/selectFlight", SELECT),
        _entry("/ibe/availability/basket", BASKET)])
    eco = next(r for r in crane_har.parse_har(har)
               if r["cabin_class"] == "Economy" and r["gross_total_bdt"] == round(55422 * 0.80))
    assert eco["rbd"] == "M"                                  # fare basis MOWKULR
    assert eco["base_fare_bdt"] == round(38775 * 0.80)
    assert dict(eco["taxes_breakdown"]) == {"T6": round(6377 * 0.80), "NP": round(2655 * 0.80),
                                            "NQ": round(1000 * 0.80), "YR": round(6615 * 0.80)}
    # Gross = Base + Tax, and the itemised codes add up to the tax total
    assert eco["base_fare_bdt"] + eco["tax_total"] == eco["gross_total_bdt"]
    assert eco["tax_total"] == sum(a for _c, a in eco["taxes_breakdown"])


def test_the_row_reconciles_through_the_tax_engine(tmp_path, rates):
    har = _har(tmp_path, [
        _entry("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY"),
        _entry("/ibe/availability/selectFlight", SELECT),
        _entry("/ibe/availability/basket", BASKET)])
    rows = [from_connector(r, source="Nepal Airlines (HAR)", cabin="Economy") for r in crane_har.parse_har(har)]
    eco = next(r for r in rows if r and r.base_is_real)
    read = T.read(eco)
    assert read.status == T.ITEMISED                          # codes add up, not "CHECK"
    assert T.surcharge(read) == round(6615 * 0.80)            # YR broken out of the codes
    assert round(eco.base_bdt + T.tax_of(eco)) == round(eco.gross_bdt)


def test_round_trip_create_carries_the_return(tmp_path, rates):
    har = _har(tmp_path, [_entry("/ibe/availability/create", RT_RESULTS, "?tripType=ROUND_TRIP")])
    rt = next(r for r in crane_har.parse_har(har) if r["trip_type"] == "RT")
    assert rt["return_flight_number"] == "417" and rt["return_airline"] == "RA"
    assert rt["return_departure"] == "2027-01-12T10:00:00"


def test_a_currency_with_no_rate_is_skipped_not_shown_wrong(tmp_path, monkeypatch):
    monkeypatch.setattr(crane_har.fx, "market_rates", lambda timeout=8: ({"USD": 122.0}, "2026-12-22"))
    har = _har(tmp_path, [_entry("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY")])
    assert crane_har.parse_har(har) == []                     # NPR had no rate -> no rows


def test_capture_links_tool_lists_a_link_per_route_and_date(capsys):
    from tools import nepal_capture_links

    assert nepal_capture_links.main(["KTM-KUL,KUL-KTM", "2027-01-12..2027-01-13"]) == 0
    out = capsys.readouterr().out
    assert out.count("book-nac.crane.aero/ibe/availability?") == 4    # 2 routes x 2 days
    assert "depPort=KTM" in out and "depPort=KUL" in out
