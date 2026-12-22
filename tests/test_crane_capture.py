"""The Nepal Airlines capture path: a *.crane.json saved by the bookmarklet is
read through the very same parsers as a HAR, and the Fare-tab collector picks it
up from the capture folder. Built on the same small markup copies as the HAR
test, so the two paths are proven to agree."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from market_engine import har as H  # noqa: E402
from modules import crane_har  # noqa: E402
from tests.test_crane_har import RT_RESULTS  # noqa: E402
from tests.test_crane_ibe import BASKET, RESULTS, SELECT  # noqa: E402

HOST = "https://book-nac.crane.aero"


def _page(path: str, html: str, query: str = "") -> dict:
    return {"url": f"{HOST}{path}{query}", "html": html}


def _capture(tmp_path: Path, pages: list, name: str = "nepal-2027.crane.json") -> str:
    path = tmp_path / name
    path.write_text(json.dumps({"source": "crane-bookmarklet", "version": 1, "pages": pages}),
                    encoding="utf-8")
    return str(path)


@pytest.fixture
def rates(monkeypatch):
    # a fixed rate: no network, and the arithmetic is checkable
    monkeypatch.setattr(crane_har.fx, "market_rates",
                        lambda timeout=8: ({"NPR": 0.80}, "2026-12-22"))


def test_capture_results_become_rows_converted_to_bdt(tmp_path, rates):
    cap = _capture(tmp_path, [_page("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY")])
    rows = crane_har.parse_capture(cap)
    eco = next(r for r in rows if r["cabin_class"] == "Economy" and r["flight_number"] == "415")
    assert eco["airline"] == "RA" and eco["origin"] == "KTM" and eco["destination"] == "KUL"
    assert eco["gross_total_bdt"] == round(55422 * 0.80)
    assert eco["departure"] == "2027-01-12T22:20:00" and eco["trip_type"] == "OW"


def test_a_cart_page_in_the_capture_adds_the_tax_breakdown(tmp_path, rates):
    cap = _capture(tmp_path, [
        _page("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY"),
        _page("/ibe/availability/selectFlight", SELECT),
        _page("/ibe/availability/basket", BASKET)])
    eco = next(r for r in crane_har.parse_capture(cap)
               if r["cabin_class"] == "Economy" and r["gross_total_bdt"] == round(55422 * 0.80))
    assert eco["rbd"] == "M"
    assert eco["base_fare_bdt"] == round(38775 * 0.80)
    assert dict(eco["taxes_breakdown"]) == {"T6": round(6377 * 0.80), "NP": round(2655 * 0.80),
                                            "NQ": round(1000 * 0.80), "YR": round(6615 * 0.80)}
    assert eco["base_fare_bdt"] + eco["tax_total"] == eco["gross_total_bdt"]


def test_capture_and_har_agree_on_the_same_pages(tmp_path, rates):
    # the capture path and the HAR path must produce identical offer rows
    cap = _capture(tmp_path, [
        _page("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY"),
        _page("/ibe/availability/selectFlight", SELECT),
        _page("/ibe/availability/basket", BASKET)])
    from_capture = crane_har.parse_capture(cap)

    har = tmp_path / "nepal.har"
    entries = [
        {"request": {"url": f"{HOST}/ibe/availability/create?tripType=ONE_WAY"},
         "response": {"content": {"text": RESULTS}}},
        {"request": {"url": f"{HOST}/ibe/availability/selectFlight"},
         "response": {"content": {"text": SELECT}}},
        {"request": {"url": f"{HOST}/ibe/availability/basket"},
         "response": {"content": {"text": BASKET}}}]
    har.write_text(json.dumps({"log": {"entries": entries}}), encoding="utf-8")
    from_har = crane_har.parse_har(str(har))

    assert from_capture == from_har and from_capture


def test_round_trip_capture_carries_the_return(tmp_path, rates):
    cap = _capture(tmp_path, [_page("/ibe/availability/create", RT_RESULTS, "?tripType=ROUND_TRIP")])
    rt = next(r for r in crane_har.parse_capture(cap) if r["trip_type"] == "RT")
    assert rt["return_flight_number"] == "417" and rt["return_airline"] == "RA"


def test_collector_reads_a_crane_json_from_the_capture_folder(tmp_path, rates):
    # dropped beside the HARs, a *.crane.json is read as the Crane channel
    _capture(tmp_path, [_page("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY")],
             name="nepal-dec.crane.json")
    rows, notes = H.collect_har_rows(tmp_path, purpose="fare")
    ra = [r for r in rows if r and r.airline == "RA"]
    assert ra, f"no RA rows; notes={notes}"
    assert any(r.origin == "KTM" and r.destination == "KUL" for r in ra)


def test_a_folder_with_only_a_capture_is_not_reported_as_empty(tmp_path, rates):
    _capture(tmp_path, [_page("/ibe/availability/create", RESULTS, "?tripType=ONE_WAY")],
             name="nepal.crane.json")
    _rows, notes = H.collect_har_rows(tmp_path, purpose="fare")
    assert not any("No .har files" in n for n in notes)
