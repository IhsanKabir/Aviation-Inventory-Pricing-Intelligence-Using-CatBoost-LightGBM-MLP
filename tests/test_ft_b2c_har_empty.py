"""A FirstTrip B2C HAR that yields no flights must say why, not vanish from the run.

Field report (v0.2.33): a non-admin user's 65.6 MB firsttrip.com.har was detected as
FirstTrip B2C, gave zero flights, and the run said only "0 OTA(s) with data" with a
NOT NORMALIZED banner about BDFare/AKIJ that the run didn't even have.
"""
from __future__ import annotations

import base64
import json
from pathlib import Path

from discount_engine import grid
from modules import firsttrip

SEARCH_URL = "https://b2c-api.firsttrip.com/flight/api/v1/Search/Air?x=1"
OFFER = {"id": "o1", "validatingCarrier": "BS"}
STREAM = "data: " + json.dumps(
    {"data": {"airSearchResponseWithFilters": {"airSearchResponses": [OFFER]}}}) + "\n\n"


def _har(tmp_path: Path, entries: list[dict], name: str = "firsttrip.com.har") -> str:
    path = tmp_path / name
    path.write_text(json.dumps({"log": {"entries": entries}}), encoding="utf-8")
    return str(path)


def _entry(url: str, text: str = "", encoding: str | None = None) -> dict:
    content: dict = {"text": text, "mimeType": "text/event-stream"}
    if encoding:
        content["encoding"] = encoding
    return {"request": {"url": url}, "response": {"content": content}}


def test_describe_names_a_har_with_no_flight_search(tmp_path):
    har = _har(tmp_path, [
        _entry("https://b2c-api.firsttrip.com/api/v1/Payment/GetActivePaymentGateway"),
    ])
    assert "no FirstTrip flight search" in firsttrip.describe_b2c_har(har)


def test_describe_points_at_a_moved_search_address(tmp_path):
    har = _har(tmp_path, [
        _entry("https://b2c-api.firsttrip.com/flight/api/v2/Search/Air?token=secret"),
    ])
    why = firsttrip.describe_b2c_har(har)
    assert "/flight/api/v2/Search/Air" in why
    assert "secret" not in why          # query strings (tokens) never reach the UI


def test_describe_names_searches_saved_without_results(tmp_path):
    har = _har(tmp_path, [_entry(SEARCH_URL, ""), _entry(SEARCH_URL, "  ")])
    assert "2 flight search(es)" in firsttrip.describe_b2c_har(har)
    assert "without their results" in firsttrip.describe_b2c_har(har)


def test_base64_saved_search_bodies_are_decoded(tmp_path):
    encoded = base64.b64encode(STREAM.encode()).decode()
    entries = firsttrip._load_har_entries(_har(tmp_path, [_entry(SEARCH_URL, encoded, "base64")]))
    [body] = firsttrip._b2c_search_bodies(entries)
    assert firsttrip._b2c_offers_from_stream(body) == [OFFER]


def test_empty_b2c_har_is_reported_as_captured_but_empty(tmp_path, capsys):
    har = _har(tmp_path, [_entry(SEARCH_URL, "")])
    report = grid.build_report(None, [], firsttrip_b2c_hars=[har], use_true_base=True)
    assert report["channel_status"]["Firsttrip-B2C"] == "captured_but_empty"
    [note] = report["ft_b2c_har_notes"]
    assert note.startswith("firsttrip.com.har: ") and "without their results" in note
    out = capsys.readouterr().out
    assert "without their results" in out              # in the Run log too
    assert "NOT normalized" not in out                 # no BDFare/AKIJ in this run


def test_unreadable_b2c_har_is_reported_as_parse_failed(tmp_path):
    bad = tmp_path / "firsttrip_b2c.har"
    bad.write_text('{"log": {"entries": [', encoding="utf-8")   # truncated export
    report = grid.build_report(None, [], firsttrip_b2c_hars=[str(bad)], use_true_base=False)
    assert report["channel_status"]["Firsttrip-B2C"] == "parse_failed"
    assert report["ft_b2c_har_notes"][0].startswith("firsttrip_b2c.har: the file is cut off")
