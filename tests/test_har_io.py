"""A HAR the browser didn't finish saving still gives up its complete requests.

Field report (v0.2.34): a 65.6 MB firsttrip.com.har ended mid-string ("Unterminated
string ... char 65282447"), so the whole file was thrown away and FirstTrip B2C
went missing from the report.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from discount_engine import grid
from modules import firsttrip, har_io

SEARCH_URL = "https://b2c-api.firsttrip.com/flight/api/v1/Search/Air"
OFFER = {"id": "o1", "validatingCarrier": "BS"}
STREAM = "data: " + json.dumps(
    {"data": {"airSearchResponseWithFilters": {"airSearchResponses": [OFFER]}}}) + "\n\n"


def _entry(url: str, text: str = "") -> dict:
    return {"request": {"url": url}, "response": {"content": {"text": text}}}


def _full_har(entries: list[dict]) -> str:
    return json.dumps({"log": {"version": "1.2", "pages": [{"title": "x"}], "entries": entries}},
                      indent=2)


def _write(tmp_path: Path, text: str, name: str = "firsttrip.com.har") -> str:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return str(path)


@pytest.fixture(autouse=True)
def _clean_salvage_record():
    har_io.reset_salvaged()
    yield
    har_io.reset_salvaged()


def test_a_whole_har_loads_as_is(tmp_path):
    text = _full_har([_entry("https://a/1"), _entry("https://a/2")])
    har = har_io.load_har(_write(tmp_path, text))
    assert har == json.loads(text)
    assert har_io.salvaged_files() == {}


def test_a_cut_off_har_keeps_every_complete_request(tmp_path):
    text = _full_har([_entry("https://a/1"), _entry("https://a/2"), _entry("https://a/3", "x" * 500)])
    cut = text[: text.index("x" * 500) + 100]           # the save stopped inside request 3
    path = _write(tmp_path, cut)
    har = har_io.load_har(path)
    assert [e["request"]["url"] for e in har["log"]["entries"]] == ["https://a/1", "https://a/2"]
    assert har_io.salvaged_files() == {path: (2, True)}


def test_a_har_damaged_mid_file_keeps_the_requests_before_the_damage(tmp_path):
    text = _full_har([_entry("https://a/1"), _entry("https://a/2")])
    second = text.index('"https://a/2"')
    damaged = text[:second] + "@@@" + text[second:]
    path = _write(tmp_path, damaged)
    assert len(har_io.load_har(path)["log"]["entries"]) == 1
    assert har_io.salvaged_files() == {path: (1, False)}


def test_a_har_cut_off_before_any_complete_request_says_so_plainly(tmp_path):
    with pytest.raises(har_io.HarDamagedError, match="cut off — the browser didn't finish"):
        har_io.load_har(_write(tmp_path, '{"log": {"entries": [{"request": {"url": "htt'))


def test_flights_are_read_from_a_cut_off_firsttrip_har(tmp_path, monkeypatch):
    monkeypatch.setattr(firsttrip, "_b2c_rows_from_offers", lambda offers: list(offers))
    text = _full_har([_entry(SEARCH_URL, STREAM), _entry("https://b2c-api.firsttrip.com/x", "y" * 400)])
    path = _write(tmp_path, text[: text.index("y" * 400) + 50])
    assert firsttrip.parse_b2c_har(path) == [OFFER]


def test_the_report_names_cut_off_and_unreadable_hars(tmp_path):
    whole = _full_har([_entry("https://b2c-api.firsttrip.com/api/v1/Payment/Gateway"),
                       _entry("https://b2c-api.firsttrip.com/x", "z" * 400)])
    partial = _write(tmp_path, whole[: whole.index("z" * 400) + 50], "firsttrip_b2c.har")
    hopeless = _write(tmp_path, '{"log": {"entries": [{"req', "bdfare.har")
    report = grid.build_report(None, [], firsttrip_b2c_hars=[partial], bdfare_hars=[hopeless],
                               use_true_base=False)
    [salvaged] = report["har_salvaged"]
    assert salvaged.startswith("firsttrip_b2c.har is cut off") and "1 complete request" in salvaged
    assert report["har_unreadable"] == [
        "bdfare.har: the file is cut off — the browser didn't finish saving it. "
        "Save the HAR again and wait until the save is complete"]
