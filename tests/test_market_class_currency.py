"""Fares by Class in USD and local currency: airline tables side by side as on
Fares by Class (tax codes under each), every figure BDT / a rate the user can
type (or a rates file fills), and a Yes/No tick per airline; the tables close
up around the airlines on "No".

From Bangladesh: USD. To Bangladesh: the origin's currency (JHB, PEN -> MYR).
"""
import re
import sys
from pathlib import Path

import pytest
from openpyxl import Workbook, load_workbook

sys.path.insert(0, str(Path(__file__).parent.parent))

from market_engine import class_currency as CC  # noqa: E402
from market_engine.render_class_currency import (  # noqa: E402
    CURRENCY_SHEET,
    DATA_SHEET,
    FIGURES,
    write_class_currency_sheet,
)
from market_engine.render_taxes import write_fares_by_class  # noqa: E402
from market_engine.taxes import ClassLine, ClassTable  # noqa: E402

COUNTRIES = {"DAC": "BD", "CXB": "BD", "JHB": "MY", "PEN": "MY", "KUL": "MY"}
CURRENCIES = {"BD": "BDT", "MY": "MYR"}


def _line(rbd, gross, base, yq, tax, cabin="Economy", rt=None):
    rt = rt or (None, None, None, None)
    return ClassLine(rbd=rbd, cabin=cabin, fares=1, gross=gross, base=base,
                     surcharge=yq, tax=tax, rt_gross=rt[0], rt_base=rt[1],
                     rt_surcharge=rt[2], rt_tax=rt[3], rt_fares=1 if rt[0] else 0)


def _table(origin, dest, airline, lines, via="KUL", codes=(), total=None, fares=None):
    total = total or (None, None)
    return ClassTable(origin=origin, destination=dest, airline=airline, via=via,
                      operated_by="", lines=tuple(lines), codes=tuple(codes),
                      fares=fares or len(lines), sources=("FirstTrip",),
                      total_low=total[0], total_high=total[1])


MH_CODES = (("YQ", 4998.0, 4998.0, 4), ("BD", 500.0, 500.0, 4),
            ("UT", 4000.0, 6000.0, 2))


def _class_tables():
    return [
        _table("DAC", "JHB", "MH", [
            _line("C", 150000.0, 120000.0, 6000.0, 24000.0, cabin="Business",
                  rt=(280000.0, 230000.0, 12000.0, 38000.0)),
            _line("Y", 50269.0, 35111.0, 4998.0, 10160.0,
                  rt=(91468.0, 68223.0, 9996.0, 13249.0)),
        ], codes=MH_CODES, total=(9498.0, 11498.0), fares=4),
        _table("JHB", "DAC", "MH", [_line("Y", 45000.0, 30000.0, 5000.0, 10000.0)]),
    ]


def _tables():
    return CC.tables_from_class_tables(_class_tables(), COUNTRIES, CURRENCIES)


def _od_table():
    return CC.tables_from_class_tables(
        [_table("DAC", "JHB", "OD", [_line("Y", 50000.0, 35000.0, 5000.0, 10000.0)])],
        COUNTRIES, CURRENCIES)


# ── currency per route ──────────────────────────────────────────────────────


@pytest.mark.parametrize("origin,dest,expected", [
    ("DAC", "JHB", "USD"),        # leaving Bangladesh
    ("JHB", "DAC", "MYR"),        # into Bangladesh: the origin's currency
    ("PEN", "DAC", "MYR"),
    ("DAC", "CXB", "BDT"),        # domestic stays in taka
    ("XYZ", "DAC", None),         # airport not in config: said, not guessed
])
def test_currency_for_route(origin, dest, expected):
    assert CC.currency_for(origin, dest, COUNTRIES, CURRENCIES) == expected


def test_tables_carry_route_routing_figures_and_tax_codes():
    first, back = _tables()

    assert (first.route, first.airline, first.routing, first.currency) == (
        "DAC-JHB", "MH", "via KUL", "USD")
    c = first.lines[0]
    assert (c.rbd, c.cabin) == ("C", "Business")
    assert c.ow == (120000.0, 6000.0, 126000.0, 24000.0, 150000.0)
    assert c.rt == (230000.0, 12000.0, 242000.0, 38000.0, 280000.0)
    assert [(x.code, x.low, x.high, x.note) for x in first.codes] == [
        ("YQ", 4998.0, 4998.0, ""), ("BD", 500.0, 500.0, ""),
        ("UT", 4000.0, 6000.0, "2 of 4")]
    assert first.total == (9498.0, 11498.0) and first.tax_block
    assert back.currency == "MYR" and back.lines[0].rt == (None,) * 5
    assert not back.tax_block                   # no codes, no total: no block


# ── sheet ───────────────────────────────────────────────────────────────────


def _book(tables, rates=None, selected=()):
    wb = Workbook()
    ws = wb.active
    ws.title = CURRENCY_SHEET
    write_class_currency_sheet(ws, tables, "Fares by class — 07 Dec 2026 10:00",
                               rates=rates, selected_airlines=selected)
    return wb


class _Shown:
    """What Excel shows on the sheet for a set of airlines on "No": follows the
    tick -> running count -> MATCH -> INDEX formulas the sheet is made of. An
    amount comes back as its hidden-sheet formula (BDT / rate)."""

    _REF = re.compile(r"'([^']+)'!\$([A-Z]+)\$(\d+)")
    _SLOT = re.compile(r"^=IF\(('[^']+'!\$[A-Z]+\$\d+)=0,\"\",IF\(INDEX\([^,]+,(\d+)\+"
                       r"\(\1-1\)\*(\d+)\+(\d+),(\d+)\)")

    def __init__(self, wb, no=()):
        self.wb, self.no = wb, set(no)
        self.ws, self.data = wb[CURRENCY_SHEET], wb[DATA_SHEET]

    def _cell(self, ref):
        sheet, col, row = self._REF.match(ref).groups()
        return self.wb[sheet][f"{col}{row}"]

    def _tick(self, ref):
        cell = self._cell(ref)
        airline = self.ws.cell(cell.row - 1, cell.column).value
        return "No" if airline in self.no else cell.value

    def _count(self, cell):
        tick, prev = re.match(r"^=IF\(('[^']+'!\$[A-Z]+\$\d+)=\"Yes\",1,0\)(?:\+(\w+))?$",
                              cell.value).groups()
        here = 1 if self._tick(tick) == "Yes" else 0
        return here + (self._count(self.data[prev]) if prev else 0)

    def _slot(self, ref):
        k, col, first, last = re.match(
            r"^=IFERROR\(MATCH\((\d+),\$([A-Z]+)\$(\d+):\$[A-Z]+\$(\d+),0\),0\)$",
            self._cell(ref).value).groups()
        counts = [self._count(self.data[f"{col}{r}"]) for r in range(int(first), int(last) + 1)]
        return counts.index(int(k)) + 1 if int(k) in counts else 0

    def __call__(self, r, c):
        value = self.ws.cell(r, c).value
        m = self._SLOT.match(value) if isinstance(value, str) else None
        if not m:
            return value
        slot_ref, first, height, dr, dc = m.groups()
        slot = self._slot(slot_ref)
        if not slot:
            return None
        return self.data.cell(int(first) + (slot - 1) * int(height) + int(dr), int(dc)).value

    def find(self, value):
        for r in range(1, self.ws.max_row + 1):
            for c in range(1, self.ws.max_column + 1):
                if self(r, c) == value:
                    return r, c
        raise AssertionError(f"{value!r} not shown")

    def all(self):
        return {self(r, c) for r in range(1, self.ws.max_row + 1)
                for c in range(1, self.ws.max_column + 1)}


def _rate_rows(ws):
    top = next(r for r in range(1, 20) if ws.cell(r, 1).value == "Currency")
    out = {}
    for r in range(top + 1, top + 10):
        if ws.cell(r, 1).value is None:
            break
        out[ws.cell(r, 1).value] = (r, ws.cell(r, 2).value)
    return out


def _tick(ws, airline):
    r, c = next((r, c) for r in range(1, 20) for c in range(1, 30)
                if ws.cell(r, c).value == "Show")
    col = next(x for x in range(c + 1, ws.max_column + 1)
               if ws.cell(r - 1, x).value == airline)
    return ws.cell(r, col)


def test_rate_cells_list_each_currency_and_take_prefilled_rates():
    ws = _book(_tables(), rates={"USD": 124.95, "MYR": 29.981646, "EUR": 135.0})[
        CURRENCY_SHEET]

    rates = {cur: value for cur, (_r, value) in _rate_rows(ws).items()}
    assert rates == {"USD": 124.95, "MYR": 29.981646}     # only those the tables use


def test_tables_sit_side_by_side_like_fares_by_class():
    shown = _Shown(_book(_tables() + _od_table()))

    r, c = shown.find("MH / DAC-JHB")
    width = 1 + len(FIGURES) * 2                    # RBD + OW and RT figures
    assert shown(r, c + width) == "OD / DAC-JHB"     # touching, no blank column
    assert shown(r + 1, c) == "via KUL  ·  in USD"
    assert [shown(r + 2, c + 1), shown(r + 2, c + 1 + len(FIGURES))] == ["OW", "RT"]
    assert [shown(r + 3, c + i) for i in range(6)] == ["RBD"] + list(FIGURES)
    # upper cabin, a blank line (one space, so the Rows filter keeps it), economy
    assert [shown(r + 4 + i, c) for i in range(3)] == ["C", " ", "Y"]
    assert shown.wb[DATA_SHEET].sheet_state == "hidden"


def test_amounts_are_bdt_over_their_currencys_rate():
    shown = _Shown(_book(_tables()))

    usd = f"'{CURRENCY_SHEET}'!$B${_rate_rows(shown.ws)['USD'][0]}"
    r, c = shown.find("MH / DAC-JHB")
    assert shown(r + 6, c + FIGURES.index("Gross") + 1) == (
        f'=IFERROR(ROUND(50269/{usd},0),"")')                     # the Y line
    gross = shown.ws.cell(r + 6, c + FIGURES.index("Gross") + 1)
    assert gross.number_format == "#,##0"
    rate = shown.ws.cell(_rate_rows(shown.ws)["USD"][0], 2)
    assert rate.value is None and rate.fill.fgColor.rgb.endswith("FFFF00")

    myr = f"'{CURRENCY_SHEET}'!$B${_rate_rows(shown.ws)['MYR'][0]}"
    r, c = shown.find("MH / JHB-DAC")
    assert shown(r + 1, c) == "via KUL  ·  in MYR"
    assert shown(r + 4, c + 5) == f'=IFERROR(ROUND(45000/{myr},0),"")'
    assert shown(r + 4, c + 5 + len(FIGURES)) is None             # no round trip


def test_tax_codes_sit_under_each_table_in_its_currency():
    shown = _Shown(_book(_tables()))

    usd = f"'{CURRENCY_SHEET}'!$B${_rate_rows(shown.ws)['USD'][0]}"
    r, c = shown.find("Taxes (USD)")
    assert [shown(r + i, c) for i in range(1, 5)] == ["YQ", "BD", "UT", "Total"]
    assert shown(r + 2, c + 1) == f'=IFERROR(ROUND(500/{usd},0),"")'
    assert shown(r + 3, c + 1) == (                                # a spread: "low-high"
        f'=IFERROR(TEXT(ROUND(4000/{usd},0),"#,##0")&"-"&'
        f'TEXT(ROUND(6000/{usd},0),"#,##0"),"")')
    assert shown(r + 3, c + 3) == "2 of 4"      # the amount spans 2 columns


def test_tables_close_up_when_an_airline_is_set_to_no():
    wb = _book(_tables() + _od_table())

    shown = _Shown(wb, no={"MH"})

    r, c = shown.find("OD / DAC-JHB")
    assert c == 1                                   # OD moved into MH's place
    width = 1 + len(FIGURES) * 2
    assert shown(r, c + width + 1) is None          # the position after it is empty
    assert not {"MH / DAC-JHB", "MH / JHB-DAC"} & shown.all()
    assert _Shown(wb, no={"MH", "OD"}).all() & {"OD / DAC-JHB", "RBD"} == set()


def _rows_col(ws):
    return next(c for c in range(1, ws.max_column + 1)
                if any(ws.cell(r, c).value == "Rows" for r in range(1, 20)))


def test_empty_rows_are_filtered_out_and_come_back_with_their_tables():
    short = [_table("DAC", "JHB", a, [_line("Y", 50000.0, 35000.0, 5000.0, 10000.0)])
             for a in ("OD", "EK", "QR")]
    tables = CC.tables_from_class_tables(_class_tables()[:1] + short, COUNTRIES, CURRENCIES)

    ws = _book(tables)[CURRENCY_SHEET]

    col = _rows_col(ws)
    (flt,) = ws.auto_filter.filterColumn
    assert ws.auto_filter.ref.startswith(ws.cell(1, col).column_letter)
    assert flt.filters.filter == ["show"]
    shown = _Shown(ws.parent)
    top, _c = shown.find("MH / DAC-JHB")
    assert shown.find("QR / DAC-JHB")[0] == top          # same row as MH
    # every row of the route shows while anything sits on it (here MH's taxes,
    # under QR's single class line), so none starts hidden
    rows_formula = ws.cell(top + 5, col).value
    assert rows_formula.startswith("=IF(SUMPRODUCT(--(LEN($A")
    assert f"{top + 5})>0" in rows_formula
    assert not any(ws.row_dimensions[top + dr].hidden for dr in range(0, 11))


def test_a_routes_tables_never_wrap_onto_a_second_row():
    many = [_table("DAC", "JHB", a, [_line("Y", 50000.0, 35000.0, 5000.0, 10000.0)])
            for a in ("OD", "EK", "QR", "SQ", "TG", "UL", "WY")]
    tables = CC.tables_from_class_tables(_class_tables()[:1] + many, COUNTRIES, CURRENCIES)
    shown = _Shown(_book(tables))
    rows_ = {shown.find(f"{a} / DAC-JHB")[0] for a in ("MH", "OD", "EK", "QR", "SQ", "TG",
                                                         "UL", "WY")}
    assert len(rows_) == 1                                # eight tables, one row


def test_tick_list_has_a_yes_no_dropdown_per_airline():
    ws = _book(_tables() + _od_table())[CURRENCY_SHEET]

    ticks = {a: _tick(ws, a) for a in ("MH", "OD")}
    assert {a: t.value for a, t in ticks.items()} == {"MH": "Yes", "OD": "Yes"}
    (dv,) = ws.data_validations.dataValidation
    assert dv.formula1 == '"Yes,No"'
    assert all(t.coordinate in dv.sqref for t in ticks.values())
    assert ws.conditional_formatting                 # an empty position loses its fills


def test_only_the_airlines_picked_in_the_app_get_tables():
    shown = _Shown(_book(_tables() + _od_table(), selected=("OD",)))

    values = shown.all()
    assert "OD / DAC-JHB" in values
    assert not {"MH / DAC-JHB", "MH / JHB-DAC"} & values
    assert "Airlines: OD (of MH, OD in this run)" in values


def test_unknown_currency_is_flagged_not_converted():
    tables = CC.tables_from_class_tables(
        [_table("XYZ", "DAC", "MH", [_line("Y", 1.0, 1.0, 0.0, 0.0)])],
        COUNTRIES, CURRENCIES)

    shown = _Shown(_book(tables))

    r, c = shown.find("MH / XYZ-DAC")
    sub = shown(r + 1, c)
    assert "XYZ" in sub and "not known" in sub
    assert all(shown(r + 3, c + i) is None for i in range(1, 6))


# ── reading an exported workbook ───────────────────────────────────────────


def _exported():
    wb = Workbook()
    wb.active.title = "Fares by Class"
    write_fares_by_class(wb.active, _class_tables(), "Fares by class — 07 Dec 2026 10:00",
                         stay=4)
    return wb


def test_tables_read_back_from_an_exported_fares_by_class_sheet():
    tables, stamp = CC.tables_from_workbook(_exported(), COUNTRIES, CURRENCIES)

    expected = _tables()
    assert stamp == "07 Dec 2026 10:00"

    def key(t):
        return (t.route, t.airline, t.routing, t.currency,
                [(x.rbd, x.ow, x.rt) for x in t.lines],
                [(x.code, x.low, x.high, x.note) for x in t.codes], t.total, t.tax_block)

    assert [key(t) for t in tables] == [key(t) for t in expected]
    assert [x.cabin for x in tables[0].lines] == ["Upper", "Economy"]


def test_tables_from_workbook_without_the_class_sheet_is_empty():
    assert CC.tables_from_workbook(Workbook(), COUNTRIES, CURRENCIES) == ([], "")


def test_add_sheet_writes_a_copy_and_keeps_the_original(tmp_path):
    src = tmp_path / "JHB, PEN.xlsx"
    wb = _exported()
    wb.create_sheet("Fares", 0)
    wb.save(src)

    out = CC.add_sheet_to_workbook(src, rates={"USD": 124.95, "MYR": 30.0},
                                   countries=COUNTRIES, currencies=CURRENCIES)

    assert out == tmp_path / "JHB, PEN - USD & local.xlsx"
    assert load_workbook(out).sheetnames == ["Fares", "Fares by Class", CURRENCY_SHEET,
                                             DATA_SHEET]
    assert CURRENCY_SHEET not in load_workbook(src).sheetnames


# ── rates file (Travelport Auto's currency report) ─────────────────────────


def test_read_rates_file_takes_bdt_per_unit_and_ignores_dates(tmp_path):
    wb = Workbook()
    ws = wb.active
    ws.append(["Current Date"])
    ws.append(["07-Dec-26"])
    ws.append(["Currency", "Exchange Rate To BDT"])
    ws.append(["1 USD", "124.95  (05-DEC-26)"])
    ws.append(["1 MYR", 29.981646])
    ws.append(["1 XXX", "n/a"])
    path = tmp_path / "currency_rates.xlsx"
    wb.save(path)

    assert CC.read_rates_file(path) == {"USD": 124.95, "MYR": 29.981646}


# ── export plumbing ─────────────────────────────────────────────────────────


def test_export_puts_only_the_picked_airlines_on_the_usd_local_sheet(tmp_path):
    from datetime import date, datetime

    from market_engine.collect import CollectResult
    from market_engine.fares import build_fares
    from market_engine.render import write_workbook
    from market_engine.rows import FlightRow

    def row(airline):
        day = date(2027, 1, 5)
        return FlightRow(source="FirstTrip", airline=airline, flight_number="100",
                         origin="DAC", destination="JHB", departure_date=day,
                         departure_time="07:10", arrival_time="15:00", arrival_date=day,
                         stops=1, via="KUL", aircraft="", operated_by="", cabin="Economy",
                         gross_bdt=50000.0, base_bdt=35000.0, base_is_real=True,
                         seats=None, fetched_at=datetime(2026, 12, 7, 10, 0),
                         taxes=(("BD", 500), ("YR", 4998)), tax_total=15000.0, rbd="Y")

    rows = [row("MH"), row("OD")]
    table = build_fares(CollectResult(rows=rows))
    out = write_workbook(tmp_path / "m.xlsx", table=table, best_by_route={},
                         rows=list(table.rows), class_airlines=["OD"])

    values = _Shown(load_workbook(out)).all()
    assert "OD / DAC-JHB" in values and "MH / DAC-JHB" not in values
    fares = {c.value for row_ in load_workbook(out)["Fares by Class"].iter_rows()
             for c in row_}
    assert {"OD / DAC-JHB", "MH / DAC-JHB"} <= fares        # other sheets keep all


def test_airline_codes_from_the_page_are_cleaned():
    from desktop.market_api import _airline_codes

    assert _airline_codes(["mh", " OD", "MH", "", "TOOLONG", "<b>"]) == ["MH", "OD"]
    assert _airline_codes(None) == []


# ── rates: pre-filled from the market, or a prompt where one is missing ────────
# Field report (2026-12-22): KTM-KUL in NPR showed no amounts at all, because the
# rate cells were left empty and nothing said that was why.


def _note(ws):
    top = next(r for r in range(1, 20) if ws.cell(r, 1).value == "Currency")
    return str(ws.cell(top - 1, 1).value or "")


def _sheet(rates, rates_note=""):
    wb = Workbook()
    ws = wb.active
    ws.title = CURRENCY_SHEET
    write_class_currency_sheet(ws, _tables(), "t", rates=rates, rates_note=rates_note)
    return ws


def test_prefilled_rates_say_where_they_came_from():
    ws = _sheet({"USD": 124.95, "MYR": 29.98}, "the market rate of 22 Dec 2026")
    assert _note(ws).startswith("Rates filled in with the market rate of 22 Dec 2026")


def test_a_missing_rate_is_named_above_the_rates_and_beside_its_cell():
    ws = _sheet({"USD": 124.95}, "the market rate of 22 Dec 2026")
    note = _note(ws)
    assert note.startswith("Type BDT for 1 MYR in the yellow cell(s)")
    assert "the others use the market rate of 22 Dec 2026" in note
    rows = _rate_rows(ws)
    myr_row = rows["MYR"][0]
    assert ws.cell(myr_row, 3).value == f'=IF(B{myr_row}="","\u2190 type rate","")'


def test_no_rates_at_all_asks_for_every_one():
    ws = _book(_tables())[CURRENCY_SHEET]
    assert _note(ws).startswith("Type BDT for 1 USD, MYR in the yellow cell(s)")
    assert "the others" not in _note(ws)


def test_export_fills_the_rates_it_is_given(tmp_path):
    from datetime import date, datetime

    from market_engine.collect import CollectResult
    from market_engine.fares import build_fares
    from market_engine.render import write_workbook
    from market_engine.rows import FlightRow

    day = date(2027, 1, 5)
    row = FlightRow(source="FirstTrip", airline="OD", flight_number="100",
                    origin="DAC", destination="JHB", departure_date=day,
                    departure_time="07:10", arrival_time="15:00", arrival_date=day,
                    stops=1, via="KUL", aircraft="", operated_by="", cabin="Economy",
                    gross_bdt=50000.0, base_bdt=35000.0, base_is_real=True,
                    seats=None, fetched_at=datetime(2026, 12, 7, 10, 0),
                    taxes=(("BD", 500), ("YR", 4998)), tax_total=15000.0, rbd="Y")
    table = build_fares(CollectResult(rows=[row]))
    out = write_workbook(tmp_path / "m.xlsx", table=table, best_by_route={},
                         rows=list(table.rows), fx_rates={"USD": 122.5},
                         fx_note="the market rate of 22 Dec 2026")
    ws = load_workbook(out)[CURRENCY_SHEET]
    assert {c: v for c, (_r, v) in _rate_rows(ws).items()} == {"USD": 122.5}
    assert "22 Dec 2026" in _note(ws)


def test_market_rates_never_uses_the_old_built_in_fallbacks(monkeypatch):
    from modules import fx

    monkeypatch.setattr(fx, "_load_disk", lambda: None)
    monkeypatch.setattr(fx, "_fetch_live", lambda timeout=20: None)
    assert fx.market_rates() == ({}, None)          # offline: ask, don't guess

    monkeypatch.setattr(fx, "_fetch_live", lambda timeout=20: {"BDT": 1.0, "NPR": 0.912345})
    monkeypatch.setattr(fx, "CACHE_PATH", Path(__import__("tempfile").mkdtemp()) / "fx.json")
    rates, day = fx.market_rates()
    assert rates["NPR"] == 0.9123 and day == fx._today()
