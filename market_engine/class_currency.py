"""Fares by Class, shown in USD and the local currency (data side).

The OTA sites price everything in BDT. This turns each Fares by Class table
(class lines plus the tax codes under them) into one carrying the currency it
should be shown in:

  * leaving Bangladesh (DAC-JHB):   USD
  * into Bangladesh (JHB-DAC):      the origin's currency (MYR)
  * domestic (DAC-CXB):             BDT, unchanged

The conversion itself is done in Excel (BDT / a rate the user types or a rates
file fills in), see render_class_currency. Tables come either from a run's
ClassTables or, for a workbook exported earlier, from its "Fares by Class" sheet.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from discount_engine.grid import DOMESTIC_AIRPORTS

OUTBOUND_CURRENCY = "USD"
HOME_CURRENCY = "BDT"
CLASS_SHEET = "Fares by Class"
SURCHARGES = ("YQ", "YR")
EMPTY = (None,) * 5

_TITLE = re.compile(r"^(\S+) / ([A-Z]{3})-([A-Z]{3})$")
_RBD = re.compile(r"^[A-Z0-9]{1,2}$")
_RATE_LABEL = re.compile(r"^1\s+([A-Z]{3})$")
_LEADING_NUMBER = re.compile(r"^\s*([0-9][0-9,]*(?:\.[0-9]+)?)")


@dataclass(frozen=True)
class CurrencyLine:
    """One booking class; figures (base, YQ+YR, base with YQ, tax, gross) in BDT."""
    rbd: str
    cabin: str
    ow: tuple = EMPTY
    rt: tuple = EMPTY


@dataclass(frozen=True)
class TaxCode:
    """One tax code under a table, in BDT: a single amount when low == high."""
    code: str
    low: float
    high: float
    note: str = ""                   # "2 of 5": only some of the fares carry it


@dataclass(frozen=True)
class CurrencyTable:
    origin: str
    destination: str
    airline: str
    routing: str
    currency: Optional[str]          # None: the origin's currency is not known
    lines: tuple = ()                # CurrencyLine
    codes: tuple = ()                # TaxCode
    total: Optional[tuple] = None    # (low, high) total tax, BDT
    round_trip_codes: bool = False   # the codes are a round trip's (both flights)
    tax_block: bool = False          # Fares by Class shows a taxes block

    @property
    def route(self) -> str:
        return f"{self.origin}-{self.destination}"

    @property
    def direction(self) -> str:
        if self.origin in DOMESTIC_AIRPORTS and self.destination in DOMESTIC_AIRPORTS:
            return "Domestic"
        if self.origin in DOMESTIC_AIRPORTS:
            return "From Bangladesh"
        if self.destination in DOMESTIC_AIRPORTS:
            return "To Bangladesh"
        return "Other"


# ── config ──────────────────────────────────────────────────────────────────


def _merged_config(name: str) -> dict:
    """The bundled file, overlaid by the operator's editable copy: a new airport
    shipped in an update still resolves when the operator's copy predates it."""
    from market_engine.timetable import _config_dirs

    merged: dict = {}
    for base in reversed(_config_dirs()):     # bundled first, operator's last
        try:
            data = json.loads((base / name).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        merged.update({k: v for k, v in data.items() if not str(k).startswith("_")})
    return merged


def load_airport_countries() -> dict:
    return _merged_config("airport_countries.json")


def load_country_currencies() -> dict:
    return _merged_config("country_currencies.json")


def currency_for(origin: str, destination: str, countries: Optional[dict] = None,
                 currencies: Optional[dict] = None) -> Optional[str]:
    """USD leaving Bangladesh, the origin's currency otherwise, BDT domestic."""
    if origin in DOMESTIC_AIRPORTS and destination in DOMESTIC_AIRPORTS:
        return HOME_CURRENCY
    if origin in DOMESTIC_AIRPORTS:
        return OUTBOUND_CURRENCY
    countries = load_airport_countries() if countries is None else countries
    currencies = load_country_currencies() if currencies is None else currencies
    return currencies.get(countries.get(origin, ""))


# ── tables from a run ───────────────────────────────────────────────────────


def _line(line) -> CurrencyLine:
    return CurrencyLine(
        rbd=line.rbd, cabin=line.cabin,
        ow=(line.base, line.surcharge, line.base_with_yq, line.tax, line.gross),
        rt=(line.rt_base, line.rt_surcharge, line.rt_base_with_yq, line.rt_tax,
            line.rt_gross))


def _codes(t) -> tuple:
    """The table's codes as Fares by Class lists them: YQ/YR first."""
    ordered = ([x for x in t.codes if x[0] in SURCHARGES]
               + [x for x in t.codes if x[0] not in SURCHARGES])
    return tuple(TaxCode(code, lo, hi, f"{cnt} of {t.fares}" if cnt < t.fares else "")
                 for code, lo, hi, cnt in ordered)


def tables_from_class_tables(tables: list, countries: Optional[dict] = None,
                             currencies: Optional[dict] = None) -> list:
    """taxes.by_class()'s tables, in their order, with their currency."""
    from market_engine.render_taxes import _routing

    countries = load_airport_countries() if countries is None else countries
    currencies = load_country_currencies() if currencies is None else currencies
    return [CurrencyTable(
        origin=t.origin, destination=t.destination, airline=t.airline,
        routing=_routing(t),
        currency=currency_for(t.origin, t.destination, countries, currencies),
        lines=tuple(_line(x) for x in t.lines), codes=_codes(t),
        total=(t.total_low, t.total_high) if t.total_high is not None else None,
        round_trip_codes=t.codes_trip != "OW",
        tax_block=bool(t.codes or t.total_high)) for t in tables]


# ── tables from an exported workbook ────────────────────────────────────────


def _str(ws, r: int, c: int) -> str:
    value = ws.cell(r, c).value
    return value.strip() if isinstance(value, str) else ""


def _amounts(value) -> Optional[tuple]:
    """A tax cell back to (low, high): 500 -> (500, 500), "375-6,896" -> both."""
    if isinstance(value, (int, float)):
        return float(value), float(value)
    parts = [p.replace(",", "") for p in str(value or "").split("-")]
    try:
        nums = [float(p) for p in parts if p.strip()]
    except ValueError:
        return None
    return (nums[0], nums[-1]) if nums else None


def _figure_groups(ws, title_row: int, c: int) -> tuple:
    """(header row, {"OW": first column, "RT": first column}) of one table."""
    header = next(r for r in range(title_row + 2, title_row + 5)
                  if _str(ws, r, c) == "RBD")
    if header == title_row + 2:                      # no OW | RT line: one-way only
        return header, {"OW": c + 1}
    # OW and RT groups of 5 figures each sit right of the RBD column; look no
    # further, or the next table's OW | RT line would be read as this one's.
    groups = {}
    for col in range(c + 1, c + 1 + 2 * len(EMPTY)):
        label = _str(ws, header - 1, col)
        if label in ("OW", "RT"):
            groups.setdefault(label, col)
    return header, groups


def _read_lines(ws, header: int, c: int, groups: dict) -> tuple:
    """(lines, the row that ended them) under a table's column heads."""
    found, split = [], False
    for r in range(header + 1, ws.max_row + 1):
        cell, first = _str(ws, r, c), _str(ws, r, 1)
        if (cell and not _RBD.match(cell)) or (first and not _RBD.match(first)):
            return found, r                          # taxes block / next band / route
        if not cell:
            split = split or bool(found)            # the blank line between cabins
            continue
        figures = {trip: tuple(ws.cell(r, col + i).value for i in range(5))
                   for trip, col in groups.items()}
        found.append((cell, split, figures))
    return found, ws.max_row + 1


def _read_taxes(ws, r: int, c: int) -> dict:
    """The "Taxes (BDT)" block starting at row r, if that is what is there."""
    label = _str(ws, r, c)
    if not label.startswith("Taxes (BDT"):
        return {}
    codes, total = [], None
    for row in range(r + 1, ws.max_row + 1):
        code = _str(ws, row, c)
        if not code:
            break
        amounts = _amounts(ws.cell(row, c + 1).value)
        if code == "Total":
            total = amounts
            break
        if amounts:
            # the note sits 3 columns right since v0.2.37 (amounts span 2), 2 before
            note = _str(ws, row, c + 3) or _str(ws, row, c + 2)
            codes.append(TaxCode(code, amounts[0], amounts[1], note))
    return {"codes": tuple(codes), "total": total, "tax_block": True,
            "round_trip_codes": "round trip" in label}


def _read_table(ws, title_row: int, c: int, countries: dict, currencies: dict):
    airline, origin, dest = _TITLE.match(_str(ws, title_row, c)).groups()
    header, groups = _figure_groups(ws, title_row, c)
    found, end = _read_lines(ws, header, c, groups)
    has_upper = any(after for _, after, _ in found)
    lines = tuple(CurrencyLine(
        rbd=rbd, cabin=("Economy" if after else "Upper") if has_upper else "",
        ow=figures.get("OW", EMPTY), rt=figures.get("RT", EMPTY))
        for rbd, after, figures in found)
    return CurrencyTable(
        origin=origin, destination=dest, airline=airline,
        routing=_str(ws, title_row + 1, c).split("  ·  ")[0],
        currency=currency_for(origin, dest, countries, currencies), lines=lines,
        **_read_taxes(ws, end, c))


def tables_from_workbook(wb, countries: Optional[dict] = None,
                         currencies: Optional[dict] = None) -> tuple:
    """(tables, stamp) read back from a workbook's "Fares by Class" sheet, in the
    sheet's order. Cabins are "Upper" / "Economy" where the sheet splits them."""
    if CLASS_SHEET not in wb.sheetnames:
        return [], ""
    countries = load_airport_countries() if countries is None else countries
    currencies = load_country_currencies() if currencies is None else currencies
    ws = wb[CLASS_SHEET]
    title = _str(ws, 1, 1)
    stamp = title.split(" — ", 1)[-1] if " — " in title else ""
    tables = []
    for r in range(1, ws.max_row + 1):
        for c in range(1, ws.max_column + 1):
            if _TITLE.match(_str(ws, r, c)):
                tables.append(_read_table(ws, r, c, countries, currencies))
    return tables, stamp


def add_sheet_to_workbook(src, rates: Optional[dict] = None, out=None,
                          countries: Optional[dict] = None,
                          currencies: Optional[dict] = None,
                          selected_airlines=()) -> Path:
    """Copy of an exported workbook with the USD / local currency sheet added
    after Fares by Class (only `selected_airlines`' tables, blank = all). The
    original is never overwritten."""
    from openpyxl import load_workbook

    from market_engine.render_class_currency import (CURRENCY_SHEET,
                                                     write_class_currency_sheet)

    src = Path(src)
    out = Path(out) if out else src.with_name(f"{src.stem} - USD & local.xlsx")
    if out.resolve() == src.resolve():
        raise ValueError("Refusing to overwrite the original workbook.")
    wb = load_workbook(src)
    tables, stamp = tables_from_workbook(wb, countries, currencies)
    if not tables:
        raise ValueError(f"No '{CLASS_SHEET}' tables found in {src.name}.")
    if CURRENCY_SHEET in wb.sheetnames:
        del wb[CURRENCY_SHEET]
    ws = wb.create_sheet(CURRENCY_SHEET, wb.sheetnames.index(CLASS_SHEET) + 1)
    write_class_currency_sheet(
        ws, tables, f"Fares by class in USD and local currency — {stamp}".rstrip(" —"),
        rates=rates, selected_airlines=selected_airlines)
    wb.save(out)
    return out


# ── rates file ──────────────────────────────────────────────────────────────


def _rate(value) -> Optional[float]:
    if isinstance(value, (int, float)):
        return float(value) if value > 0 else None
    match = _LEADING_NUMBER.match(str(value or ""))
    return float(match.group(1).replace(",", "")) if match else None


def read_rates_file(path) -> dict:
    """{currency: BDT for 1} from a sheet laid out as "1 USD | 124.95", such as
    Travelport Auto's currency report. Only the first "Exchange Rate To BDT"
    column is read (the report also lists the previous day and inverse rates).
    A value like "124.95  (05-DEC-26)" is read as 124.95."""
    from openpyxl import load_workbook

    wb = load_workbook(path, data_only=True, read_only=True)
    rates: dict = {}
    for ws in wb.worksheets:
        rate_col = None
        for row in ws.iter_rows(values_only=True):
            if rate_col is None:
                rate_col = next((i for i, v in enumerate(row)
                                 if isinstance(v, str) and "rate to bdt" in v.lower()),
                                None)
                continue
            if rate_col < 1 or rate_col >= len(row):
                continue
            label = _RATE_LABEL.match(str(row[rate_col - 1] or "").strip())
            rate = _rate(row[rate_col])
            if label and rate:
                rates.setdefault(label.group(1), rate)
    wb.close()
    return rates
