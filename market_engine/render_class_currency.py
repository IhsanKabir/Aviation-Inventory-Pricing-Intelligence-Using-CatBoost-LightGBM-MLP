"""The "Fares by Class - USD & Local" sheet: Fares by Class laid out the same
way (a block per route, airline tables side by side, upper cabins then
economy, the tax codes under each), with every amount in USD (leaving
Bangladesh) or the origin's currency (into Bangladesh), ready to copy into
another report.

At the top:
  * the rates: yellow cells holding BDT for 1 unit of each currency. Every
    amount is a formula, the BDT figure / its currency's rate, so typing a rate
    updates every table;
  * the airlines, each with a Yes/No dropdown. The tables close up around the
    airlines set to "No": a route's first table position shows its first
    airline still on "Yes", the next position the next one, and so on, so no
    gap is left between tables; only the positions left over at the end of a
    route go blank.

A route's positions all sit in one row, touching. Their borders come from
conditional formatting, so a position left blank has no empty box.

How it works, without macros: every table is written once, converted, to a
hidden sheet (DATA_SHEET), each table of a route in a block of the same size.
Per route the hidden sheet counts the airlines on "Yes" and works out which
table each position shows (MATCH on the running count); each visible cell is
an INDEX into that table's block. Conditional formatting drops the coloured
heads of a position left empty.
"""
from __future__ import annotations

from dataclasses import dataclass

from openpyxl.formatting.rule import FormulaRule
from openpyxl.styles import Alignment, Border, Font, PatternFill
from openpyxl.utils import get_column_letter as col_letter
from openpyxl.worksheet.datavalidation import DataValidation

from market_engine import taxes as T
from market_engine.class_currency import EMPTY, HOME_CURRENCY, OUTBOUND_CURRENCY
from market_engine.render import HDR_FILL, HDR_FONT, NOTE_FONT, RT_FONT, SUB_FILL, SUB_FONT
from market_engine.render import _widths
from market_engine.render_taxes import (CENTER, CLASS_WIDTHS, EDGE, GRID, INDENT, RIGHT,
                                        SECTION_FONT, TAX_NOTE, YQ_FILL)

CURRENCY_SHEET = "Fares by Class - USD & Local"
DATA_SHEET = "USD & Local data"
FIGURES = ("Base", "YQ+YR", "Base with YQ", "Tax", "Gross")
RATE_FILL = PatternFill("solid", fgColor="FFFF00")
PROMPT_FONT = Font(bold=True, color="C00000", size=9)
HIDDEN_FILL = PatternFill("solid", fgColor="FFFFFF", bgColor="FFFFFF")
NUMBER = "#,##0"
SHOW, HIDE = "Yes", "No"
TOP = 5                              # first row of the rate and tick blocks
TICK_COL = 4                         # "Airline" / "Show" labels; ticks to the right
#: A row the Rows filter must keep although it looks empty (the blank line
#: between cabins): one space, which shows as nothing.
KEEP = " "


def _ref(sheet: str, col: int, row: int) -> str:
    return f"'{sheet}'!${col_letter(col)}${row}"


def _number(value) -> str:
    value = float(value)
    return str(int(value)) if value.is_integer() else f"{value:.2f}"


def _is_upper(cabin: str) -> bool:
    return cabin == "Upper" or T.is_upper(cabin)


def _split(table) -> bool:
    return any(_is_upper(x.cabin) for x in table.lines) and any(
        not _is_upper(x.cabin) for x in table.lines)


# ── layout ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class _Layout:
    """Row offsets shared by every table of one route (all the same size)."""
    head: int                # rows above the first class line (title ... column heads)
    tax: int                 # offset of the "Taxes (...)" line; -1 when no table has one
    height: int
    width: int
    round_trip: bool

    @property
    def heads_row(self) -> int:
        return self.head - 1


def _layout(tables: list, trips: list) -> _Layout:
    rt = trips != ["OW"]
    head = 4 if rt else 3
    lines_end = head + max(len(t.lines) + (1 if _split(t) else 0) for t in tables)
    blocks = [2 + len(t.codes) for t in tables if t.tax_block]
    tax = lines_end if blocks else -1
    height = tax + max(blocks) if blocks else lines_end
    return _Layout(head, tax, height, 1 + len(FIGURES) * len(trips), rt)


# ── the hidden sheet: each table once, converted ───────────────────────────


class _Block:
    """Writes one table's values into its block of the hidden sheet."""

    def __init__(self, ws, row: int, rate: str):
        self.ws, self.row, self.rate = ws, row, rate
        self.used: set = set()        # the block's rows holding anything

    def put(self, dr: int, dc: int, value) -> None:
        if value not in (None, ""):
            self.ws.cell(self.row + dr, 1 + dc, value)
            self.used.add(dr)

    def amount(self, dr: int, dc: int, bdt) -> None:
        if bdt is not None and self.rate:
            self.put(dr, dc, f'=IFERROR(ROUND({_number(bdt)}/{self.rate},0),"")')

    def spread(self, dr: int, dc: int, low, high) -> None:
        """A tax amount: a number, or "low-high" text when it varies."""
        if low is None or round(low) == round(high):
            self.amount(dr, dc, low)
        elif self.rate:
            part = 'TEXT(ROUND({}/{},0),"#,##0")'
            self.put(dr, dc, f'=IFERROR({part.format(_number(low), self.rate)}&"-"&'
                             f'{part.format(_number(high), self.rate)},"")')


def _subtitle(t) -> str:
    if t.currency:
        return f"{t.routing}  ·  in {t.currency}"
    return (f"{t.routing}  ·  currency of {t.origin} not known: add it to "
            "config/airport_countries.json and config/country_currencies.json")


def _write_block(b: _Block, t, trips: list, lay: _Layout) -> None:
    n = len(FIGURES)
    b.put(0, 0, f"{t.airline} / {t.route}")
    b.put(1, 0, _subtitle(t))
    if lay.round_trip:
        for g, trip in enumerate(trips):
            b.put(2, 1 + g * n, trip)
    b.put(lay.heads_row, 0, "RBD")
    for g in range(len(trips)):
        for i, label in enumerate(FIGURES):
            b.put(lay.heads_row, 1 + g * n + i, label)
    dr, upper_done = lay.head, False
    for line in t.lines:
        if _split(t) and not upper_done and not _is_upper(line.cabin):
            b.put(dr, 0, KEEP)                      # the blank line between cabins
            upper_done, dr = True, dr + 1
        b.put(dr, 0, line.rbd)
        for g, trip in enumerate(trips):
            for i, bdt in enumerate(tuple((line.rt if trip == "RT" else line.ow) or EMPTY)):
                b.amount(dr, 1 + g * n + i, bdt)
        dr += 1
    if t.tax_block:
        _write_taxes(b, t, lay.tax)


def _write_taxes(b: _Block, t, dr: int) -> None:
    trip = ", round trip" if t.round_trip_codes else ""
    b.put(dr, 0, f"Taxes ({t.currency or 'BDT'}{trip})")
    for code in t.codes:
        dr += 1
        b.put(dr, 0, code.code)
        b.spread(dr, 1, code.low, code.high)
        b.put(dr, TAX_NOTE, code.note)
    dr += 1
    b.put(dr, 0, "Total")
    if t.total:
        b.spread(dr, 1, *t.total)
    if not t.codes:
        b.put(dr, TAX_NOTE, "no tax codes sent")


@dataclass(frozen=True)
class _Route:
    """Where a route's tables sit on the hidden sheet, and its position cells."""
    first_row: int           # first row of its first table block
    slots: list              # hidden-sheet refs: the table each position shows (0 = none)
    layout: _Layout
    used: list               # per table, the rows of its block holding anything


def _write_data(data, routes: list, trips: list, rates: dict, ticks: dict) -> tuple:
    """Every table to the hidden sheet; -> ({route: _Route}, the INDEX range)."""
    width = 1 + len(FIGURES) * len(trips)
    out, row = {}, 1
    for j, (route, tables) in enumerate(routes):
        lay = _layout(tables, trips)
        count_col, slot_col = width + 2 + 2 * j, width + 3 + 2 * j
        data.cell(1, count_col, f"{route} on Yes")
        data.cell(1, slot_col, f"{route} position")
        used = []
        for i, t in enumerate(tables):
            block = _Block(data, row + i * lay.height, rates.get(t.currency, ""))
            _write_block(block, t, trips, lay)
            used.append(block.used)
            prev = f"+{col_letter(count_col)}{i + 1}" if i else ""
            data.cell(i + 2, count_col, f'=IF({ticks[t.airline]}="{SHOW}",1,0){prev}')
        counts = f"${col_letter(count_col)}$2:${col_letter(count_col)}${len(tables) + 1}"
        for k in range(1, len(tables) + 1):
            data.cell(k + 1, slot_col, f"=IFERROR(MATCH({k},{counts},0),0)")
        out[route] = _Route(row, [_ref(DATA_SHEET, slot_col, k + 1)
                                  for k in range(1, len(tables) + 1)], lay, used)
        row += len(tables) * lay.height
    last = max(row - 1, 1)
    return out, f"'{DATA_SHEET}'!$A$1:${col_letter(width)}${last}"


# ── the visible sheet: positions that show the k-th table on "Yes" ─────────


def _slot_formula(route: _Route, slot: str, rng: str, dr: int, dc: int) -> str:
    at = f"INDEX({rng},{route.first_row}+({slot}-1)*{route.layout.height}+{dr},{dc + 1})"
    return f'=IF({slot}=0,"",IF({at}="","",{at}))'


def _style_slot(ws, r: int, c: int, lay: _Layout, trips: list) -> None:
    """The look of a table position; what it shows comes from the formulas."""
    n, width = len(FIGURES), lay.width
    for dr, fill, font in ((0, HDR_FILL, HDR_FONT), (1, None, NOTE_FONT)):
        ws.merge_cells(start_row=r + dr, start_column=c, end_row=r + dr,
                       end_column=c + width - 1)
        cell = ws.cell(r + dr, c)
        cell.font, cell.alignment = font, CENTER
        if fill:
            cell.fill = fill
    if lay.round_trip:
        ws.cell(r + 2, c).fill = SUB_FILL
        for g in range(len(trips)):
            at = c + 1 + g * n
            ws.merge_cells(start_row=r + 2, start_column=at, end_row=r + 2,
                           end_column=at + n - 1)
            cell = ws.cell(r + 2, at)
            cell.fill, cell.font, cell.alignment = SUB_FILL, SUB_FONT, CENTER
    for dc in range(width):
        cell = ws.cell(r + lay.heads_row, c + dc)
        cell.fill, cell.font, cell.alignment = HDR_FILL, HDR_FONT, CENTER
        if dc and FIGURES[(dc - 1) % n] == "Base with YQ":
            cell.fill, cell.font = YQ_FILL, Font(bold=True, size=10)
    tax_end = lay.height if lay.tax >= 0 else lay.head
    if lay.tax >= 0:
        ws.merge_cells(start_row=r + lay.tax, start_column=c, end_row=r + lay.tax,
                       end_column=c + width - 1)
        ws.cell(r + lay.tax, c).fill = SUB_FILL
        for dr in range(lay.tax + 1, lay.height):
            ws.merge_cells(start_row=r + dr, start_column=c + 1, end_row=r + dr,
                           end_column=c + 2)
    for dr in range(lay.head, lay.height):
        in_taxes = lay.tax >= 0 and lay.tax <= dr < tax_end
        ws.cell(r + dr, c).alignment = INDENT if in_taxes else Alignment(horizontal="center")
        ws.cell(r + dr, c).font = Font(size=9, bold=dr == lay.tax) if in_taxes else Font()
        if dr == lay.tax:
            continue
        for dc in range(1, width):
            cell = ws.cell(r + dr, c + dc)
            cell.number_format = NUMBER
            cell.alignment = RIGHT
            if in_taxes:
                cell.font = NOTE_FONT if dc == TAX_NOTE else Font(size=9)
                if dc == TAX_NOTE:
                    cell.alignment = Alignment(horizontal="left")
                continue
            rt = lay.round_trip and dc > n
            if rt or (dc - 1) % n == n - 1:
                cell.font = Font(bold=(dc - 1) % n == n - 1,
                                 color=RT_FONT.color if rt else None)


def _merged_away(lay: _Layout, dr: int, dc: int) -> bool:
    """Cells inside a merged title / OW | RT / Taxes range hold no formula."""
    if dr in (0, 1) or dr == lay.tax:
        return dc > 0
    if lay.tax >= 0 and dr > lay.tax and dc == 2:     # a tax amount spans dc 1-2
        return True
    return lay.round_trip and dr == 2 and (dc == 0 or (dc - 1) % len(FIGURES) != 0)


def _write_slot(ws, r: int, c: int, route: _Route, slot: str, rng: str,
                trips: list) -> None:
    lay = route.layout
    _style_slot(ws, r, c, lay, trips)
    for dr in range(lay.height):
        for dc in range(lay.width):
            if not _merged_away(lay, dr, dc):
                ws.cell(r + dr, c + dc).value = _slot_formula(route, slot, rng, dr, dc)
    right, bottom = c + lay.width - 1, r + lay.height - 1
    cf = ws.conditional_formatting
    cf.add(_area(c, r, right, bottom), FormulaRule(
        formula=[f"{slot}=0"], fill=HIDDEN_FILL, font=Font(color="FFFFFF"),
        stopIfTrue=True))
    # Borders only while the position shows a table. Excel's conditional borders
    # are thin at most, so the edge is told apart by colour; edge rules come
    # first so they win over the grid on the sides they set.
    shown = [f"{slot}<>0"]
    for area, side in ((_area(c, r, right, r), "top"), (_area(c, bottom, right, bottom), "bottom"),
                       (_area(c, r, c, bottom), "left"), (_area(right, r, right, bottom), "right")):
        cf.add(area, FormulaRule(formula=shown, border=Border(**{side: _thin(EDGE)})))
    grid = _thin(GRID)
    cf.add(_area(c, r, right, bottom), FormulaRule(
        formula=shown, border=Border(left=grid, right=grid, top=grid, bottom=grid)))


def _area(c1: int, r1: int, c2: int, r2: int) -> str:
    return f"{col_letter(c1)}{r1}:{col_letter(c2)}{r2}"


def _thin(side):
    """A side as conditional formatting allows it: thin, in the side's colour."""
    from openpyxl.styles import Side
    return Side(style="thin", color=side.color)


# ── the top of the sheet ───────────────────────────────────────────────────


def _currencies(tables: list) -> list:
    """Currencies the tables use: USD first, then A-Z; BDT (rate 1) last."""
    found = {t.currency for t in tables if t.currency}
    rest = sorted(found - {OUTBOUND_CURRENCY, HOME_CURRENCY})
    return ([OUTBOUND_CURRENCY] if OUTBOUND_CURRENCY in found else []) + rest + (
        [HOME_CURRENCY] if HOME_CURRENCY in found else [])


def _head(ws, r: int, c: int, value) -> None:
    cell = ws.cell(r, c, value)
    cell.fill, cell.font, cell.alignment = HDR_FILL, HDR_FONT, CENTER


def _write_rates(ws, currencies: list, rates: dict) -> dict:
    """The yellow rate cells; -> {currency: ref} for the hidden sheet's formulas."""
    _head(ws, TOP, 1, "Currency")
    _head(ws, TOP, 2, "BDT for 1")
    refs = {}
    for i, cur in enumerate(currencies, start=1):
        ws.cell(TOP + i, 1, cur).font = Font(bold=True)
        cell = ws.cell(TOP + i, 2, 1 if cur == HOME_CURRENCY else rates.get(cur))
        cell.fill, cell.number_format = RATE_FILL, "0.0000"
        refs[cur] = _ref(CURRENCY_SHEET, 2, TOP + i)
        if cur != HOME_CURRENCY:
            # An empty rate blanks every amount in that currency; say so beside it,
            # or the sheet reads as "no fares" (field report, 2026-12-22).
            ws.cell(TOP + i, 3, f'=IF(B{TOP + i}="","\u2190 type rate","")'
                    ).font = PROMPT_FONT
    return refs


def _rates_note(ws, currencies: list, rates: dict, rates_note: str) -> None:
    """Row 4: where the rates came from, or that they still need typing."""
    foreign = [c for c in currencies if c != HOME_CURRENCY]
    if not foreign:
        return
    missing = [c for c in foreign if not rates.get(c)]
    if not missing:
        text, font = (f"Rates filled in with {rates_note}. Type your own rate in a "
                      "yellow cell to replace it."), NOTE_FONT
    else:
        text, font = (f"Type BDT for 1 {', '.join(missing)} in the yellow cell(s) below — "
                      "until then the amounts in that currency stay blank"
                      + (f" (the others use {rates_note})" if rates_note
                         and len(missing) < len(foreign) else "") + "."), PROMPT_FONT
    ws.cell(TOP - 1, 1, text).font = font


def _write_ticks(ws, airlines: list) -> dict:
    """An airline per column with a Yes/No dropdown under it; -> {airline: ref}."""
    _head(ws, TOP, TICK_COL, "Airline")
    ws.cell(TOP + 1, TICK_COL, "Show").font = Font(bold=True)
    ws.cell(TOP + 2, TICK_COL, "Pick Yes / No under each airline: the tables close "
                               "up around the ones on \"No\".").font = NOTE_FONT
    choice = DataValidation(type="list", formula1=f'"{SHOW},{HIDE}"', allow_blank=False,
                            showErrorMessage=True, errorTitle="Show the airline?",
                            error="Pick Yes or No.")
    ws.add_data_validation(choice)
    refs = {}
    for i, airline in enumerate(airlines, start=1):
        col = TICK_COL + i
        _head(ws, TOP, col, airline)
        cell = ws.cell(TOP + 1, col, SHOW)
        cell.fill, cell.alignment = RATE_FILL, CENTER
        choice.add(cell)
        refs[airline] = _ref(CURRENCY_SHEET, col, TOP + 1)
    return refs


def _intro(ws, title: str, airlines: list, selected: list) -> None:
    ws.cell(1, 1, title).font = Font(bold=True, size=12)
    ws.cell(2, 1, "Leaving Bangladesh in USD; into Bangladesh in the origin's currency; "
                  "domestic in BDT. Each amount = the BDT figure / the rate in the yellow "
                  "cells below (BDT for 1 unit): type a rate and every table follows. "
                  "Paste elsewhere with Paste Values.").font = NOTE_FONT
    if selected and selected != airlines:
        shown = "{} (of {} in this run)".format(", ".join(selected), ", ".join(airlines))
    else:
        shown = "all in this run ({})".format(", ".join(airlines))
    ws.cell(3, 1, f"Airlines: {shown}").font = Font(bold=True)


def _by_route(tables: list) -> list:
    routes: dict = {}
    for t in tables:
        routes.setdefault(t.route, []).append(t)
    return list(routes.items())


def _trips(tables: list) -> list:
    lines = [x for t in tables for x in t.lines]
    rt = any(any(v is not None for v in x.rt) for x in lines)
    ow = not rt or any(any(v is not None for v in x.ow) for x in lines)
    return (["OW"] if ow else []) + (["RT"] if rt else [])


def _data_sheet(wb):
    if DATA_SHEET in wb.sheetnames:
        del wb[DATA_SHEET]
    data = wb.create_sheet(DATA_SHEET)
    data.sheet_state = "hidden"
    return data


# ── the Rows filter: rows empty in every position are hidden ───────────────


class _Rows:
    """The Rows column right of the tables: "show" / "hide" per row, and an
    Excel filter keeping "show". A row is shown while any table position on it
    holds something; Ctrl+Alt+L (Data > Reapply) re-runs the filter after a
    Yes/No change, closing the gaps up and down."""

    def __init__(self, ws, col: int, header_row: int, last_table_col: int):
        self.ws, self.col, self.header = ws, col, header_row
        self.span = f"$A{{0}}:${col_letter(last_table_col)}{{0}}"
        self.hidden: set = set()
        self.last = header_row
        cell = ws.cell(header_row, col, "Rows")
        cell.font, cell.alignment = Font(bold=True, size=9, color="808080"), CENTER

    def ref(self, row: int) -> str:
        return f"${col_letter(self.col)}{row}"

    def _put(self, row: int, formula: str, hidden: bool = False) -> None:
        cell = self.ws.cell(row, self.col, formula)
        cell.font, cell.alignment = Font(size=8, color="808080"), CENTER
        self.last = max(self.last, row)
        if hidden:
            self.hidden.add(row)

    def content(self, row: int, hidden: bool = False) -> None:
        """Shown while anything sits on the row."""
        span = self.span.format(row)
        self._put(row, f'=IF(SUMPRODUCT(--(LEN({span})>0))>0,"show","hide")', hidden)

    def like(self, row: int, other: int) -> None:
        """Shown with `other` (a heading or spacer follows its tables)."""
        self._put(row, f'=IF({self.ref(other)}="show","show","hide")')

    def any_of(self, row: int, others: list) -> None:
        refs = ",".join(f'{self.ref(o)}="show"' for o in others) or "FALSE"
        self._put(row, f'=IF(OR({refs}),"show","hide")')

    def finish(self) -> None:
        ws = self.ws
        ws.auto_filter.ref = f"{col_letter(self.col)}{self.header}:" \
                             f"{col_letter(self.col)}{max(self.last, self.header + 1)}"
        ws.auto_filter.add_filter_column(0, ["show"])
        for row in self.hidden:
            ws.row_dimensions[row].hidden = True
        ws.column_dimensions[col_letter(self.col)].width = 6


def _write_band(ws, r: int, band: list, first: int, where: _Route, rng: str,
                trips: list, rows: _Rows) -> int:
    """A route's table positions, side by side; -> the row after its spacer line.
    Rows no table uses (all airlines on Yes) start hidden."""
    lay = where.layout
    for k, slot in enumerate(band):
        _write_slot(ws, r, 1 + k * lay.width, where, slot, rng, trips)
    used = set().union(*(where.used[first + k] for k in range(len(band))))
    for dr in range(lay.height):
        rows.content(r + dr, hidden=dr not in used)
    rows.like(r + lay.height, r)                    # the spacer under the band
    return r + lay.height + 1


def write_class_currency_sheet(ws, tables: list, title: str, rates=None,
                               selected_airlines=(), rates_note: str = "") -> None:
    """Tables from class_currency (tables_from_class_tables / tables_from_workbook).
    `rates`: {currency: BDT for 1} to pre-fill; blank cells are for the user.
    `rates_note`: where the rates came from, e.g. "the market rate of 22 Dec 2026".
    `selected_airlines`: only these airlines get tables (blank = all; picked
    airlines with no fares in the run are ignored). Adds the hidden DATA_SHEET
    to ws's workbook."""
    airlines = list(dict.fromkeys(t.airline for t in tables))
    selected = [a for a in dict.fromkeys(selected_airlines or ()) if a in airlines]
    if selected:
        tables = [t for t in tables if t.airline in selected]
    _intro(ws, title, airlines, selected)
    currencies = _currencies(tables)
    rate_refs = _write_rates(ws, currencies, rates or {})
    _rates_note(ws, currencies, rates or {}, rates_note)
    ticks = _write_ticks(ws, list(dict.fromkeys(t.airline for t in tables)))
    trips = _trips(tables)
    routes = _by_route(tables)
    placed, rng = _write_data(_data_sheet(ws.parent), routes, trips,
                              {c: rate_refs[c] for c in currencies}, ticks)
    most = max((len(ts) for _route, ts in routes), default=1)
    width = 1 + len(FIGURES) * len(trips)
    r = TOP + max(len(currencies), 3) + 2
    rows = _Rows(ws, most * width + 2, r, most * width)
    r += 1
    ws.freeze_panes = ws.cell(r, 1)
    sections: list = []                       # [section row, [route heading rows]]
    for route, route_tables in routes:
        first = route_tables[0]
        now = "DOMESTIC" if first.direction == "Domestic" else "INTERNATIONAL"
        if not sections or sections[-1][2] != now:
            ws.cell(r, 1, now).font = SECTION_FONT
            sections.append([r, [], now])
            r += 2
        arrow = "←" if first.direction == "To Bangladesh" else "→"
        ws.cell(r, 1, f"{route} {arrow}").font = Font(bold=True)
        heading, where = r, placed[route]
        sections[-1][1].append(heading)
        r += 1
        first_band = r
        r = _write_band(ws, r, where.slots, 0, where, rng, trips, rows)
        rows.like(heading, first_band)            # a route with nothing shown goes
        rows.like(r, heading)                     # with its heading and spacer
        r += 1
    for section_row, headings, _ in sections:
        rows.any_of(section_row, headings)
        rows.any_of(section_row + 1, headings)
    rows.finish()
    ws.cell(TOP + 3, TICK_COL, "Then press Ctrl+Alt+L (Data > Reapply) to close "
                               "the empty rows up as well.").font = NOTE_FONT
    widths = (CLASS_WIDTHS[:1] + CLASS_WIDTHS[1:] * len(trips)) * most
    widths[0] = max(widths[0], 10)        # also the rates' "Currency" column
    _widths(ws, widths)
