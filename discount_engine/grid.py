"""
OTA Discount GRID engine (the "25 June" format).

Builds the channel x airline discount grid, split DOMESTIC / INTERNATIONAL,
from the per-channel discount extractors:

  * FirstTrip B2C   -> live  (fetch_b2c_discounts) + HAR failsafe (parse_b2c_har)  two-tier: common(fee), card coupon(fee)
  * FirstTrip B2B   -> HAR   (modules.firsttrip.parse_b2b_commissions)      agent commission
  * GoZayaan B2C    -> HAR   (modules.gozayaan_har.parse_discounts)         common(payment), special(card)
  * ShareTrip B2C   -> HAR   (modules.sharetrip_har)                        common(bKash), special(card)
  * AmyBD / AKIJ / BDFare -> HAR (modules.amyweb / akijair_har / bdfare_har) agent commission

This is the LIBRARY: import `discount_engine` and call `build_report(...)` /
`run_report(...)`. The CLI lives in `tools/ota_discount_grid.py` (a thin wrapper).

True base (DEFAULT ON): BDFare and AKIJ report base differently (BDFare estimates
base = gross*ratio; AKIJ reclassifies part of base as tax), which skews their % off
base. By default the grid recomputes their DOMESTIC cells on the canonical base
learned from the exact-base channels (FT B2B/B2C) so the report shows the ACTUAL %.
INTL is unaffected (intl tax varies). See tools/base_fare_audit.py for the audit.
"""

from __future__ import annotations

import csv
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from modules import firsttrip, firsttrip_offers, gozayaan_har, amyweb, sharetrip_har, akijair_har, bdfare_har
from modules import har_io

from .highlight import (
    BEST_SHORT,
    compute_highlights,
    leading_number as _leading_number,
    prev_lookup_from_report,
)

# Bangladesh domestic airports — a route is DOMESTIC iff both ends are here.
DOMESTIC_AIRPORTS = {"DAC", "CGP", "CXB", "ZYL", "SPD", "BZL", "RJH", "JSR", "SAH", "TKR", "IRD", "KMI"}

# Row order mirrors the manual report (B2B block then B2C block).
ROW_ORDER = [
    ("USBA OTA B2B", "b2b"),
    ("SHARETRIP-B2B", "b2b"),
    ("BDFare", "b2b"),
    ("TLN", "b2b"),
    ("AKIJ AIR-B2B", "b2b"),
    ("__sep__", "sep"),
    ("Firsttrip-B2C", "b2c"),
    ("ShareTrip-B2C", "b2c"),
    ("Go Zayaan", "b2c"),
    ("Amy", "b2c"),
]

DOM_COLUMNS = ["BS", "2A", "BG", "VQ"]
INTL_COLUMNS = ["BS", "BG", "EK", "SV", "QR", "SQ", "MH", "CA", "AI", "EY", "GF", "KU",
                "OD", "TG", "TK", "UL", "WY", "CX", "CZ", "H9", "MU", "ET", "MS", "6E",
                "G9", "FZ", "J9", "8D"]


def _route_type(origin: str, destination: str) -> str:
    return "DOM" if origin in DOMESTIC_AIRPORTS and destination in DOMESTIC_AIRPORTS else "INTL"


def _fmt(value: float) -> str:
    """Trim trailing .0 (16.0 -> '16', 8.7 -> '8.7')."""
    return f"{value:g}"


# Parsed rows are remembered for the length of ONE build_report run, so the per-route
# view can re-cut the same rows without re-reading multi-MB HARs. Outside a run it is
# None and every call parses directly (standalone collector use and tests unchanged).
_PARSE_MEMO: Optional[dict] = None


def _parsed(fn, path: str, **kw):
    """fn(path, **kw), memoized per (parser, path) while a report is being built.
    The parser is resolved by the CALLER at call time, so test stubs still apply."""
    if _PARSE_MEMO is None:
        return fn(path, **kw)
    key = (getattr(fn, "__module__", ""), getattr(fn, "__qualname__", repr(fn)), str(path))
    if key not in _PARSE_MEMO:
        _PARSE_MEMO[key] = fn(path, **kw)
    return _PARSE_MEMO[key]


def _remember(tag: str, path: str, value: Any) -> None:
    """Stash a derived value (e.g. route-tagged rows) for the per-route pass."""
    if _PARSE_MEMO is not None:
        _PARSE_MEMO[("remember", tag, str(path))] = value


def _recall(tag: str, path: str, default: Any = None) -> Any:
    if _PARSE_MEMO is None:
        return default
    return _PARSE_MEMO.get(("remember", tag, str(path)), default)


# --- per-channel collectors: return cell dicts keyed by (route_type, airline) -----------

def _fetch_firsttrip_b2c(routes: list[tuple[str, str, Optional[str]]],
                         default_date: Optional[str], progress=None,
                         ) -> dict[tuple[str, str, str], list[dict[str, Any]]]:
    """Live-fetch FirstTrip B2C rows ONCE per route: {(origin, dest, date): rows}.
    Shared by the true-base oracle and the B2C collector — no double fetch."""
    rows_by_route: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    routes = routes or []
    for i, (origin, destination, route_date) in enumerate(routes, start=1):
        if progress:
            progress(f"FirstTrip B2C live: {origin}-{destination} ({i}/{len(routes)})")
        date = route_date or default_date
        if not date:
            print(f"  ! FirstTrip B2C {origin}-{destination}: no date "
                  f"(use --date or DAC-CGP@YYYY-MM-DD); skipped")
            continue
        try:
            rows_by_route[(origin, destination, date)] = firsttrip.fetch_b2c_discounts(
                origin, destination, date)
        except Exception as exc:  # noqa: BLE001
            print(f"  ! FirstTrip B2C {origin}-{destination}: {exc}")
    return rows_by_route


def _firsttrip_b2c_cell(cell: dict[str, Any], common_fee: Optional[float],
                        card_fee: Optional[float]) -> str:
    """Two-tier FT B2C cell like ShareTrip/GoZayaan: the common discount anyone gets
    (with its convenience fee), then the higher card/loyalty coupon (with the card fee)."""
    common_rate = cell.get("common_rate", cell.get("rate", 0))
    # a coupon that beat the dynamic discount for everyone is named (FTINT26 15%)
    parts = [cell["common_code"]] if cell.get("common_from_coupon") and cell.get("common_code") else []
    if cell.get("common_capped"):
        parts.append("capped")
    if common_fee and common_rate:
        parts.append(f"{_fmt(common_fee)}% fee")
    common_note = f"({', '.join(parts)})" if parts and common_rate else ""
    text = _fmt(common_rate) + common_note
    special = cell.get("special_rate")
    if special:
        label = cell.get("special_label") or cell.get("special_code") or "card"
        cap = ", capped" if cell.get("special_capped") else ""
        card_note = f", {_fmt(card_fee)}% fee" if card_fee else ""
        text += f", {_fmt(special)} ({label}{cap}{card_note})"
    return text


def _ft_classify(code: str, airline: str) -> tuple[str, str]:
    """A FirstTrip coupon NOT in the offer list, judged by its code: a known bank, card or
    telco code (FTEBLDOM07, FTCITYAMEX, FTGPSTAR) is special; a wallet offer or a general
    promo FirstTrip auto-applies to the displayed price (FTDOM26, FTINT26) is common."""
    core = firsttrip._ft_coupon_core(code)
    if core in firsttrip._FT_WALLET_LABELS:
        return "common", f"{firsttrip._FT_WALLET_LABELS[core]} payment"
    if core in firsttrip._FT_CARD_LABELS:
        return "special", firsttrip._ft_coupon_label(code)
    return "common", "Anyone (FirstTrip applies it to the price shown)"


def _ft_summary(rows: list[dict[str, Any]], catalog: Optional[dict[str, Any]]) -> dict[str, Any]:
    """FT B2C cells per airline (firsttrip_offers.summarize): every option the fare can get,
    from the payment-page offer list when captured, else the search's auto-applied coupon.
    The same rule either way, so a search-only capture agrees with FirstTrip's price
    (BS DAC-CXB: FTDOM26 16% is the price shown to everyone, 2026-10-06)."""
    return firsttrip_offers.summarize(rows, catalog or {}, classify_code=_ft_classify,
                                      label_of=firsttrip._ft_coupon_label)


def _unreadable_note(har_path: str, exc: Exception) -> str:
    """'<file>: <why>' for a HAR that couldn't be read, in words a user can act on."""
    why = str(exc) if isinstance(exc, har_io.HarDamagedError) else f"could not be read ({exc})"
    return f"{Path(har_path).name}: {why}"


def _describe_empty_b2c_har(har_path: str) -> str:
    """firsttrip.describe_b2c_har, but a reason that can't be worked out is never fatal."""
    try:
        return firsttrip.describe_b2c_har(har_path)
    except Exception as exc:  # noqa: BLE001 — the run carries on without the reason
        return f"no flights could be read from it ({exc})"


def _collect_firsttrip_b2c_rows(
        rows_by_route: dict[tuple[str, str, str], list[dict[str, Any]]],
        common_fee: Optional[float] = None, card_fee: Optional[float] = None,
        catalog: Optional[dict[str, Any]] = None,
        ) -> dict[tuple[str, str], str]:
    cells: dict[tuple[str, str], str] = {}
    best_rank: dict[tuple[str, str], float] = {}
    for (origin, destination, _date), rows in rows_by_route.items():
        rt = _route_type(origin, destination)
        summary = _ft_summary(rows, catalog)
        for airline, cell in summary.items():
            key = (rt, airline)
            text = _firsttrip_b2c_cell(cell, common_fee, card_fee)
            # keep the highest common rate seen for this airline/route_type. Rank on the
            # NUMERIC rate, never by re-parsing the rendered text — a fee-annotated cell
            # like "12(2% fee)" is not a bare number and would fail to parse back.
            rank = float(cell.get("common_rate", cell.get("rate", 0)) or 0.0)
            if key not in cells or rank > best_rank.get(key, -1.0):
                cells[key] = text
                best_rank[key] = rank
    return cells


def _firsttrip_catalog(b2c_hars: Optional[list[str]],
                       live_rows_by_route: Optional[dict] = None) -> dict[str, Any]:
    """FirstTrip's full coupon list (payment-page GetOfferList): from every FT B2C HAR,
    plus one live call per (market, airline) when this run searched FirstTrip live."""
    catalogs = []
    for h in b2c_hars or []:
        try:
            catalogs.append(firsttrip_offers.parse_har(h))
        except Exception as exc:  # noqa: BLE001 — the extra coupons are lost, nothing else
            print(f"  ! FT B2C offer list {Path(h).name} skipped: {exc}")
    if live_rows_by_route:
        try:
            fares = [r for rows in live_rows_by_route.values() for r in rows]
            headers = firsttrip.b2c_headers()
            # the coupon list answers only a logged-in customer: the admin's own login from
            # a FirstTrip HAR saved while logged in (memory only; never saved or printed)
            login = firsttrip_offers.newest_login(b2c_hars or [])
            if login:
                headers["Authorization"] = f"Bearer {login['token']}"
                until = datetime.fromtimestamp(login["expires"]).strftime("%H:%M")
                print(f"  FT B2C offer lists: using the FirstTrip login from {login['file']} "
                      f"(valid until {until})")
            else:
                print("  ! FT B2C offer lists: no valid FirstTrip login in the HAR folder; save a "
                      "FirstTrip HAR while logged in (any page; valid about 8 hours)")
            catalogs.append(firsttrip_offers.fetch_catalog(fares, headers))
        except Exception as exc:  # noqa: BLE001
            print(f"  ! FT B2C live offer list failed: {exc}")
    catalog = firsttrip_offers.merge_catalogs(catalogs)
    if live_rows_by_route:
        asked = len(catalog["answered"]) + len(catalog["failed"])
        print(f"  FT B2C offer lists (live): {asked} airline(s) asked, {len(catalog['answered'])} answered, "
              f"{len(catalog['failed'])} failed")
        for market, airline, why in catalog["failed"]:
            print(f"  ! FT B2C offer list {airline} ({market}) failed: {why}")
    if catalog["coupons"]:
        print(f"  FT B2C offer list: {len(catalog['coupons'])} coupon(s): "
              + ", ".join(c["code"] for c in catalog["coupons"]))
    for p in catalog.get("perk_offers") or []:
        print(f"  FT B2C telco offer: {p['code']} ({p['operator']}) {p['value']:g}"
              f"{'%' if p['type'] == 'P' else ' BDT'} on {p['airline']} {p['market']}")
    return catalog


def collect_firsttrip_b2c(routes: list[tuple[str, str, Optional[str]]],
                          default_date: Optional[str]) -> dict[tuple[str, str], str]:
    """Fetch + summarize in one call (kept for direct use; build_report shares rows)."""
    return _collect_firsttrip_b2c_rows(_fetch_firsttrip_b2c(routes, default_date))


def collect_gozayaan(har_path: str) -> dict[tuple[str, str], str]:
    # Load the (large) GoZayaan HAR once; both the discount list and the surcharge
    # endpoint live in the same file, so don't read it twice.
    har = gozayaan_har._load_har(har_path)
    rows = gozayaan_har.parse_discounts(har_path, har=har)
    # GoZayaan adds a flat convenience surcharge at payment — annotate it like the
    # ShareTrip gateway fee so channels are compared on the same footing.
    surcharge = gozayaan_har.parse_surcharge(har_path, har=har)
    if _PARSE_MEMO is not None:     # route-tagged rows for the per-route view, same load
        _remember("gozayaan_routed", har_path,
                  (gozayaan_har.parse_discounts_routed(har_path, har=har), surcharge))
        # every fare's campaigns, for the all-codes list (see all_codes.py)
        _remember("gozayaan_fares", har_path,
                  gozayaan_har.parse_discounts_routed(har_path, har=har, per_fare=True))
    return _gozayaan_cells(rows, surcharge)


def _gozayaan_cells(rows: list[dict[str, Any]],
                    surcharge: dict[str, float]) -> dict[tuple[str, str], str]:
    cells: dict[tuple[str, str], str] = {}
    summary = gozayaan_har.summarize_discounts(rows)  # keyed (airline, flight_type)
    for (airline, flight_type), cell in summary.items():
        rt = "DOM" if flight_type == "DOM" else "INTL"
        common = cell.get("common_pct")
        special = cell.get("special")
        if common is None:
            if not special:
                continue
            common = 0      # only card offers: anyone without those cards gets nothing
        fee = surcharge.get(rt)
        fee_note = f", {_fmt(fee)}% fee" if fee else ""
        text = _fmt(common) + (f"({_fmt(fee)}% fee)" if fee and common else "")
        if special:
            # the surcharge is booking-wide, so it applies to the card special too
            text += f", {_fmt(special['pct'])} ({special['eligibility']}{fee_note})"
        cells[(rt, airline)] = text
    return cells


def _collect_firsttrip_b2b_rows(rows: list[dict[str, Any]]) -> dict[tuple[str, str], str]:
    # representative per (airline, route_type) = highest commission
    best: dict[tuple[str, str], float] = {}
    for r in rows:
        rt = _route_type(r["origin"], r["destination"])
        key = (rt, r["airline"])
        if key not in best or r["commission_pct"] > best[key]:
            best[key] = r["commission_pct"]
    return {key: _fmt(pct) for key, pct in best.items()}


def collect_firsttrip_b2b(har_path: str) -> dict[tuple[str, str], str]:
    """Parse + summarize in one call (kept for direct use; build_report shares rows)."""
    return _collect_firsttrip_b2b_rows(firsttrip.parse_b2b_commissions(har_path))


def _sharetrip_cell_text(c: dict[str, Any]) -> str:
    """`common(wallet[, fee]), special (label[, capped][, fee])[, best card ...]`.

    Percentages are gross of the gateway convenience fee (comparable with other
    channels) but each shown option is annotated with its cheapest eligible
    gateway fee, and the judge already RANKS options net of that fee. The
    leading number stays the common rate so highlight ranking is unchanged.
    """
    def _fee(pct: Any) -> str:
        return f", {_fmt(float(pct))}% fee" if pct else ""

    wallet = ""
    if c.get("common_code"):
        # a telco code (GPStar) carries its label; a wallet keeps the Bkash/Nagad name
        name = c.get("common_label") or ("Nagad" if "nagad" in str(c["common_code"]).lower() else "Bkash")
        cap = ", capped" if c.get("common_capped") else ""
        wallet = f"({name}{cap}{_fee(c.get('common_fee_pct'))})"
    text = _fmt(c["common_pct"]) + wallet
    if c.get("special_pct") is not None:
        cap = ", capped" if c.get("special_capped") else ""
        text += f", {_fmt(c['special_pct'])} ({c['special_label']}{cap}{_fee(c.get('special_fee_pct'))})"
    if c.get("card_pct") is not None:
        cap = ", capped" if c.get("card_capped") else ""
        text += f", {_fmt(c['card_pct'])} ({c['card_label']}{cap}{_fee(c.get('card_fee_pct'))})"
    return text


def collect_sharetrip_b2c(har_paths: str | list[str],
                          unreadable: Optional[list[str]] = None) -> dict[tuple[str, str], str]:
    """Build ShareTrip cells from one or more HARs, judging ALL coupons.

    Booking-details captures are the reliable source (browser HAR exports evict
    the multi-MB search response bodies). Every coupon in a details payload is
    judged CAP-AWARE at the observed fare — effective saving = min(pct x base,
    maximumDiscountAmount), plus the automatic discount when the coupon stacks —
    so an "18%" card capped at 6,000 BDT on a 91k itinerary correctly loses to a
    1% uncapped loyalty stack. Cells show the common rate (automatic + wallet
    stack), the best judged special, and the best card special when different.

    Coupon TERMS differ by airline (2026-09 captures: SkyTrip only on BS/BG, no
    Stellar on CA/FZ, nothing on the low-cost carriers), so an airline seen only in
    a search gets its OWN terms from a booking on another route, judged at its own
    fare, or its automatic rate alone when no booking page of it was captured.

    `unreadable`, when given, collects '<file>: <why>' for each HAR that can't be read.
    """
    paths = [har_paths] if isinstance(har_paths, str) else list(har_paths)

    # Load each ShareTrip HAR ONCE — they are the biggest captures and three
    # parsers mine the same file (details, gateways, search). A truncated/corrupt
    # HAR is skipped here with a single warning instead of aborting the run or
    # tripping each parser separately.
    loaded: list[tuple[str, dict[str, Any]]] = []
    for har_path in paths:
        try:
            loaded.append((har_path, sharetrip_har._load_har(har_path)))
        except Exception as exc:  # noqa: BLE001 — surfaced in the run log
            print(f"  ! ShareTrip HAR {Path(har_path).name} skipped: {exc}")
            if unreadable is not None:
                unreadable.append(_unreadable_note(har_path, exc))

    # Route-tagged rows for the per-route view, from the SAME loaded HARs (no extra
    # read); only while a report is being built.
    if _PARSE_MEMO is not None:
        for har_path, har in loaded:
            try:
                _remember("sharetrip_routed", har_path, (
                    sharetrip_har.parse_details_discounts_routed(har_path, har=har),
                    sharetrip_har.parse_discounts_routed(har_path, har=har)))
            except Exception as exc:  # noqa: BLE001 — per-route view just lacks this file
                print(f"  ! ShareTrip HAR {Path(har_path).name} route split skipped: {exc}")

    def _safe(fn, har_path, har, default):
        """Isolate a per-file parse: a structurally-odd payload is skipped with a
        warning instead of aborting the whole run (matches the other channels)."""
        try:
            return fn(har_path, har=har)
        except Exception as exc:  # noqa: BLE001 — surfaced in the run log
            print(f"  ! ShareTrip HAR {Path(har_path).name} {fn.__name__} skipped: {exc}")
            return default

    # 1. Exact per-airline cells: judge every booking-flow details payload.
    #    All rows are summarized together so a second HAR can't silently
    #    overwrite a better cell (best common + best judged special win).
    all_rows: list[dict[str, Any]] = []
    for har_path, har in loaded:
        all_rows += _safe(sharetrip_har.parse_details_discounts, har_path, har, [])

    # gateway fee catalog + automatic-discount (search) rows from every HAR
    shared_gateways: dict[str, dict[str, Any]] = {}
    search_rows: list[dict[str, Any]] = []
    for har_path, har in loaded:
        shared_gateways.update(_safe(sharetrip_har.parse_payment_gateways, har_path, har, {}))
        search_rows += _safe(sharetrip_har.parse_discounts, har_path, har, [])

    _remember("sharetrip_gateways", "all", shared_gateways)
    return _assemble_sharetrip_cells(all_rows, search_rows, shared_gateways)


def _assemble_sharetrip_cells(details_rows: list[dict[str, Any]], search_rows: list[dict[str, Any]],
                              gateways: dict[str, dict[str, Any]],
                              terms_rows: Optional[list[dict[str, Any]]] = None,
                              ) -> dict[tuple[str, str], str]:
    """Judge ShareTrip cells from parsed inputs — shared by the HAR and LIVE collectors so
    both render identically. details_rows = booking-flow judged rows (exact per airline,
    with that airline's coupon_terms); search_rows = automatic-discount rows (fill airlines
    with no booking capture here); gateways = convenience-fee catalog.
    terms_rows = where each airline's coupon terms come from (default details_rows); the
    per-route view passes ALL routes' booking rows, since the live pull fetches each
    airline's booking once per market, not once per route. Terms differ by airline, so an
    airline never borrows another's: with no booking page captured it gets its automatic
    rate only."""
    details = sharetrip_har.summarize_details(details_rows)
    own_terms = sharetrip_har.terms_by_airline(details_rows if terms_rows is None else terms_rows)

    cells: dict[tuple[str, str], str] = {}
    for (airline, flight_type), c in details.items():
        rt = "DOM" if flight_type == "DOM" else "INTL"
        cells[(rt, airline)] = _sharetrip_cell_text(c)

    # Search fill: airlines without a booking capture HERE get their own terms (from a
    # booking on another route) judged at this fare, or their automatic rate alone.
    common = sharetrip_har.summarize_discounts(search_rows)
    for (airline, flight_type), cell in common.items():
        rt = "DOM" if flight_type == "DOM" else "INTL"
        if (rt, airline) in cells:
            continue    # a booking capture already gave the exact cell
        judged = sharetrip_har.judge_cell(cell["discount_pct"],
                                          float(cell.get("base_fare_bdt") or 0),
                                          own_terms.get((rt, airline)) or [],
                                          gateways=gateways or None)
        cells[(rt, airline)] = _sharetrip_cell_text(judged)
    return cells


def collect_akij(har_path: str, field: str, true_base=None) -> dict[tuple[str, str], str]:
    return _akij_cells(_parsed(akijair_har.parse_commissions, har_path), field, true_base)


def _akij_cells(parsed_rows: list[dict[str, Any]], field: str,
                true_base=None) -> dict[tuple[str, str], str]:
    rows = [dict(r) for r in parsed_rows]  # copy: we may rewrite %
    if true_base is not None and field == "realized_discount_pct":
        # Unified model: discount = (actual market gross - AKIJ net total) / actual base.
        # true_base.discount() trusts AKIJ's own gross when it shows a real markdown, and
        # marks the net down from the market gross when AKIJ hid it (gross==total, e.g. BG).
        # DROP unresolvable domestic rows so they can't win summarize()'s max().
        kept = []
        for r in rows:
            if _route_type(r["origin"], r["destination"]) != "DOM":
                kept.append(r)
                continue
            pct, _g, _b = true_base.discount(r["airline"], r["gross_fare_bdt"], r["total_fare_bdt"])
            if pct is None:
                continue
            r["realized_discount_pct"] = pct
            kept.append(r)
        rows = kept
    summary = akijair_har.summarize_commissions(rows, field=field)
    return {key: _fmt(cell["value"]) for key, cell in summary.items()}


# Base sources honest enough to show without the '~' estimate marker: a solid
# cross-source match ("market"), BDFare's own captured Fare Summary ("exact"),
# the SAME airline's own tax on this route ("airline_route_tax" — tax is fixed
# per airline+route), and the domestic true-base oracle rewrite ("true_base").
# "route_tax" (another airline's same-route tax) stays an estimate ('~').
_BDFARE_SOLID_BASES = {"market", "exact", "airline_route_tax", "true_base"}


def _market_base_index(row_lists: list[tuple[str, list[dict[str, Any]]]]) -> dict[tuple, tuple]:
    """fare_match_key -> (base_fare, source) from solid B2B sources (Amy, USBA
    FT-B2B). The same flight at the same gross fare is the same published fare,
    so its base is authoritative — BDFare's search list carries no base at all
    and its own Fare Summary is cross-checked against this."""
    index: dict[tuple, tuple] = {}
    for source, rows in row_lists:
        for r in rows:
            base = r.get("base_fare") or r.get("base_fare_bdt")
            gross = r.get("tot_fare") or r.get("gross_total_bdt")
            dep = str(r.get("departure") or "")
            if not base or not gross or len(dep) < 16:
                continue
            try:
                dt = datetime.fromisoformat(dep.replace(" ", "T"))
            except ValueError:
                continue
            key = bdfare_har.fare_match_key(
                r.get("airline", ""), r.get("origin", ""), r.get("destination", ""),
                dt.day, dt.strftime("%b"), dt.strftime("%H:%M"), gross)
            index.setdefault(key, (float(base), source))
    return index


def collect_bdfare(har_path: str, true_base=None,
                   base_index: Optional[dict[tuple, tuple]] = None) -> dict[tuple[str, str], str]:
    return _bdfare_cells(_parsed(bdfare_har.parse_commissions, har_path, base_index=base_index),
                         true_base)


def _bdfare_cells(parsed_rows: list[dict[str, Any]], true_base=None,
                  verbose: bool = True) -> dict[tuple[str, str], str]:
    rows = [dict(r) for r in parsed_rows]
    if true_base is not None:
        # Unified model: agent discount = (actual market gross - agentAmount) / actual base
        # (the agent's discount off the public price, consistent with every other channel).
        # DROP unresolvable domestic rows so they can't win summarize()'s max(); intl offers
        # pass through unchanged (no domestic true base).
        kept = []
        for r in rows:
            if not r["domestic"]:
                kept.append(r)
                continue
            pct, _g, _b = true_base.discount(r["airline"], r["gross_bdt"], r["agent_bdt"])
            if pct is None:
                continue
            r["commission_pct"] = pct
            r["base_source"] = "true_base"   # oracle-normalized = solid, no '~'
            kept.append(r)
        rows = kept
    summary = bdfare_har.summarize_commissions(rows)
    # Provenance lines belong to the summary run log once, not once per route.
    for (rt, airline), cell in (sorted(summary.items()) if verbose else []):
        if cell.get("n_offers", 1) > 1 and cell.get("pct_max") != cell.get("value"):
            # Provenance for the run log: which fare the cell reflects, and the
            # spread across the other (usually premium) offers in the capture.
            print(f"BDFare {airline} {rt}: {cell['value']}% from the cheapest offer "
                  f"({cell.get('offer_route')} gross {cell.get('offer_gross_bdt'):,}) - "
                  f"{cell['n_offers']} offers ranged "
                  f"{cell.get('pct_min')}-{cell.get('pct_max')}%")
        if cell.get("base_source") not in _BDFARE_SOLID_BASES:
            # An estimated base misstates airlines whose tax share differs from
            # the assumed ratio (AI showed 5.74% when the true figure was 7.49%).
            print(f"BDFare {airline} {rt}: ~{cell['value']}% uses an ESTIMATED base "
                  f"({cell.get('base_source')}) — capture the same flight on Amy/USBA, "
                  f"or open Flight Details -> Fare Summary on {airline}'s cheapest fare, "
                  f"for the exact %")
    # Estimated bases render as '~x.x' — never presented as solid numbers.
    return {key: (("" if cell.get("base_source") in _BDFARE_SOLID_BASES else "~")
                  + _fmt(cell["value"]))
            for key, cell in summary.items()}


def _collect_amy_rows(rows: list[dict[str, Any]]) -> dict[tuple[str, str], str]:
    # representative per (airline, route_type) = cheapest fare (min net_pay)
    best: dict[tuple[str, str], dict[str, Any]] = {}
    for r in rows:
        rt = _route_type(r["origin"], r["destination"])
        key = (rt, r["airline"])
        if key not in best or r["net_pay"] < best[key]["net_pay"]:
            best[key] = r

    def _cell(r: dict[str, Any]) -> str:
        fee = r.get("conv_fee_pct") or 0
        return _fmt(r["commission_pct"]) + (f"({_fmt(fee)}% fee)" if fee else "")

    return {key: _cell(r) for key, r in best.items()}


def collect_amy(har_path: str) -> dict[tuple[str, str], str]:
    return _collect_amy_rows(amyweb.parse_agent_har(har_path))


# --- grid assembly + rendering ----------------------------------------------------------

def _oracle_from_rows(ft_b2b_rows: list[dict[str, Any]],
                      b2c_rows: list[dict[str, Any]]):
    """Domestic true-base oracle from ALREADY-PARSED rows, plus a health summary.

    OFFLINE-FIRST: the FT B2B HAR rows alone are enough (no network); the live B2C
    rows only enrich coverage. Returns (TrueBase, health) where health =
    {source: ft_b2b_har|live_b2c|ft_b2b_har+live_b2c|none, airlines_covered,
    sample_count} — callers must treat source=="none" as NOT normalized.
    """
    from modules import true_base as tb_mod
    tb = tb_mod.build_from_rows(ft_b2b_rows=ft_b2b_rows, ft_b2c_rows=b2c_rows)

    def _dom_points(rows: list[dict[str, Any]]) -> int:
        return sum(1 for r in rows
                   if tb_mod.is_domestic(str(r.get("origin", "")), str(r.get("destination", ""))))

    b2b_pts, b2c_pts = _dom_points(ft_b2b_rows), _dom_points(b2c_rows)
    if tb.is_empty():
        source = "none"
    elif b2b_pts and b2c_pts:
        source = "ft_b2b_har+live_b2c"
    elif b2b_pts:
        source = "ft_b2b_har"
    else:
        source = "live_b2c"
    health = {
        "source": source,
        "airlines_covered": sorted(tb.by_gross),
        "sample_count": sum(len(g) for g in tb.by_gross.values()),
    }
    return tb, health


def _build_true_base(firsttrip_b2b_hars: Optional[list[str]],
                     routes: list[tuple[str, str, Optional[str]]], date: Optional[str]):
    """Convenience oracle builder from paths/routes (parses + fetches itself).
    NOTE: build_report() does NOT use this — it parses/fetches once and shares the
    rows with the collectors via _oracle_from_rows() (no double work)."""
    ft_rows: list[dict[str, Any]] = []
    for h in (firsttrip_b2b_hars or []):
        ft_rows += firsttrip.parse_b2b_commissions(h)
    b2c_rows = [r for rows in _fetch_firsttrip_b2c(routes, date).values() for r in rows]
    tb, _health = _oracle_from_rows(ft_rows, b2c_rows)
    return tb


def _merge_cells(dicts: list[dict[tuple[str, str], str]]) -> dict[tuple[str, str], str]:
    """Union cells from several HARs of one channel; first non-empty value per key wins.
    Lets short, eviction-safe captures be combined into full coverage."""
    merged: dict[tuple[str, str], str] = {}
    for d in dicts:
        for key, val in d.items():
            if val and key not in merged:
                merged[key] = val
    return merged


def _apply_manual_overrides(channel_cells: dict[str, dict[tuple[str, str], str]],
                            sources: dict[str, str],
                            overrides: dict[str, Any]) -> None:
    """Set explicit cell values for channels that can't be captured (e.g. ShareTrip
    when the live/HAR search fails). Shape: {row_label: {DOM|INTL: {airline: "value"}}}.
    Manual values are authoritative for the cells they name; other cells are untouched."""
    for label, rt_map in overrides.items():
        if label.startswith("_") or not isinstance(rt_map, dict):
            continue  # skip metadata keys like "_comment"
        cell_map = channel_cells.setdefault(label, {})
        n = 0
        for rt, air_map in (rt_map or {}).items():
            rt = rt.upper()
            for airline, text in (air_map or {}).items():
                if text in (None, ""):
                    continue
                cell_map[(rt, airline.upper())] = str(text)
                n += 1
        if n:
            existing = sources.get(label)
            tag = f"manual: {n} cell(s)"
            sources[label] = f"{existing} | {tag}" if existing else tag


def build_report(date: Optional[str], routes: list[tuple[str, str, Optional[str]]],
                 *args: Any, **kwargs: Any) -> dict[str, Any]:
    """Build the report (summary grids + per-route blocks). Parsed HAR rows are
    memoized for THIS run only, so the per-route view re-cuts them without re-reading
    any file; the memo is always cleared, even when a run fails."""
    global _PARSE_MEMO
    _PARSE_MEMO = {}
    har_io.reset_salvaged()
    try:
        report = _build_report(date, routes, *args, **kwargs)
    finally:
        _PARSE_MEMO = None
    # HARs the browser didn't finish saving: their complete requests were used,
    # so the run worked, but the user must know the file was incomplete.
    report["har_salvaged"] = [har_io.salvage_note(path, kept, cut_off) for path, (kept, cut_off)
                              in har_io.salvaged_files().items()]
    for note in report["har_salvaged"]:
        print(f"  ! {note}")
    return report


def _build_report(date: Optional[str], routes: list[tuple[str, str, Optional[str]]],
                  gozayaan_hars: Optional[list[str]] = None, amy_hars: Optional[list[str]] = None,
                  firsttrip_b2b_hars: Optional[list[str]] = None,
                  sharetrip_hars: Optional[list[str]] = None,
                  akij_hars: Optional[list[str]] = None,
                  bdfare_hars: Optional[list[str]] = None,
                  firsttrip_b2c_hars: Optional[list[str]] = None,
                  manual_overrides: Optional[dict[str, Any]] = None,
                  use_true_base: bool = True,
                  run_dt: Optional[datetime] = None,
                  progress=None) -> dict[str, Any]:
    """progress(label, units=1) is called once per FirstTrip route and once per HAR
    file read (ShareTrip: once per file, after its combined parse), then once for the
    route view - so a caller that counts those up front gets an exact bar."""
    def _tick(label: str, units: int = 1) -> None:
        if progress:
            try:
                progress(label, units)
            except Exception:  # noqa: BLE001 — a display hook must never break a run
                pass

    channel_cells: dict[str, dict[tuple[str, str], str]] = {}
    sources: dict[str, str] = {}

    # Parse each FT B2B HAR ONCE and live-fetch each FT B2C route ONCE; the rows feed
    # BOTH the true-base oracle and the channel collectors (no double parse/fetch —
    # a full HAR parse and a live fetch each used to run twice per report).
    # A truncated/corrupt FT B2B HAR is skipped with a warning, never fatal.
    # Every HAR that couldn't be read at all, with the reason (shown as a warning).
    unreadable: list[str] = []
    ft_b2b_rows_per_har = []
    for h in (firsttrip_b2b_hars or []):
        _tick(f"Reading {Path(h).name}")
        try:
            ft_b2b_rows_per_har.append(firsttrip.parse_b2b_commissions(h))
        except Exception as exc:  # noqa: BLE001 — surfaced in the run log
            print(f"  ! FT B2B HAR {Path(h).name} skipped: {exc}")
            unreadable.append(_unreadable_note(h, exc))
    b2c_rows_by_route = (_fetch_firsttrip_b2c(routes, date, progress=_tick)
                         if routes else {})

    # Amy rows parsed once too: they feed the Amy cells AND the market base index
    # BDFare borrows exact base fares from (same flight+date+time+gross).
    amy_rows_by_path: dict[str, list[dict[str, Any]]] = {}
    for h in (amy_hars or []):
        try:
            amy_rows_by_path[h] = amyweb.parse_agent_har(h)
        except Exception:   # noqa: BLE001 — add() replays per-file errors below
            pass
    base_index = _market_base_index(
        [("Amy", rows) for rows in amy_rows_by_path.values()]
        + [("USBA FT-B2B", rows) for rows in ft_b2b_rows_per_har])

    # FT B2C HAR FAILSAFE: when the live fetch is blocked (offline/CF-challenged)
    # or wasn't configured, a saved b2c-api.firsttrip.com search HAR supplies the
    # same rows. Live wins per route; the HAR only fills routes live didn't cover.
    b2c_har_used: list[str] = []
    # Why each FT B2C HAR gave no flights — shown to the user, since for anyone
    # without live search the HAR is FirstTrip B2C's only source.
    b2c_har_notes: list[str] = []
    b2c_har_failed = 0
    if firsttrip_b2c_hars:
        live_covered = {(o, d) for (o, d, _dt), rws in b2c_rows_by_route.items() if rws}
        for h in firsttrip_b2c_hars:
            _tick(f"Reading {Path(h).name}")
            try:
                har_rows = firsttrip.parse_b2c_har(h)
            except Exception as exc:  # noqa: BLE001
                print(f"  ! FT B2C HAR {Path(h).name}: {exc}")
                b2c_har_notes.append(_unreadable_note(h, exc))
                b2c_har_failed += 1
                continue
            if not har_rows:
                why = _describe_empty_b2c_har(h)
                print(f"  ! FT B2C HAR {Path(h).name}: {why}")
                b2c_har_notes.append(f"{Path(h).name}: {why}")
                continue
            groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for r in har_rows:
                groups.setdefault((r["origin"], r["destination"]), []).append(r)
            added = 0
            for (o, d), rws in groups.items():
                if (o, d) not in live_covered:
                    # UNION across multiple failsafe HARs for the same route, don't
                    # overwrite — a second B2C HAR should add coverage, not replace it.
                    b2c_rows_by_route.setdefault((o, d, "har"), []).extend(rws)
                    added += len(rws)
            if added:
                b2c_har_used.append(Path(h).name)
                print(f"  FT B2C failsafe: {added} offers from {Path(h).name}")

    # True-base oracle: BDFare/AKIJ domestic cells get recomputed on the canonical base
    # so the grid shows the ACTUAL % (on by default; --no-true-base opts out). Built
    # OFFLINE-FIRST from the FT B2B HAR rows; live B2C rows only enrich coverage. If
    # no exact-base source exists, fall back to each channel's own base rather than
    # blanking cells — and record it in report["true_base"] / report["normalized"].
    tb_health: dict[str, Any] = {"source": "disabled", "airlines_covered": [], "sample_count": 0}
    true_base = None
    if use_true_base:
        oracle, tb_health = _oracle_from_rows(
            [r for rows in ft_b2b_rows_per_har for r in rows],
            [r for rows in b2c_rows_by_route.values() for r in rows])
        if tb_health["source"] == "none":
            if bdfare_hars or akij_hars:   # only they get re-based; otherwise it's noise
                print("  ! true-base: no exact-base source (FT B2B HAR / domestic route) — "
                      "BDFare/AKIJ kept on their own base (NOT normalized)")
        else:
            true_base = oracle
    tb_tag = "  [true-base]" if true_base is not None else ""

    # Per-channel capture status: "ok" | "captured_but_empty" (a HAR was provided but
    # parsed to zero cells — e.g. the ShareTrip body-eviction trap) | "parse_failed"
    # (a HAR raised, e.g. a truncated DevTools export) | "manual" | "not_attempted".
    channel_status: dict[str, str] = {}

    def add(label: str, hars: Optional[list[str]], collector, prefix: str) -> None:
        if not hars:
            return
        # Isolate each HAR: one corrupt/truncated export must not kill the whole run
        # (the FT B2C paths already do this). Partial results from the others still
        # merge, and the failure is surfaced via channel_status + the run log.
        parsed, failed = [], []
        for h in hars:
            _tick(f"Reading {Path(h).name}")
            try:
                parsed.append(collector(h))
            except Exception as exc:  # noqa: BLE001
                failed.append(Path(h).name)
                print(f"  ! {label}: could not parse {Path(h).name}: {exc}")
                unreadable.append(_unreadable_note(h, exc))
        channel_cells[label] = _merge_cells(parsed)
        sources[label] = f"{prefix}: {', '.join(Path(h).name for h in hars)}"
        if channel_cells[label]:
            channel_status[label] = "ok"
        elif failed:
            channel_status[label] = "parse_failed"
        else:
            channel_status[label] = "captured_but_empty"

    add("AKIJ AIR-B2B", akij_hars,
        lambda h: collect_akij(h, "realized_discount_pct", true_base), "HAR")
    add("BDFare", bdfare_hars, lambda h: collect_bdfare(h, true_base, base_index), "HAR")
    if true_base is not None:
        for lbl in ("AKIJ AIR-B2B", "BDFare"):
            if lbl in sources:
                sources[lbl] += tb_tag
    if ft_b2b_rows_per_har:
        channel_cells["USBA OTA B2B"] = _merge_cells(
            [_collect_firsttrip_b2b_rows(rows) for rows in ft_b2b_rows_per_har])
        sources["USBA OTA B2B"] = ("FT-B2B HAR: "
                                   + ", ".join(Path(h).name for h in firsttrip_b2b_hars))
        channel_status["USBA OTA B2B"] = ("ok" if channel_cells["USBA OTA B2B"]
                                          else "captured_but_empty")
    if sharetrip_hars:
        # Whole-list (not per-file) so a booking capture's uniform card special can
        # enrich a separate search capture's airlines — search + one booking covers all.
        _tick(f"Reading ShareTrip ({len(sharetrip_hars)} file(s))", 0)
        channel_cells["ShareTrip-B2C"] = collect_sharetrip_b2c(sharetrip_hars, unreadable)
        _tick(f"Read ShareTrip ({len(sharetrip_hars)} file(s))", len(sharetrip_hars))
        sources["ShareTrip-B2C"] = "HAR: " + ", ".join(Path(h).name for h in sharetrip_hars)
        channel_status["ShareTrip-B2C"] = ("ok" if channel_cells["ShareTrip-B2C"]
                                           else "captured_but_empty")
    add("Go Zayaan", gozayaan_hars, collect_gozayaan, "HAR")
    add("Amy", amy_hars,
        lambda h: _collect_amy_rows(amy_rows_by_path[h])
        if h in amy_rows_by_path else collect_amy(h), "HAR")

    ft_catalog = _firsttrip_catalog(firsttrip_b2c_hars, b2c_rows_by_route if routes else None)
    _remember("ft_catalog", "all", ft_catalog)
    b2c_fees: dict[str, Any] = {}
    if routes or b2c_rows_by_route:
        # FT B2C convenience fee (payment-step, gateway-dependent) from the captured FT
        # booking HAR — search page's GetActivePaymentGateway OR booking page's
        # GetPaymentMethodList: common = cheapest gateway, card = cheapest card gateway.
        gws: list[dict[str, Any]] = []
        for h in (firsttrip_b2b_hars or []) + (firsttrip_b2c_hars or []):
            gws += firsttrip.parse_b2c_gateways(h)
        fees = firsttrip.b2c_gateway_fees(gws)
        b2c_fees = fees
        channel_cells["Firsttrip-B2C"] = _collect_firsttrip_b2c_rows(
            b2c_rows_by_route, fees.get("common"), fees.get("card"), ft_catalog)
        parts = []
        if routes:
            parts.append(f"live: {len(routes)} route(s)")
        if b2c_har_used:
            parts.append(f"HAR failsafe: {', '.join(b2c_har_used)}")
        sources["Firsttrip-B2C"] = " | ".join(parts)
        channel_status["Firsttrip-B2C"] = ("ok" if channel_cells["Firsttrip-B2C"]
                                           else "captured_but_empty")
    elif firsttrip_b2c_hars:
        # HAR only (no live routes) and it gave no flights: name the channel, or it
        # disappears from the run with no reason given.
        sources["Firsttrip-B2C"] = "HAR: " + ", ".join(Path(h).name for h in firsttrip_b2c_hars)
        channel_status["Firsttrip-B2C"] = (
            "parse_failed" if b2c_har_failed == len(firsttrip_b2c_hars)
            else "captured_but_empty")

    if manual_overrides:
        _apply_manual_overrides(channel_cells, sources, manual_overrides)
        for label, rt_map in manual_overrides.items():
            if not label.startswith("_") and isinstance(rt_map, dict) \
                    and channel_status.get(label) in (None, "captured_but_empty"):
                channel_status[label] = "manual"
    for label, _kind in ROW_ORDER:
        if _kind != "sep":
            channel_status.setdefault(label, "not_attempted")

    # which airlines actually appear, per route_type
    present = {"DOM": set(), "INTL": set()}
    for cells in channel_cells.values():
        for (rt, airline) in cells:
            present[rt].add(airline)

    def columns(rt: str, base: list[str]) -> list[str]:
        extras = sorted(a for a in present[rt] if a not in base)
        return [a for a in base if a in present[rt]] + extras

    grids = {}
    for rt, base in (("DOM", DOM_COLUMNS), ("INTL", INTL_COLUMNS)):
        cols = columns(rt, base)
        rows = []
        for label, kind in ROW_ORDER:
            if kind == "sep":
                rows.append({"label": "__sep__", "kind": "sep", "cells": {}})
                continue
            cells = channel_cells.get(label, {})
            rows.append({
                "label": label, "kind": kind,
                "cells": {a: cells.get((rt, a), "") for a in cols},
            })
        grids[rt] = {"columns": cols, "rows": rows}

    # Per-route view: the same cell rules on each route's rows (see by_route.py).
    # Built after the summary so it can never alter it. Manual overrides are keyed
    # by market, not route, so they stay summary-only.
    _tick("Building the per-route view")
    from . import by_route
    route_blocks = by_route.highlighted(by_route.route_blocks(by_route.route_table(
        true_base=true_base, base_index=base_index,
        akij_hars=akij_hars, bdfare_hars=bdfare_hars,
        ft_b2b_rows_per_har=ft_b2b_rows_per_har,
        sharetrip_hars=sharetrip_hars, gozayaan_hars=gozayaan_hars,
        amy_rows=[r for rows in amy_rows_by_path.values() for r in rows],
        b2c_rows_by_route=b2c_rows_by_route, b2c_fees=b2c_fees)))
    # Every promo code seen, not just each cell's winner (see all_codes.py).
    from . import all_codes
    codes = all_codes.collect(sharetrip_hars=sharetrip_hars, gozayaan_hars=gozayaan_hars,
                              b2c_rows_by_route=b2c_rows_by_route, b2c_fees=b2c_fees)

    now = run_dt or datetime.now()
    return {
        "generated_at": now.isoformat(),
        "report_date": now.strftime("%d/%m/%Y"),   # report run date (header), not a travel date
        "report_time": now.strftime("%H%M"),
        "default_date": date,                       # default travel date for live FT B2C, if any
        "routes": [f"{o}-{d}" + (f"@{dt}" if dt else "") for o, d, dt in routes],
        "sources": sources,
        "true_base": tb_health,                     # oracle health: source/coverage
        "normalized": true_base is not None,        # False => BDFare/AKIJ on their own base
        "channel_status": channel_status,           # ok|captured_but_empty|manual|not_attempted
        "grids": grids,
        "by_route": route_blocks,                   # per-route blocks (local view only)
        "all_codes": codes,                         # every promo code seen (local view only)
        # FirstTrip fares seen but no payment-page offer list: wallet/card coupons unknown
        "ft_offer_list_missing": bool(b2c_rows_by_route) and not ft_catalog.get("answered"),
        # "MARKET|AIRLINE" whose offer list FirstTrip answered (live or a payment-page HAR):
        # their empty wallet/card cells are a real 0, others' are "not captured"
        "ft_offer_answered": sorted(f"{m}|{a}" for m, a in ft_catalog.get("answered") or []),
        "ft_offer_failed": [f"{a} ({m}): {why}" for m, a, why in ft_catalog.get("failed") or []],
        # each FT B2C HAR that gave no flights, with the reason (shown as a warning)
        "ft_b2c_har_notes": b2c_har_notes,
        # other HARs that couldn't be read at all, with the reason (shown as a warning)
        "har_unreadable": unreadable,
        # telco partners listed but some operators' rates not captured (needs a verified number)
        "ft_telco_uncaptured": any(
            name not in {p["operator"] for p in ft_catalog.get("perk_offers") or [] if p["market"] == m}
            for m, names in (ft_catalog.get("perks") or {}).items() for name in names),
    }


def render_console(report: dict[str, Any]) -> None:
    print("\n" + "=" * 70)
    print(f"OTA DISCOUNT GRID   {report['report_date']} / {report['report_time']}hrs")
    print("=" * 70)
    for ch, src in report["sources"].items():
        print(f"  {ch:<16} {src}")
    if report.get("true_base", {}).get("source") == "none":
        print("  !! NOT NORMALIZED: no exact-base source — BDFare/AKIJ shown on their own base")

    for rt, title in (("DOM", "DOMESTIC"), ("INTL", "INTERNATIONAL")):
        grid = report["grids"][rt]
        cols = grid["columns"]
        if not cols:
            continue
        w = 16
        print(f"\n{title}")
        header = f"{'OTA':<18}" + "".join(f"{c:>{w}}" for c in cols)
        print(header)
        print("-" * len(header))
        for row in grid["rows"]:
            if row["kind"] == "sep":
                print("." * len(header))
                continue
            line = f"{row['label']:<18}" + "".join(f"{row['cells'][c] or '-':>{w}}" for c in cols)
            print(line)
    print("=" * 70)


def _sidebyside_table(report: dict[str, Any]) -> list[list[str]]:
    """The INTERNATIONAL (left) / DOMESTIC (right) table as a list of row-lists.

    One blank spacer column between the two blocks, sharing the OTA row labels.
    Shared by the CSV and XLSX writers so both stay identical. Separator rows
    are returned as an empty list (`[]`).
    """
    stamp_label = f"{report['report_date']}"
    time_label = f"{report['report_time']}hrs"
    intl = report["grids"]["INTL"]
    dom = report["grids"]["DOM"]
    intl_cols, dom_cols = intl["columns"], dom["columns"]
    intl_rows = {r["label"]: r for r in intl["rows"]}
    dom_rows = {r["label"]: r for r in dom["rows"]}

    table: list[list[str]] = []
    table.append([f"{stamp_label} (INTERNATIONAL)/ {time_label}"] + [""] * len(intl_cols)
                 + [""] + [f"{stamp_label} (DOMESTIC)/ {time_label}"] + [""] * len(dom_cols))
    table.append(["OTA"] + intl_cols + [""] + ["OTA"] + dom_cols)
    for label, kind in ROW_ORDER:
        if kind == "sep":
            table.append([])
            continue
        intl_cells = intl_rows.get(label, {}).get("cells", {})
        dom_cells = dom_rows.get(label, {}).get("cells", {})
        table.append([label] + [intl_cells.get(c, "") for c in intl_cols]
                     + [""] + [label] + [dom_cells.get(c, "") for c in dom_cols])
    return table


def write_outputs(report: dict[str, Any], out_dir: Path, stamp: str) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    base = f"ota_discount_grid_{stamp}"
    paths = []

    json_path = out_dir / f"{base}.json"
    json_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    paths.append(json_path)

    csv_path = out_dir / f"{base}.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        for row in _sidebyside_table(report):
            w.writerow(row)
    paths.append(csv_path)
    return paths


def _sheet_name(report: dict[str, Any]) -> str:
    """Daily sheet name in the manual report's 'DD Month' convention (e.g. '29 June')."""
    run = datetime.strptime(report["report_date"], "%d/%m/%Y")
    return run.strftime("%d %B")


# Best-discount highlight palette (per airline column, within each B2B / B2C block).
# Highlight palette — fill + text colour (professional, high-contrast; Excel Good/Neutral/Bad style).
HL_GREEN, HL_GREEN_TX = "C6EFCE", "006100"   # best per airline
HL_BLUE, HL_BLUE_TX = "DDEBF7", "1F4E79"     # second
HL_RED, HL_RED_TX = "FFC7CE", "9C0006"       # changed vs the previous report
HDR_BG, HDR_TX = "1F4E79", "FFFFFF"          # header band (navy)
BEST_BG, BEST_TX = "1F2937", "FFFFFF"        # "Best" summary row (slate)
LEGEND = "Green = Best   ·   Blue = 2nd   ·   Red = Change"
# BEST_SHORT (short OTA labels for the "Best" row) now lives in discount_engine.highlight.


def _find_prev_sheet(wb, today_name: str, year: int):
    """The existing sheet with the latest 'DD Month' date strictly before today's
    (for the Red=Change diff). Returns a worksheet or None."""
    def parse(n: str):
        try:
            return datetime.strptime(f"{n} {year}", "%d %B %Y").date()
        except ValueError:
            return None
    today = parse(today_name)
    if today is None:
        return None
    best_date = best_ws = None
    for name in wb.sheetnames:
        if name == today_name:
            continue
        d = parse(name)
        if d is not None and d < today and (best_date is None or d > best_date):
            best_date, best_ws = d, wb[name]
    return best_ws


def _read_prev_grid(ws) -> dict[tuple[str, str, str], float]:
    """Read a prior colored sheet into {(rt, ota_label, airline): fraction}."""
    grid: dict[tuple[str, str, str], float] = {}
    rt = None
    headers: list[str] = []
    for row in ws.iter_rows():
        a = row[0].value
        if isinstance(a, str) and "(INTERNATIONAL)" in a:
            rt, headers = "INTL", []
            continue
        if isinstance(a, str) and "(DOMESTIC)" in a:
            rt, headers = "DOM", []
            continue
        if isinstance(a, str) and a.strip() == "OTA":
            headers = [str(c.value).strip() if c.value is not None else "" for c in row]
            continue
        if rt and headers and isinstance(a, str) and a.strip():
            for ci in range(1, len(headers)):
                air = headers[ci]
                if not air:
                    continue
                v = row[ci].value if ci < len(row) else None
                if isinstance(v, (int, float)):
                    grid[(rt, a.strip(), air)] = float(v)
                elif isinstance(v, str):
                    n = _leading_number(v)   # coupon cells are text; rank by the common rate
                    if n is not None:
                        grid[(rt, a.strip(), air)] = n / 100.0
    return grid


def _write_grid_value(cell, raw: str, center) -> bool:
    """Set a grid cell's value with the shared formatting (plain rate -> 0.00% number;
    coupon text -> %-suffixed string). Returns True for a (taller) coupon cell."""
    raw = str(raw or "").strip()
    num = _leading_number(raw)
    if num is None:
        cell.value = raw or None
        return False
    if _fmt(num) == raw:
        cell.value, cell.number_format = num / 100.0, "0.00%"
        return False
    cell.value = re.sub(r"(?<![A-Za-z\d.])(\d+(?:\.\d+)?)(?![\d.%A-Za-z])", r"\1%", raw)
    cell.alignment = center
    return True


def _best_cell_text(b: Optional[dict[str, Any]]) -> Optional[str]:
    """Net, tier-aware Best cell: the universal (anyone) net rate, plus the card/loyalty
    net rate on a second line when it beats the universal one."""
    if not b:
        return None
    lines = [b["universal"]["display"]]
    g = b.get("gated")
    if g and g["net"] > b["universal"]["net"]:
        lines.append("card: " + g["display"])
    return "\n".join(lines)


def _render_report_sheet(ws, report: dict[str, Any],
                         prev_lookup: dict[tuple[str, str, str], float],
                         blocks: Optional[list[tuple[str, str]]] = None,
                         title_extra: Optional[dict[str, str]] = None) -> None:
    """Render the colored grid into a worksheet, coloring from compute_highlights().

    Layout matches the manual Commission.xlsx colored sheets: OTA names as ROWS,
    airlines as COLUMNS, INTERNATIONAL and DOMESTIC as stacked blocks, each with a
    merged title (date/time + legend), a navy header row, per-airline green/blue/red
    highlighting within each B2B / B2C group, and the slate "Best (net)" summary row.
    Coupon cells show BOTH the common and best-card rates in the cell itself.
    """
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    hl = compute_highlights(report, prev_lookup)

    cal = "Calibri"
    thin = Side(style="thin", color="BFBFBF")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    hdr_fill = PatternFill("solid", fgColor=HDR_BG)
    best_fill = PatternFill("solid", fgColor=BEST_BG)
    title_font = Font(name=cal, bold=True, size=11)
    head_font = Font(name=cal, bold=True, size=11, color=HDR_TX)
    label_font = Font(name=cal, bold=True, size=11)
    data_font = Font(name=cal, size=11)
    best_font = Font(name=cal, bold=True, size=11, color=BEST_TX)
    center = Alignment(horizontal="center", vertical="center", wrap_text=True)
    right = Alignment(horizontal="center", vertical="center")
    left = Alignment(horizontal="left", vertical="center")
    flag_style = {   # highlight flag -> (fill, font)
        "changed": (PatternFill("solid", fgColor=HL_RED), Font(name=cal, size=11, color=HL_RED_TX)),
        "highest": (PatternFill("solid", fgColor=HL_GREEN),
                    Font(name=cal, bold=True, size=11, color=HL_GREEN_TX)),
        "second": (PatternFill("solid", fgColor=HL_BLUE), Font(name=cal, size=11, color=HL_BLUE_TX)),
    }

    date_label = report["report_date"]
    time_label = f"{report['report_time']}hrs"
    max_cols = 1

    r = 1
    # Default: the summary's two market blocks. The by-route sheet passes one block
    # per route (keyed by route) so it shares this exact styling and Best row.
    for rt, name in (blocks or (("INTL", "INTERNATIONAL"), ("DOM", "DOMESTIC"))):
        grid = report.get("grids", {}).get(rt)   # tolerate single-block reports
        if not grid:
            continue
        cols = grid["columns"]
        if not cols:
            continue
        ncol = 1 + len(cols)
        max_cols = max(max_cols, ncol)
        rows_by_label = {row["label"]: row.get("cells", {}) for row in grid["rows"]}
        flags, best = hl[rt]["flags"], hl[rt]["best"]

        # Title row (merged across the block) with the legend.
        extra = (title_extra or {}).get(rt)
        tcell = ws.cell(r, 1, f"{date_label} ({name})/ {time_label}\n{LEGEND}"
                              + (f"\n{extra}" if extra else ""))
        tcell.font, tcell.alignment = title_font, center
        for ci in range(1, ncol + 1):
            ws.cell(r, ci).border = border
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncol)
        ws.row_dimensions[r].height = 45 if extra else 30
        r += 1

        # Header row (navy band): OTA + airline codes.
        ws.cell(r, 1, "OTA")
        for ci, airline in enumerate(cols, start=2):
            ws.cell(r, ci, airline)
        for ci in range(1, ncol + 1):
            c = ws.cell(r, ci)
            c.font, c.fill, c.alignment, c.border = head_font, hdr_fill, center, border
        r += 1

        # Data rows: values written here; fills/fonts come from the shared flags.
        # A row blank for every airline is dropped (and the B2B/B2C gap with it
        # when one side is empty); order is unchanged, and the red diff matches
        # rows by label, so dropping a row never shifts another's comparison.
        from .route_xlsx import visible_rows
        shown = visible_rows([{"label": lab, "kind": kind, "cells": rows_by_label.get(lab, {})}
                              for lab, kind in ROW_ORDER])
        for row in shown:
            label, kind = row["label"], row["kind"]
            if kind == "sep":
                r += 1
                continue
            cells = rows_by_label.get(label, {})
            lc = ws.cell(r, 1, label)
            lc.font, lc.alignment, lc.border = label_font, left, border
            has_coupon = False
            for ci, airline in enumerate(cols, start=2):
                raw = str(cells.get(airline, "") or "").strip()
                cell = ws.cell(r, ci)
                cell.font, cell.alignment, cell.border = data_font, right, border
                if _write_grid_value(cell, raw, center):
                    has_coupon = True
                style = flag_style.get(flags.get((label, airline)))
                if style:
                    cell.fill, cell.font = style
            if has_coupon:
                ws.row_dimensions[r].height = 30
            r += 1

        # "Best (net)" summary row (slate band): NET, tier-aware — the best rate anyone
        # gets, then the best card/loyalty rate on a second line when higher.
        blabel = ws.cell(r, 1, "Best (net)")
        blabel.font, blabel.fill, blabel.alignment, blabel.border = best_font, best_fill, left, border
        for ci, airline in enumerate(cols, start=2):
            cell = ws.cell(r, ci)
            cell.font, cell.fill, cell.alignment, cell.border = best_font, best_fill, center, border
            cell.value = _best_cell_text(best.get(airline))
        ws.row_dimensions[r].height = 30
        r += 3   # Best row + gap between the INTERNATIONAL and DOMESTIC blocks

    ws.column_dimensions["A"].width = 20
    for ci in range(2, max_cols + 1):
        ws.column_dimensions[get_column_letter(ci)].width = 12
    ws.freeze_panes = "B1"   # keep OTA labels visible when scrolling across airlines


def _render_transposed_sheet(ws, report: dict[str, Any],
                             prev_lookup: dict[tuple[str, str, str], float]) -> None:
    """Rotated layout: AIRLINES down the rows, OTA channels across the columns, with the
    winning OTA as the rightmost 'Best OTA' column. Same data as the main sheet, flipped."""
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    hl = compute_highlights(report, prev_lookup)
    cal = "Calibri"
    thin = Side(style="thin", color="BFBFBF")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    hdr_fill = PatternFill("solid", fgColor=HDR_BG)
    best_fill = PatternFill("solid", fgColor=BEST_BG)
    title_font = Font(name=cal, bold=True, size=11)
    head_font = Font(name=cal, bold=True, size=11, color=HDR_TX)
    label_font = Font(name=cal, bold=True, size=11)
    data_font = Font(name=cal, size=11)
    best_font = Font(name=cal, bold=True, size=11, color=BEST_TX)
    center = Alignment(horizontal="center", vertical="center", wrap_text=True)
    left = Alignment(horizontal="left", vertical="center")
    win_fill = PatternFill("solid", fgColor=HL_GREEN)
    win_font = Font(name=cal, bold=True, size=11, color=HL_GREEN_TX)
    changed_fill = PatternFill("solid", fgColor=HL_RED)
    changed_font = Font(name=cal, size=11, color=HL_RED_TX)

    date_label, time_label = report["report_date"], f"{report['report_time']}hrs"
    max_cols = 1
    r = 1
    for rt, name in (("INTL", "INTERNATIONAL"), ("DOM", "DOMESTIC")):
        grid = report.get("grids", {}).get(rt)
        if not grid or not grid["columns"]:
            continue
        airlines = grid["columns"]
        rows_by_label = {row["label"]: row.get("cells", {}) for row in grid["rows"]}
        # OTA columns with no data for any airline are dropped (the rotated twin of
        # dropping blank rows on the main sheet).
        channels = [lbl for lbl, kind in ROW_ORDER if kind != "sep" and lbl in rows_by_label
                    and any(str(v or "").strip() for v in rows_by_label[lbl].values())]
        flags, best = hl[rt]["flags"], hl[rt]["best"]
        ncol = 2 + len(channels)          # Airline + channels + Best OTA
        max_cols = max(max_cols, ncol)

        tcell = ws.cell(r, 1, f"{date_label} ({name})/ {time_label}\n{LEGEND}")
        tcell.font, tcell.alignment = title_font, center
        for ci in range(1, ncol + 1):
            ws.cell(r, ci).border = border
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncol)
        ws.row_dimensions[r].height = 30
        r += 1

        for ci, head in enumerate(["Airline", *channels, "Best OTA"], start=1):
            c = ws.cell(r, ci, head)
            c.font, c.fill, c.alignment, c.border = head_font, hdr_fill, center, border
        r += 1

        for airline in airlines:
            wc = ws.cell(r, 1, airline)
            wc.font, wc.alignment, wc.border = label_font, center, border
            win_channel = (best.get(airline) or {}).get("channel")
            has_coupon = False
            for ci, ch in enumerate(channels, start=2):
                raw = str(rows_by_label[ch].get(airline, "") or "").strip()
                cell = ws.cell(r, ci)
                cell.font, cell.alignment, cell.border = data_font, center, border
                if _write_grid_value(cell, raw, center):
                    has_coupon = True
                if flags.get((ch, airline)) == "changed":
                    cell.fill, cell.font = changed_fill, changed_font
                elif ch == win_channel and raw:
                    cell.fill, cell.font = win_fill, win_font
            bcell = ws.cell(r, 2 + len(channels))
            bcell.font, bcell.fill, bcell.alignment, bcell.border = best_font, best_fill, center, border
            bcell.value = _best_cell_text(best.get(airline))
            if has_coupon:
                ws.row_dimensions[r].height = 28
            r += 1
        r += 2

    ws.column_dimensions["A"].width = 10
    for ci in range(2, max_cols):
        ws.column_dimensions[get_column_letter(ci)].width = 22
    ws.column_dimensions[get_column_letter(max_cols)].width = 16   # Best OTA
    ws.freeze_panes = "B1"


DETAIL_HEADERS = ["Airline", "OTA", "Common %", "Offer / method", "Conv. fee",
                  "Card %", "Card / loyalty", "Card fee", "Capped", "Best net %"]
DETAIL_WIDTHS = [9, 15, 10, 18, 9, 9, 18, 9, 9, 11]


def _detail_styles() -> dict[str, Any]:
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    cal = "Calibri"
    thin = Side(style="thin", color="BFBFBF")
    return {"border": Border(left=thin, right=thin, top=thin, bottom=thin),
            "hdr_fill": PatternFill("solid", fgColor=HDR_BG),
            "band_fill": PatternFill("solid", fgColor=HL_BLUE),
            "head": Font(name=cal, bold=True, size=11, color=HDR_TX),
            "title": Font(name=cal, bold=True, size=11),
            "band": Font(name=cal, bold=True, size=11, color=HL_BLUE_TX),
            "section": Font(name=cal, bold=True, size=12, color=HDR_BG),
            "note": Font(name=cal, italic=True, size=10, color="7F7F7F"),
            "label": Font(name=cal, bold=True, size=11),
            "data": Font(name=cal, size=11),
            "center": Alignment(horizontal="center", vertical="center", wrap_text=True),
            "left": Alignment(horizontal="left", vertical="center")}


def _detail_header(ws, r: int, st: dict[str, Any]) -> int:
    for ci, h in enumerate(DETAIL_HEADERS, start=1):
        c = ws.cell(r, ci, h)
        c.font, c.fill, c.alignment, c.border = st["head"], st["hdr_fill"], st["center"], st["border"]
    return r + 1


def _detail_airline_rows(ws, r: int, airlines: list[str],
                         rows_by_label: dict[str, dict[str, Any]],
                         st: dict[str, Any]) -> int:
    """One row per airline x OTA with data: common rate + method + fee, the best
    card/loyalty special, and the best net. Shared by the daily detailed sheet and
    the per-route one, so both always show identical numbers. Returns the next row."""
    from .highlight import parse_cell_tiers

    channels = [lbl for lbl, kind in ROW_ORDER if kind != "sep" and lbl in rows_by_label]
    for airline in airlines:
        first = True
        for ch in channels:
            raw_cell = str(rows_by_label[ch].get(airline) or "").strip()
            tiers = parse_cell_tiers(raw_cell)
            if not tiers:
                continue
            common = tiers[0]
            special = max(tiers[1:], key=lambda x: x["net"]) if len(tiers) > 1 else None
            best_net = max(t["net"] for t in tiers)
            # base-derived discount %s inherit the main grid's '~' estimate marker
            # (BDFare/AKIJ estimated base) — never present an estimate as a solid number.
            is_est = raw_cell.startswith("~")
            def _pctv(p: float) -> Any:
                return f"~{p:g}%" if is_est else p / 100.0
            vals = [airline if first else "", ch,
                    _pctv(common["pct"]), common["label"] or "auto",
                    (common["fee_pct"] / 100.0) if common["fee_pct"] else "",
                    _pctv(special["pct"]) if special else "",
                    special["label"] if special else "",
                    (special["fee_pct"] / 100.0) if special and special["fee_pct"] else "",
                    "capped" if (special and special["capped"]) else "",
                    _pctv(best_net)]
            for ci, v in enumerate(vals, start=1):
                cell = ws.cell(r, ci, v if v != "" else None)
                cell.font = st["label"] if ci == 1 else st["data"]
                cell.alignment = st["left"] if ci in (1, 2, 4, 7) else st["center"]
                cell.border = st["border"]
                if isinstance(v, float):
                    cell.number_format = "0.00%"
            first = False
            r += 1
    return r


def _detail_widths(ws) -> None:
    from openpyxl.utils import get_column_letter
    for ci, w in enumerate(DETAIL_WIDTHS, start=1):
        ws.column_dimensions[get_column_letter(ci)].width = w


def _render_detailed_sheet(ws, report: dict[str, Any]) -> None:
    """Detailed breakdown: one row per airline x OTA, with the common discount, its
    coupon/method, the convenience fee, and the card/loyalty special split into their own
    columns (instead of the dense combined cell) — plus the net value used for ranking."""
    st = _detail_styles()
    date_label, time_label = report["report_date"], f"{report['report_time']}hrs"
    r = 1
    for rt, name in (("INTL", "INTERNATIONAL"), ("DOM", "DOMESTIC")):
        grid = report.get("grids", {}).get(rt)
        if not grid or not grid["columns"]:
            continue
        rows_by_label = {row["label"]: row.get("cells", {}) for row in grid["rows"]}
        t = ws.cell(r, 1, f"{date_label} ({name}) / {time_label} — detailed")
        t.font, t.alignment = st["title"], st["left"]
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=len(DETAIL_HEADERS))
        r = _detail_header(ws, r + 1, st)
        r = _detail_airline_rows(ws, r, grid["columns"], rows_by_label, st) + 1
    _detail_widths(ws)
    ws.freeze_panes = "A3"


def _render_detailed_by_route_sheet(ws, report: dict[str, Any]) -> None:
    """The detailed layout, grouped ROUTE first: a band per route (preferred routes
    first, ★), then that route's airlines with one row per OTA - same columns and
    numbers as the daily detailed sheet."""
    from .route_xlsx import _sections
    st = _detail_styles()
    ncol = len(DETAIL_HEADERS)
    t = ws.cell(1, 1, f"{report['report_date']} / {report['report_time']}hrs — detailed by route")
    t.font, t.alignment = st["title"], st["left"]
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=ncol)
    r = _detail_header(ws, 2, st) + 1
    for heading, section in _sections(report):
        if heading:
            ws.cell(r, 1, heading).font = st["section"]
            r += 1
            if heading.startswith("★") and report.get("preferred_missing"):
                ws.cell(r, 1, "Not captured yet: " + ", ".join(report["preferred_missing"])).font = st["note"]
                r += 1
        for b in section:
            market = "Domestic" if b["market"] == "DOM" else "International"
            band = ws.cell(r, 1, f"{b['route']} · {market}" + ("  ★" if b.get("preferred") else ""))
            band.font, band.alignment = st["band"], st["left"]
            for ci in range(1, ncol + 1):
                ws.cell(r, ci).fill = st["band_fill"]
                ws.cell(r, ci).border = st["border"]
            ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncol)
            rows_by_label = {row["label"]: row.get("cells", {})
                             for row in b["rows"] if row.get("kind") != "sep"}
            r = _detail_airline_rows(ws, r + 1, b["columns"], rows_by_label, st) + 1
    _detail_widths(ws)
    ws.freeze_panes = "A3"          # title + column headers stay visible
    # Printed: a long route (DXB: 18 airlines) runs over pages, so the column
    # headers repeat on each page; landscape, one page wide.
    ws.print_title_rows = "2:2"
    ws.page_setup.orientation = "landscape"
    ws.page_setup.fitToWidth, ws.page_setup.fitToHeight = 1, 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True


def _save_workbook(wb, xlsx_path: Path) -> Path:
    """Save; on a Windows Excel lock, write a timestamped sibling instead of dying."""
    try:
        wb.save(xlsx_path)
        return xlsx_path
    except PermissionError:
        fallback = xlsx_path.with_name(
            f"{xlsx_path.stem}_{datetime.now().strftime('%Y%m%d_%H%M%S')}{xlsx_path.suffix}")
        wb.save(fallback)
        print(f"  ! {xlsx_path.name} is open/locked — wrote {fallback.name} instead. "
              f"Close the workbook to let the daily sheet update in place.")
        return fallback


def write_xlsx(report: dict[str, Any], xlsx_path: Path) -> Path:
    """Append the colored daily sheet to one persistent (rolling) workbook.

    The red change-diff compares against the latest earlier 'DD Month' sheet in the
    SAME workbook (CLI/desktop rolling-file mode). Re-running the same day overwrites
    that day's sheet. For a standalone file diffed against a stored previous report,
    use write_single_sheet_xlsx().
    """
    try:
        from openpyxl import Workbook, load_workbook
    except ImportError as exc:  # pragma: no cover - dependency guard
        raise SystemExit(
            "openpyxl is required for the daily Excel sheet "
            "(`pip install openpyxl`), or pass --no-xlsx to skip."
        ) from exc

    xlsx_path.parent.mkdir(parents=True, exist_ok=True)
    if xlsx_path.exists():
        wb = load_workbook(xlsx_path)
    else:
        wb = Workbook()
        wb.remove(wb.active)

    sheet_name = _sheet_name(report)
    year = datetime.strptime(report["report_date"], "%d/%m/%Y").year
    prev_ws = _find_prev_sheet(wb, sheet_name, year)
    # _read_prev_grid returns fractions; the highlight flags work in percent units.
    prev_lookup = {k: v * 100 for k, v in _read_prev_grid(prev_ws).items()} \
        if prev_ws is not None else {}

    if sheet_name in wb.sheetnames:
        del wb[sheet_name]          # overwrite today's sheet on re-run
    ws = wb.create_sheet(title=sheet_name)
    note = _empty_capture_note(report)
    _render_report_sheet(ws, report, prev_lookup,
                         title_extra={"INTL": note, "DOM": note} if note else None)
    return _save_workbook(wb, xlsx_path)


def write_single_sheet_xlsx(report: dict[str, Any],
                            prev_report: Optional[dict[str, Any]],
                            xlsx_path: Path) -> Path:
    """One standalone workbook with just this report's sheet; the red change-diff
    comes from `prev_report` (the STORED previous report dict, e.g. from the backend)
    — never from other sheets. This is the server-regen / web-download writer."""
    try:
        from openpyxl import Workbook
    except ImportError as exc:  # pragma: no cover - dependency guard
        raise SystemExit("openpyxl is required for xlsx output.") from exc

    xlsx_path = Path(xlsx_path)
    xlsx_path.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook()
    wb.remove(wb.active)
    prev_lookup = prev_lookup_from_report(prev_report)
    # Three layouts in one download: OTA-rows (default), rotated airline-rows, and the
    # detailed tier/coupon/fee breakdown.
    note = _empty_capture_note(report)
    _render_report_sheet(wb.create_sheet(title=_sheet_name(report)), report, prev_lookup,
                         title_extra={"INTL": note, "DOM": note} if note else None)
    _render_transposed_sheet(
        wb.create_sheet(title=f"{_sheet_name(report)} (by airline)"), report, prev_lookup)
    _render_detailed_sheet(wb.create_sheet(title=f"{_sheet_name(report)} (detailed)"), report)
    if report.get("by_route"):
        # Excel caps sheet names at 31 characters; "30 September (detail by route)"
        # is the longest this can be (the earlier "(detailed by route)" was 32).
        _render_detailed_by_route_sheet(
            wb.create_sheet(title=f"{_sheet_name(report)} (detail by route)"), report)
    if report.get("all_codes"):
        # by type (one row per route x OTA x airline, discount types as columns), then the
        # one-row-per-code detail with caps, fees and offer text
        from . import all_codes, codes_by_type
        codes_by_type.write_sheet(wb.create_sheet(title=f"{_sheet_name(report)} (all codes)"), report)
        all_codes.write_sheet(wb.create_sheet(title=f"{_sheet_name(report)} (codes detail)"), report)
    too_long = [n for n in wb.sheetnames if len(n) > 31]
    if too_long:
        raise ValueError(f"Excel sheet name over 31 characters: {too_long}")
    # Local runs only: synced/stored reports carry no routes, so the website's
    # download keeps its three sheets.
    from .route_xlsx import add_route_sheets
    add_route_sheets(wb, report, _sheet_name(report))
    return _save_workbook(wb, xlsx_path)


def _empty_capture_note(report: dict[str, Any]) -> Optional[str]:
    """Blank rows are dropped from the sheets, so a capture that FAILED (captured but
    parsed to nothing) would vanish silently; name those channels instead."""
    empty = [lab for lab, st in (report.get("channel_status") or {}).items()
             if st in ("captured_but_empty", "parse_failed")]
    return ("Captured but no data (check these captures): " + ", ".join(empty)) if empty else None


# Substrings that identify which channel a HAR belongs to (first match wins).
HAR_SIGNATURES: list[tuple[str, str]] = [
    ("firsttrip_b2c", "b2c-api.firsttrip.com"),   # before b2b: hostname is specific
    ("firsttrip_b2b", "/api/Search/Progressive"),
    ("bdfare", "/bdfare-search/api/"),
    ("amy", "amyx.amybd.com"),
    ("akij", "akijair.com"),
    ("gozayaan", "/api/business_rules/get_discount_list/"),
    ("gozayaan", "production.gozayaan.com/api/flight"),
    ("sharetrip", "/flight/search/available-flights"),
    ("crane", "book-nac.crane.aero"),             # Nepal Airlines (fare tab only)
]

# Cap the content sniff: request URLs appear early in a HAR, and reading a 500 MB
# capture whole just to identify it was the original memory bug (review P0).
_SNIFF_BYTES = 4_000_000


# Filename hints take precedence (collector names files by channel; downloads are named by site).
FILENAME_HINTS: list[tuple[str, str]] = [
    ("akij", "akij"),
    ("bdfare", "bdfare"),
    ("gozayaan", "gozayaan"),
    ("gozayaan", "gozyaan"),
    ("gozayaan", "goz"),  # catch typos (gozyaaaan, gozaayan, …); no other channel filename has "goz"
    ("sharetrip", "sharetrip"),
    ("firsttrip_b2c", "b2c-api.firsttrip"),
    ("firsttrip_b2c", "firsttrip_b2c"),
    ("firsttrip_b2b", "booking.firsttrip"),
    ("firsttrip_b2b", "firsttrip_b2b"),
    ("amy", "amyweb"),
    ("amy", "amybd"),
    ("crane", "crane.aero"),
    ("crane", "book-nac"),
    ("crane", "nepal"),
]


def detect_channel(har_path: Path) -> Optional[str]:
    """Identify a HAR's channel by filename first, then by sniffing its content in
    _SNIFF_BYTES chunks (constant memory). A browser export of a whole site can open
    with megabytes of videos and scripts before the first API call (a FirstTrip
    payment-page capture did), so the scan goes past the head when it has to."""
    name = har_path.name.lower()
    for channel, hint in FILENAME_HINTS:
        if hint in name:
            return channel
    overlap = max(len(n) for _c, n in HAR_SIGNATURES)
    tail = ""
    try:
        with open(har_path, encoding="utf-8", errors="ignore") as f:
            while True:
                chunk = f.read(_SNIFF_BYTES)
                if not chunk:
                    return None
                text = tail + chunk
                for channel, needle in HAR_SIGNATURES:
                    if needle in text:
                        return channel
                tail = text[-overlap:]
    except OSError:
        return None


def auto_detect_hars(har_dir: Path) -> dict[str, list[str]]:
    """Map channel -> [har paths] for every .har in a folder (multiple per channel merge)."""
    found: dict[str, list[str]] = {}
    for har in sorted(har_dir.glob("*.har")):
        channel = detect_channel(har)
        if channel:
            found.setdefault(channel, []).append(str(har))
            print(f"  detected {channel:<14} <- {har.name}")
        else:
            print(f"  (unrecognized) {har.name}")
    return found


def _parse_routes(value: str) -> list[tuple[str, str, Optional[str]]]:
    """Parse 'ORIGIN-DEST' or 'ORIGIN-DEST@YYYY-MM-DD' (per-route date) entries."""
    routes = []
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        date = None
        if "@" in item:
            item, date = item.split("@", 1)
            date = date.strip() or None
        item = item.strip().upper()
        if "-" not in item:
            raise SystemExit(f"--routes entries must be ORIGIN-DEST[@DATE], got {item!r}")
        o, d = item.split("-", 1)
        routes.append((o, d, date))
    return routes
