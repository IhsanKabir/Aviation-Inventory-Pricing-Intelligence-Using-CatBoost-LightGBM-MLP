"""Schedule + Fare bridge for the desktop UI.

Kept out of backend.py (already at its size limit) and mixed into DesktopApi.
Every import of market_engine is deferred into the method that needs it, so the
app still starts instantly and a machine missing the extra engine degrades to
the discount tab rather than failing to launch.

The same sign-in wall as the discount run applies. These runs are NOT metered:
quota is tied to syncing a report, and a teammate checking a schedule should
never burn it.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Optional


def _bundled(rel: str) -> Optional[Path]:
    """Locate a file shipped with the app, in the exe bundle or the repo."""
    import sys
    roots = []
    meipass = getattr(sys, "_MEIPASS", None)
    if meipass:
        roots.append(Path(meipass))
    roots.append(Path(__file__).resolve().parents[1])
    for root in roots:
        candidate = root / rel
        if candidate.is_file():
            return candidate
    return None


def _airline_codes(values) -> list:
    """Airline codes from the page: 2-character, upper case, no repeats; anything
    else is dropped (the page only sends codes it was given)."""
    codes = (str(v).strip().upper() for v in (values or []))
    return list(dict.fromkeys(c for c in codes if len(c) == 2 and c.isalnum()))


def _cells(table, best: dict) -> list:
    """A fare table's cells as the page renders them."""
    return [{"route": c.route, "airline": c.airline, "flights": c.flights,
             "nonstop": c.nonstop, "dates": c.dates,
             "gross_low": c.gross_low, "gross_high": c.gross_high,
             "gross_avg": c.gross_avg, "base_low": c.base_low,
             "base_high": c.base_high, "base_avg": c.base_avg,
             "base_available": c.base_available, "base_derived": c.base_derived,
             "age_hours": round(c.age_hours, 1),
             "cheapest": best.get(c.route) == c.airline}
            for c in table.cells]


def _market_rates() -> tuple[dict, str]:
    """Today's market rates for the USD & Local sheet, and where they came from.
    Offline (or the feed down) -> ({}, ""): the sheet then asks for the rates
    rather than the export failing."""
    try:
        from modules import fx
        rates, day = fx.market_rates()
    except Exception:  # noqa: BLE001 — rates are a convenience; never block an export
        return {}, ""
    if not rates or not day:
        return {}, ""
    when = datetime.strptime(day, "%Y-%m-%d").strftime("%d %b %Y")
    return rates, f"the market rate of {when} (open.er-api.com)"


class MarketApiMixin:
    """Schedule and fare views over live sources."""

    #: A month is the usual ask; the ceiling stops a typo becoming hours of live
    #: queries. The estimate is shown before anything runs regardless.
    MARKET_MAX_DAYS = 62
    #: Longest round trip a run accepts (days between the flights).
    MARKET_MAX_STAY = 90

    # ------------------------------------------------------------------ helpers
    def _live_ok(self) -> bool:
        """The host app's admin check (DesktopApi._live_allowed). A bare host
        without one - the engine used on its own - keeps the old behaviour."""
        check = getattr(self, "_live_allowed", None)
        return bool(check()) if callable(check) else True

    #: Ceiling on extra live queries spent settling "?" days in one run.
    CONFIRM_MAX_QUERIES = 24

    def _settle_unsure(self, plan, timetable: list, first, last, har_all: list,
                       tracker=None) -> list:
        """Rows from the same weekday in nearby weeks, for every "?" day.

        Live sources (admin): through collect(), so the cache answers first and
        only missing dates are fetched, nearest week first, capped. HAR-only: the
        user's captures of that route on that weekday outside the range, in the
        same season. Returns [] when there is nothing to settle."""
        from market_engine import confirm
        from market_engine.collect import CollectPlan, collect

        targets = confirm.unsure_targets(timetable, first, last)
        if not targets:
            return []
        if tracker:
            tracker.note("Confirming '?' days from the same weekday in nearby weeks…")
        rows: list = []
        if plan.source_keys and self._live_ok():
            budget = self.CONFIRM_MAX_QUERIES // max(1, len(plan.source_keys))
            for (o, d), dates in targets.items():
                near = sorted(dates, key=lambda x: min(abs((x - last).days),
                                                       abs((first - x).days)))
                pick = near[:max(0, budget)]
                budget -= len(pick)
                if not pick:
                    break
                mini = CollectPlan(routes=[(o, d)], dates=pick, source_keys=plan.source_keys,
                                   cabin=plan.cabin, purpose="schedule", use_har=False)
                rows += collect(mini, self._market_cache(),
                                should_cancel=lambda: getattr(self, "_market_cancel", False)).rows
        for r in har_all:
            dates = targets.get((r.origin, r.destination))
            if (dates and r.departure_date and not first <= r.departure_date <= last
                    and any(r.departure_date.weekday() == t.weekday()
                            and confirm.season(r.departure_date) == confirm.season(t)
                            for t in dates)):
                rows.append(r)
        return rows

    def _market_cache(self):
        from desktop.backend import config_dir
        from market_engine.cache import CacheStore
        return CacheStore(config_dir() / "cache" / "market.sqlite")

    def route_presets(self) -> dict:
        """Preset route groups; the operator's own file wins over the bundled one."""
        from desktop.backend import config_dir
        candidates = (config_dir() / "route_presets.json",
                      _bundled("config/route_presets.json"))
        for path in candidates:
            try:
                if path and Path(path).is_file():
                    data = json.loads(Path(path).read_text(encoding="utf-8"))
                    return {k: v for k, v in data.items() if not str(k).startswith("_")}
            except (OSError, ValueError):
                continue
        return {}

    def market_state(self) -> dict:
        """What these tabs can offer on THIS machine.

        Capability travels with each source so the UI can grey one out with a
        reason, instead of running for minutes and then showing an empty table.
        """
        from market_engine import sources as S
        from market_engine.har import find_captures, find_hars
        # Live sources are admin-only and not listed at all for anyone else.
        available = S.live_available() if self._live_ok() else {}
        entries = [{"key": k, "label": s.label, "available": bool(available.get(k)),
                    "can_schedule": s.can_schedule, "can_fare": s.can_fare,
                    "note": s.note} for k, s in S.LIVE.items() if k in available]
        # Manual captures are one pseudo-source over the capture folder; which
        # channels inside it can answer is decided per file, and reported. Nepal
        # Airlines bookmarklet captures (*.crane.json) count here too, so a folder
        # with only those is not wrongly shown as empty.
        har_dir = (self._config.get("har_dir") or "") if hasattr(self, "_config") else ""
        count = (len(find_hars(Path(har_dir))) + len(find_captures(Path(har_dir)))) if har_dir else 0
        entries.append({
            "key": "har", "label": "Manual HAR captures", "available": count > 0,
            "can_schedule": True, "can_fare": True,
            "note": ("{} file(s) in the capture folder".format(count) if count
                     else "no .har/.crane.json files in the capture folder (set it on the Discounts tab)")})
        return {"presets": self.route_presets(), "max_days": self.MARKET_MAX_DAYS,
                "sources": entries, "har_dir": har_dir}

    def _market_plan(self, kind: str, routes: str, date_from: str, date_to: str,
                     sources: list, cabin: str, extra_ranges: Optional[list] = None,
                     stay: Any = None):
        """-> (plan, error_payload). Everything is validated before any network work.

        A HAR-only run (no live source) may leave routes and dates blank: it then
        answers for everything the captures cover. A teammate cannot know in
        advance which days their captures hold, and a live search needs them.

        `extra_ranges`: more [from, to] pairs after the first ("+ Add range"); the
        run searches the days of every range, not the span between them.

        `stay` (Fare tab, "Round trip"): days between the outbound and the return
        flight; each date is also searched as a round trip returning that many
        days later. None / "" = one-way only."""
        from market_engine import sources as S
        from market_engine.collect import CollectPlan

        har_only = "har" in (sources or []) and not any(k in S.LIVE for k in (sources or []))
        pairs = []
        for chunk in str(routes or "").replace(";", ",").split(","):
            chunk = chunk.strip().upper()
            if not chunk:
                continue
            origin, _, dest = chunk.partition("-")
            if len(origin) != 3 or len(dest) != 3 or not origin.isalpha() or not dest.isalpha():
                return None, {"ok": False,
                              "error": "Route must look like DAC-CGP (got {}).".format(chunk)}
            pairs.append((origin, dest))
        if not pairs and not har_only:
            return None, {"ok": False, "error": "Enter at least one route, e.g. DAC-CGP."}

        from market_engine import dateranges
        pairs_in = [(date_from, date_to)] + [tuple(x or ("", ""))[:2]
                                             for x in (extra_ranges or [])]
        dates, bad = dateranges.parse(pairs_in)
        if bad:
            return None, {"ok": False, "error": bad}
        if not dates and not har_only:          # blank = every captured date (HAR only)
            return None, {"ok": False, "error": "Dates must be YYYY-MM-DD."}
        if len(dates) > self.MARKET_MAX_DAYS:
            return None, {"ok": False,
                          "error": "{} days is beyond the {}-day limit (all ranges "
                                   "together).".format(len(dates), self.MARKET_MAX_DAYS)}

        want = "schedule" if kind == "schedule" else "fare"
        chosen = list(sources or [])
        use_har = "har" in chosen
        picked = [k for k in chosen if k in S.LIVE]
        if not picked and not use_har:
            return None, {"ok": False, "error": "Pick at least one source."}
        if picked and not self._live_ok():
            # Enforced here, not only greyed out in the page.
            return None, {"ok": False,
                          "error": "Tick 'Manual HAR captures' to use your HAR files."}
        picked = [k for k in picked
                  if (S.LIVE[k].can_schedule if want == "schedule" else S.LIVE[k].can_fare)]
        if not picked and not use_har:
            return None, {"ok": False,
                          "error": "None of the chosen sources can answer a {}.".format(want)}

        nights = None
        if want == "fare" and stay not in (None, ""):
            try:
                nights = int(str(stay).strip())
            except ValueError:
                nights = -1
            if not 0 <= nights <= self.MARKET_MAX_STAY:
                return None, {"ok": False,
                              "error": "Stay must be a number of days from 0 to {} (the "
                                       "return flight's day after departure).".format(
                                           self.MARKET_MAX_STAY)}

        return CollectPlan(routes=pairs, dates=dates, source_keys=picked,
                           cabin=cabin or "Economy", purpose=want, use_har=use_har,
                           stay=nights), None

    def nepal_capture_links(self, routes: str, date_from: str, date_to: str,
                            extra_ranges: Optional[list] = None,
                            currency: str = "NPR") -> dict:
        """Ready-made Nepal Airlines (Crane) search links for the Fare tab's routes
        and dates, so capturing is clicks not typing. Each link opens the airline's
        own site in the user's browser; the capture bookmarklet then saves each
        page as a small *.crane.json. It fetches nothing and touches no bot
        protection."""
        plan, err = self._market_plan("fare", routes, date_from, date_to, sources=["har"],
                                      cabin="Economy", extra_ranges=extra_ranges)
        if err:
            return err
        if not plan.routes:
            return {"ok": False, "error": "Enter at least one route, e.g. KTM-KUL."}
        if not plan.dates:
            return {"ok": False, "error": "Enter the travel date(s), e.g. 2027-01-12."}
        from modules import crane_ibe
        cur = (currency or "NPR").strip().upper() or "NPR"
        links = [{"route": "{}-{}".format(o, d), "date": day.isoformat(),
                  "label": day.strftime("%d %b %Y"),
                  "url": crane_ibe.landing_url(o, d, day, cur)}
                 for (o, d) in plan.routes for day in plan.dates]
        return {"ok": True, "links": links, "currency": cur}

    def open_nepal_link(self, url: str) -> dict:
        """Open one Nepal Airlines search link in the user's own browser. Only the
        airline's own host, so this can never open an arbitrary URL."""
        from modules import crane_ibe
        if not str(url).startswith(crane_ibe.HOST + "/"):
            return {"ok": False, "error": "Refusing to open a non-Nepal-Airlines URL."}
        import webbrowser
        webbrowser.open(url)
        return {"ok": True}

    # --------------------------------------------------------------- operations
    def market_estimate(self, kind: str, routes: str, date_from: str, date_to: str,
                        sources: list, cabin: str = "Economy",
                        extra_ranges: Optional[list] = None, stay: Any = None) -> dict:
        """What the run will cost, before committing to it."""
        from market_engine import dateranges
        from market_engine.collect import estimate
        plan, err = self._market_plan(kind, routes, date_from, date_to, sources, cabin,
                                      extra_ranges, stay)
        if err:
            return err
        out = estimate(plan, self._market_cache())
        out["ok"] = True
        out["har_only"] = plan.use_har and not plan.source_keys
        out["days"] = len(plan.dates)
        out["dates_label"] = dateranges.describe(plan.dates)
        out["stay"] = plan.stay
        out["no_round_trip"] = plan.no_round_trip()     # one-way only for these
        return out

    def cancel_market(self) -> dict:
        self._market_cancel = True
        return {"ok": True}

    def run_market(self, kind: str, routes: str, date_from: str, date_to: str,
                   sources: list, cabin: str = "Economy",
                   direct_only: bool = False, extra_ranges: Optional[list] = None,
                   stay: Any = None) -> dict:
        """Collect once, then answer either the schedule or the fare question.
        With `stay`, the fare question is asked one-way AND round trip."""
        if getattr(self, "_busy", False):
            return {"ok": False, "error": "A run is already in progress."}
        plan, err = self._market_plan(kind, routes, date_from, date_to, sources, cabin,
                                      extra_ranges, stay)
        if err:
            return err
        blocked = self._require_access()          # same wall as the discount run
        if blocked:
            return blocked

        from market_engine import dateranges
        from market_engine.collect import CollectResult, collect
        from market_engine.fares import build_fares, cheapest_by_route
        from market_engine.schedule import build_schedule, weekly_pattern
        from market_engine.timetable import build_timetable, coverage_gaps

        self._busy, self._market_cancel = True, False
        self._status = "Collecting..."
        tracker = getattr(self, "_progress", None)
        if tracker:
            tracker.start(kind, label="Collecting…")
        try:
            def progress(message: str, done: int, total: int) -> None:
                self._status = "{}  ({}/{})".format(message, done, total)
                if tracker:
                    tracker.step(self._status, done, total)

            result = collect(plan, self._market_cache(), progress=progress,
                             should_cancel=lambda: getattr(self, "_market_cancel", False))
            har_notes: list = []
            har_all: list = []                  # every HAR row, before the route/date cut
            if plan.use_har:
                from market_engine.har import (collect_har_rows, describe_coverage,
                                               select_rows)
                self._status = "Reading manual HAR captures..."
                har_rows, har_notes = collect_har_rows(
                    Path(self._config.get("har_dir") or "."), purpose=plan.purpose,
                    progress=progress)
                har_all = list(har_rows)
                # Captures hold whatever their author searched: keep only the routes
                # and dates asked for (blank = everything they cover).
                har_rows, cut_note = select_rows(
                    har_rows, routes=plan.routes, dates=plan.dates or None,
                    stay=plan.stay, schedule=kind == "schedule")
                if cut_note:
                    har_notes.insert(0, cut_note)
                result.rows.extend(har_rows)
                # A capture covers the day it was taken, not the requested range;
                # say which days it actually brought so no one assumes otherwise.
                if har_rows:
                    har_notes.insert(0, "Your HAR files cover: " + describe_coverage(har_rows))
            if plan.dates:
                first, last = plan.dates[0], plan.dates[-1]
            else:                                   # blank dates: what the captures cover
                days = sorted(r.departure_date for r in result.rows if r.departure_date)
                first, last = (days[0], days[-1]) if days else (datetime.now().date(),) * 2
            payload: dict[str, Any] = {
                "ok": True, "kind": kind, "cancelled": result.cancelled,
                "rows": len(result.rows), "fetched": result.fetched,
                "from_cache": result.from_cache,
                "seconds": round(result.seconds, 1), "errors": result.errors[:20],
                "date_from": first.isoformat(), "date_to": last.isoformat(),
                "dates_label": dateranges.describe(plan.dates or [first, last]),
                # The page has always rendered these; they were never sent, so a
                # skipped capture or an empty HAR answer went unexplained.
                "har_notes": har_notes}

            if kind == "schedule":
                # The days each route was genuinely searched (any airline answered):
                # an unseen weekday is "unknown", not "doesn't fly", unless that
                # weekday was searched on 2+ dates - a sold-out flight drops out.
                from market_engine.schedule import searched_dates
                in_run = set(plan.dates) if plan.dates else None
                searched = searched_dates(
                    r for r in result.rows if r.departure_date
                    and (r.departure_date in in_run if in_run else first <= r.departure_date <= last))
                sched = build_schedule(result, date_from=first, date_to=last)
                # The timetable lists every SERVICE on sale, connections included:
                # on a long-haul market nearly every offer carries a stop, so the
                # nonstop-only view would leave the sheet virtually empty.
                full = build_schedule(result, date_from=first, date_to=last,
                                      include_itineraries=True)
                timetable = build_timetable(full, searched=searched)
                # A "?" day (not on sale on the only such day searched) is settled
                # from the same weekday in nearby weeks - cache first, then a short
                # live search for the admin, or the user's other HAR dates.
                ev = self._settle_unsure(plan, timetable, first, last, har_all, tracker)
                confirmed: list = []
                if ev:
                    from market_engine import confirm
                    ev_full = build_schedule(CollectResult(rows=ev), include_itineraries=True)
                    ev_plain = build_schedule(CollectResult(rows=ev))
                    ev_searched = searched_dates(ev)
                    before = timetable
                    timetable = build_timetable(
                        full, searched=searched, extra_searched=ev_searched,
                        extra_seen=confirm.seen_weekdays(ev_full.legs))
                    confirmed = confirm.confirmations(before, timetable)
                    patterns = weekly_pattern(
                        sched, date_from=first, date_to=last, searched=searched,
                        days=in_run,
                        extra_searched=ev_searched,
                        extra_seen=confirm.seen_weekdays(ev_plain.legs, with_time=False))
                else:
                    patterns = weekly_pattern(sched, date_from=first, date_to=last,
                                              searched=searched, days=in_run)
                gaps = coverage_gaps(timetable)
                self._market_last = {"kind": kind, "sched": sched, "patterns": patterns,
                                     "timetable": timetable, "confirmed": confirmed}
                payload.update({
                    "patterns": [{"route": p.route, "airline": p.airline, "flight": p.flight,
                                  "operates": p.weekday_label, "departure": p.departure,
                                  "arrival": p.arrival, "dates": p.dates,
                                  "sources": list(p.sources), "varies": p.varies,
                                  "time_varies": p.time_varies,
                                  "disagreement": p.disagreement} for p in patterns],
                    "held_back": sched.itineraries,
                    "dropped_no_clock": sched.dropped_no_clock,
                    "dropped_no_flight": sched.dropped_no_flight,
                    "refused": dict(sched.sources_refused or {}),
                    "timetable_rows": len(timetable),
                    # flights with a weekday seen on no searched day but searched
                    # only once (sold out or not flying) - shown as "Fri?" etc.
                    "unsure_patterns": sum(1 for p in patterns if p.unsure),
                    "confirmed": confirmed,
                    # Name what the reference sheet could not fill, so it is fixable
                    # by editing config rather than silently blank forever.
                    "missing_seat_capacity": ["{} {}".format(a, t) for a, t in gaps["seats"]],
                    "missing_airline_names": gaps["names"]})
            else:
                table = build_fares(result, direct_only=direct_only)
                best = cheapest_by_route(table.cells)
                rt_table = (build_fares(result, direct_only=direct_only, trip="RT",
                                        stay=plan.stay) if plan.stay is not None else None)
                rt_best = cheapest_by_route(rt_table.cells) if rt_table is not None else {}
                self._market_last = {"kind": kind, "table": table, "best": best,
                                     "rt_table": rt_table}
                payload.update({
                    "cells": _cells(table, best),
                    "gross_only": list(table.gross_only),
                    "refused": dict(table.refused or {}),
                    # last export's pick for the USD & Local sheet ([] = all)
                    "class_airlines": _airline_codes(
                        self._config.get("class_airlines") or [])})
                if rt_table is not None:
                    payload.update({
                        "stay": plan.stay, "rt_cells": _cells(rt_table, rt_best),
                        "rt_mixed": rt_table.mixed,
                        # chosen live sources that searched one-way only
                        "no_round_trip": plan.no_round_trip()})

            self._log_usage("market_" + kind, count=len(result.rows),
                            target="{}..{}".format(first, last))
            if tracker:
                if result.cancelled:
                    tracker.finish("cancelled", "Stopped — showing the {} rows collected so far"
                                   .format(len(result.rows)))
                else:
                    tracker.finish("complete", "Complete — {} rows ({} fetched, {} from cache)"
                                   .format(len(result.rows), result.fetched, result.from_cache))
            return payload
        except Exception as exc:                  # noqa: BLE001 — surface, never crash the UI
            if tracker:
                tracker.finish("failed", "Failed — {}: {}".format(type(exc).__name__, exc))
            return {"ok": False, "error": "{}: {}".format(type(exc).__name__, exc)}
        finally:
            self._busy, self._status = False, ""

    def export_market(self, class_airlines: Optional[list] = None) -> dict:
        """Write the last schedule/fare result to a workbook.
        `class_airlines`: the airlines picked on the Fare tab for the "Fares by
        Class - USD & Local" sheet ([] or None = all); remembered for next time."""
        last = getattr(self, "_market_last", None)
        if not last:
            return {"ok": False, "error": "Run the Schedule or Fare tab first."}
        picked = _airline_codes(class_airlines or [])
        if class_airlines is not None and picked != self._config.get("class_airlines"):
            self._config["class_airlines"] = picked
            self._save_config()
        from market_engine.render import write_workbook

        default_name = "Market_{}_{}.xlsx".format(last["kind"],
                                                  datetime.now().strftime("%Y%m%d"))
        target = None
        if getattr(self, "_window", None):
            import webview
            target = self._window.create_file_dialog(webview.SAVE_DIALOG,
                                                     save_filename=default_name)
        # pywebview returns a tuple/list on some platforms and a string on others;
        # Path(str(tuple)) once wrote to a garbage filename in the exe's temp cwd.
        if isinstance(target, (tuple, list)):
            target = target[0] if target else None
        if not target:
            return {"ok": False, "error": "Export cancelled."}
        path = Path(str(target))
        if path.suffix.lower() != ".xlsx":
            path = path.with_suffix(".xlsx")
        fx_rates, fx_note = _market_rates() if last.get("table") is not None else ({}, "")
        try:
            written = write_workbook(path, patterns=last.get("patterns"),
                                     sched=last.get("sched"), table=last.get("table"),
                                     best_by_route=last.get("best"),
                                     timetable=last.get("timetable"),
                                     confirmed=last.get("confirmed"),
                                     rows=(list(last["table"].rows)
                                           if last.get("table") is not None else None),
                                     rt_table=last.get("rt_table"),
                                     class_airlines=picked,
                                     fx_rates=fx_rates, fx_note=fx_note)
        except OSError as exc:
            return {"ok": False, "error": "Could not write the file: {}".format(exc)}
        self._log_usage("market_export", target=last["kind"])
        try:      # open Explorer with the file selected so it is impossible to miss
            import subprocess
            subprocess.Popen(["explorer", "/select,", str(written)])
        except OSError:
            pass
        return {"ok": True, "path": str(written)}
