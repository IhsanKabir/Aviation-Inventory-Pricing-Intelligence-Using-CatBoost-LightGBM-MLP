"""Load a HAR file, keeping what is readable when the browser didn't finish saving it.

A HAR that is cut off (the save was interrupted, or the file was moved or opened
before the browser finished writing it) is not valid JSON, so a plain json.loads
throws everything away. But every request saved before the cut is complete, and
the one a report needs (a flight search, a coupon list) is often among them. So
load_har() reads those complete requests and remembers that the file was cut off;
the report then uses them and tells the user the file was incomplete.

A HAR with no complete request at all raises HarDamagedError, whose message says
what to do instead of the parser's "Unterminated string starting at ...".
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List

_ENTRIES_START = re.compile(r'"entries"\s*:\s*\[')
_BETWEEN_ENTRIES = " \t\r\n,"

# path -> (complete requests kept, cut off at the end?) for files salvaged since
# the last reset. A report run resets it, then names every file in it.
_salvaged: Dict[str, tuple[int, bool]] = {}


class HarDamagedError(ValueError):
    """A HAR with no readable request in it. The message is meant for the user."""


def load_har(path: str | Path) -> Dict[str, Any]:
    """The HAR as a dict. A cut-off or damaged file yields its complete requests."""
    text = Path(path).read_text(encoding="utf-8-sig")
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        # A whole HAR ends with its closing brace; a save that stopped doesn't.
        # (The error's position is no guide: an unfinished string is reported
        # where it starts, which can be megabytes before the end.)
        cut_off = not text.rstrip().endswith("}")
        entries = _complete_entries(text)
        if not entries:
            raise HarDamagedError(_damage_message(cut_off)) from exc
        _salvaged[str(path)] = (len(entries), cut_off)
        return {"log": {"entries": entries}}


def _complete_entries(text: str) -> List[Dict[str, Any]]:
    """Every request in log.entries that was saved whole, in order."""
    start = _ENTRIES_START.search(text)
    if not start:
        return []
    decoder = json.JSONDecoder()
    entries: List[Dict[str, Any]] = []
    i, end = start.end(), len(text)
    while True:
        while i < end and text[i] in _BETWEEN_ENTRIES:
            i += 1
        if i >= end or text[i] == "]":
            return entries
        try:
            entry, i = decoder.raw_decode(text, i)
        except ValueError:          # the request the save stopped in
            return entries
        if isinstance(entry, dict):
            entries.append(entry)


def _damage_message(cut_off: bool) -> str:
    if cut_off:
        return ("the file is cut off — the browser didn't finish saving it. Save the "
                "HAR again and wait until the save is complete")
    return "the file is damaged and can't be read. Save the HAR again"


def salvage_note(path: str | Path, kept: int, cut_off: bool) -> str:
    """One line for the user about a file that was only partly readable."""
    how = "is cut off (the browser didn't finish saving it)" if cut_off else "is damaged"
    return (f"{Path(path).name} {how} — used the {kept} complete request(s) saved "
            "before that. If anything is missing, save that HAR again")


def reset_salvaged() -> None:
    _salvaged.clear()


def salvaged_files() -> Dict[str, tuple[int, bool]]:
    """Files read only partly since the last reset_salvaged()."""
    return dict(_salvaged)
