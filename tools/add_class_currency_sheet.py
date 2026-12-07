"""Add the "Fares by Class - USD & Local" sheet to a Fare workbook exported
earlier (one that has a "Fares by Class" sheet). Writes a copy next to it,
"<name> - USD & local.xlsx"; the original is not changed.

Usage:
    python tools/add_class_currency_sheet.py "C:/Users/me/Downloads/JHB, PEN.xlsx"
    python tools/add_class_currency_sheet.py report.xlsx --rates currency_rates.xlsx
    python tools/add_class_currency_sheet.py report.xlsx --rate USD=124.95 --rate MYR=29.98
    python tools/add_class_currency_sheet.py report.xlsx --airlines MH,OD

--rates reads a "1 USD | 124.95" sheet such as Travelport Auto's currency report;
--rate sets one rate (BDT for 1 unit) and wins over --rates. Rates left out stay
blank, as yellow cells to type into in Excel. --airlines keeps only those
airlines' tables on the new sheet.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from market_engine.class_currency import add_sheet_to_workbook, read_rates_file  # noqa: E402


def _parse_rate(text: str) -> tuple:
    code, sep, value = text.partition("=")
    if not sep or len(code.strip()) != 3:
        raise argparse.ArgumentTypeError(f"expected CUR=RATE, e.g. USD=124.95: {text!r}")
    try:
        rate = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a number: {value!r}") from None
    if rate <= 0:
        raise argparse.ArgumentTypeError(f"rate must be above 0: {text!r}")
    return code.strip().upper(), rate


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("workbook", type=Path)
    parser.add_argument("--rates", type=Path, help="rates workbook (\"1 USD | 124.95\")")
    parser.add_argument("--rate", type=_parse_rate, action="append", default=[],
                        metavar="CUR=RATE", help="one rate, BDT for 1 unit")
    parser.add_argument("--airlines", default="",
                        help="only these airlines get tables, comma-separated (blank = all)")
    parser.add_argument("--out", type=Path, help="output path (default: next to it)")
    args = parser.parse_args(argv)

    rates = read_rates_file(args.rates) if args.rates else {}
    rates.update(dict(args.rate))
    airlines = [a.strip().upper() for a in args.airlines.split(",") if a.strip()]
    try:
        out = add_sheet_to_workbook(args.workbook, rates=rates, out=args.out,
                                    selected_airlines=airlines)
    except (OSError, ValueError) as exc:
        print(f"Could not add the sheet: {exc}", file=sys.stderr)
        return 1
    filled = ", ".join(f"{k} {v:g}" for k, v in sorted(rates.items())) or "none"
    print(f"Wrote {out}\nRates pre-filled: {filled}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
