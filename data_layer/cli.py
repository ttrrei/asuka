"""Thin argparse CLI wrapper for data_layer (Stage 2b: build only)."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from typing import NoReturn

from data_layer.build import run_build
from data_layer.config import redact


class _RedactingArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that redacts stderr messages without mutating global sys.stderr."""

    _par_url: str = ""

    def exit(self, status: int = 0, message: str | None = None) -> NoReturn:
        if message:
            sys.stderr.write(redact(message, self._par_url))
            sys.stderr.flush()
        raise SystemExit(status)

    def error(self, message: str) -> NoReturn:
        self.exit(2, f"{self.prog}: error: {message}\n")


def _build_parser() -> _RedactingArgumentParser:
    parser = _RedactingArgumentParser(prog="python -m data_layer.cli")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("build", help="Validate raw 1m data and materialize 5m/1h wide Parquet and DuckDB views.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.command == "build":
        result, exit_code = run_build()
        sys.stdout.write(json.dumps(result.to_dict(), allow_nan=False, ensure_ascii=False) + "\n")
        sys.stdout.flush()
        return exit_code
    parser.error(f"unknown command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())
