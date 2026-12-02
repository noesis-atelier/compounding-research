# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = [
#   "noesis @ git+https://github.com/seathatflowsinourveins/noesis.git@b7ee85e5bdc470a42f95c66f7e530a603361b743",
#   "pydantic==2.14.4",
# ]
# ///
"""Export an array of SEC-backed research signals from stdin as one Noesis rank on stdout."""

import json
import os
import re
import sys
from decimal import Decimal, DecimalException
from typing import Annotated, Literal

from pydantic import Field, TypeAdapter, ValidationError, field_validator


def main() -> int:
    if os.environ.get("MAC_BROKER_PORTS") != "0":
        sys.exit("Set MAC_BROKER_PORTS=0 for the read-only research export.")
    # Import Noesis only after the port check: its import closure reads the environment.
    from tier0_sota.conviction import (  # ty: ignore[import-not-found]  # PEP 723 environment
        ConvictionSignalInput,
        rank_conviction_universe,
    )

    class ResearchSignal(ConvictionSignalInput):
        """Require a causal SEC timestamp and enforce the upstream pre-wall checks on every row."""

        sec_accepted_ns: Annotated[int, Field(strict=True, gt=0)]
        as_of_ns: Annotated[int, Field(strict=True, gt=0)]
        enforce_prewall: Literal[True] = True
        catalyst_factor: None = None  # A Noesis catalyst factor carries no SEC timestamp.

        @field_validator("prewall_cutoff_date", mode="before")
        @classmethod
        def canonical_cutoff_date(cls, value: object) -> object:
            """Refuse a date that is not exactly YYYY-MM-DD; pinned Noesis would trim padding."""
            if isinstance(value, str) and not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
                raise ValueError("Non-canonical cutoff date refused: use exactly YYYY-MM-DD")
            return value

    try:
        data = json.load(sys.stdin, parse_float=Decimal)
        signals = TypeAdapter(list[ResearchSignal]).validate_python(data)
        payload = rank_conviction_universe(signals).model_dump_json()
    except ValidationError as exc:
        for issue in exc.errors(include_input=False, include_url=False):
            print(".".join(map(str, issue["loc"])), issue["msg"], file=sys.stderr)
        return 1
    except (ValueError, DecimalException) as exc:
        print(exc, file=sys.stderr)
        return 1
    print(payload)
    return 0


if __name__ == "__main__":
    sys.exit(main())
