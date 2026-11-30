# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = [
#   "noesis @ git+https://github.com/seathatflowsinourveins/noesis.git@a93c478250d9af575d8fa53f3b33f18a61f61aa5",
#   "pydantic==2.14.4",
# ]
# ///
"""Export an array of SEC-backed research signals from stdin as one Noesis rank on stdout."""

import json
import os
import sys
from decimal import Decimal, DecimalException
from typing import Annotated, Literal

from pydantic import Field, TypeAdapter, ValidationError
from tier0_sota.conviction import (  # ty: ignore[import-not-found]  # PEP 723 environment
    ConvictionSignalInput,
    rank_conviction_universe,
)


class ResearchSignal(ConvictionSignalInput):
    """Require a causal SEC timestamp and enforce the upstream pre-wall checks on every row."""

    sec_accepted_ns: Annotated[int, Field(strict=True, gt=0)]
    as_of_ns: Annotated[int, Field(strict=True, gt=0)]
    enforce_prewall: Literal[True] = True


def main() -> int:
    if os.environ.get("MAC_BROKER_PORTS") != "0":
        sys.exit("Set MAC_BROKER_PORTS=0 for the read-only research export.")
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
