"""Command line: python -m freight.generator --out data --seed 42"""

import argparse
import sys
from pathlib import Path

from freight.generator import GeneratorSettings, build, write


def main() -> int:
    defaults = GeneratorSettings()
    parser = argparse.ArgumentParser(description="Generate synthetic freight data.")
    parser.add_argument("--out", type=Path, required=True, help="folder to create the data in")
    for name in ("seed", "customers", "shipments", "days"):
        parser.add_argument(f"--{name}", type=int, default=getattr(defaults, name))
    args = parser.parse_args()
    try:
        settings = GeneratorSettings(args.seed, args.customers, args.shipments, args.days)
        write(build(settings), args.out)
    except (FileExistsError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    print(f"Wrote landing files and answer_key.json to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
