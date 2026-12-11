"""Self-serve example using a bundled, redacted real incident."""
import argparse
from importlib.resources import as_file, files

from .shadow import main as shadow_main


def main() -> int:
    cli = argparse.ArgumentParser(description="Foundry self-serve quickstart")
    sub = cli.add_subparsers(dest="command", required=True)
    replay = sub.add_parser("replay", help="replay the bundled Matrix incident locally")
    replay.add_argument("--json", action="store_true")
    sub.add_parser("template", help="print the custom write-tool template")
    args = cli.parse_args()
    resource = files("foundry_lost_receipt_demo").joinpath("resources")
    if args.command == "template":
        print(resource.joinpath("wrap_your_tool.py.txt").read_text(encoding="utf-8"), end="")
        return 0
    with as_file(resource.joinpath("rue-matrix-196802.json")) as case:
        return shadow_main(["replay", str(case)] + (["--json"] if args.json else []))


if __name__ == "__main__":
    raise SystemExit(main())
