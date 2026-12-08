"""Generate a standalone Foundry test pack from a redacted case JSON."""
from argparse import ArgumentParser
import json
from pathlib import Path
import shutil
import sys

from gate_template import load_case

def main():
    p = ArgumentParser()
    p.add_argument("spec", help="Path to a redacted, synthetic case JSON")
    p.add_argument("--out", required=True, help="A new output directory")
    a = p.parse_args()
    try:
        spec = load_case(a.spec)
        out = Path(a.out)
        out.mkdir(parents=True, exist_ok=False)
        root = Path(__file__).resolve().parent
        shutil.copyfile(root / "gate_template.py", out / "ci_check.py")
        shutil.copyfile(root / "example_adapter.py", out / "example_adapter.py")
        (out / "case.json").write_text(json.dumps(spec, indent=2)+"\n", encoding="utf-8")
    except (OSError, ValueError) as e:
        p.exit(2, "Cannot generate: " + str(e) + "\n")
    print("Generated " + str(out))
    print(f"Run inside that directory: python ci_check.py --report fixed.json -- \"{sys.executable}\" example_adapter.py fixed")

if __name__ == "__main__":
    main()
