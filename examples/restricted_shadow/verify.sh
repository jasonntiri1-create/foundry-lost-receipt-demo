#!/usr/bin/env bash
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
wheelhouse="$(cd "${1:?usage: verify.sh /path/to/wheelhouse}" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
printf '%s\n' 'foundry-lost-receipt-demo==0.5.1 --hash=sha256:c4dba4e254a80d279381a2090eaf801bcca07153a7646d349d89823bd4bc5df4' > "$work/requirements.txt"
unshare --user --map-root-user --net bash -euo pipefail -c '
  work="$1"; wheelhouse="$2"; repo="$3"; cd "$work"
  python3 -m venv .venv
  unset PYTHONPATH PYTHONHOME
  .venv/bin/python -I -m pip --isolated install --disable-pip-version-check --no-index --find-links "$wheelhouse" --require-hashes -r requirements.txt
  .venv/bin/python -I -m pip --isolated check
  .venv/bin/python -I -m foundry_lost_receipt_demo.quickstart replay
  .venv/bin/python -I "$repo/examples/restricted_shadow/check.py"
  (cd "$repo"; "$work/.venv/bin/python" -I -m unittest discover -s tests -v)
' foundry-restricted-shadow "$work" "$wheelhouse" "$repo"
