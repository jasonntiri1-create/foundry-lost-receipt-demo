#!/usr/bin/env bash
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
wheelhouse="$(realpath "${1:?usage: verify_postgres.sh WHEELHOUSE PG_BIN PG_SHARE}")"
pg_bin="$(realpath "${2:?supply path to PostgreSQL bin directory}")"
pg_share="$(realpath "${3:?supply path to PostgreSQL share directory}")"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
printf '%s\n' 'foundry-lost-receipt-demo==0.5.1 --hash=sha256:c4dba4e254a80d279381a2090eaf801bcca07153a7646d349d89823bd4bc5df4' > "$work/requirements.txt"
unshare --user --map-root-user --net bash -euc '
python3 - <<PY
import fcntl, socket, struct
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    request = struct.pack("16sh", b"lo", 0)
    flags = struct.unpack_from("h", fcntl.ioctl(s, 0x8913, request), 16)[0]
    fcntl.ioctl(s, 0x8914, struct.pack("16sh", b"lo", flags | 1))
PY
exec unshare --map-user=1000 --map-group=1000 bash -euc "
  python3 -m venv \"\$1/venv\"
  \"\$1/venv/bin/python\" -I -m pip --isolated install --no-cache-dir --disable-pip-version-check --no-index --find-links \"\$2\" --require-hashes -r \"\$1/requirements.txt\"
  \"\$1/venv/bin/python\" -I -m pip --isolated check
  exec \"\$1/venv/bin/python\" -I \"\$3/postgres_check.py\" \"\$4\" \"\$5\"
" postgres "$@"
' foundry-postgres "$work" "$wheelhouse" "$here" "$pg_bin" "$pg_share"
