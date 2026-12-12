# Run Foundry on one restricted write path

This is a shadow-only deployment example for the existing Foundry v0.5.1
SDK, not a proxy or a new product. It uses a controlled loopback HTTP
destination with real SQLite commits, not a customer integration.

## Run the verification

Use Linux with Python 3.10+ and venv/ensurepip, Git, and permission to
create Linux user and network namespaces. On a connected machine,
download the [v0.5.1 wheel](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/releases/tag/v0.5.1)
into a wheelhouse. Copy the wheelhouse and this checkout inside the
boundary using your approved transfer process. There are no declared
third-party runtime dependencies. From the checkout root, run:

    examples/restricted_shadow/verify.sh ./wheelhouse

This installs the hash-pinned wheel offline in a fresh virtual environment,
replays the bundled incident, checks one write/readback path, and runs
the 36 unchanged tagged tests against the installed wheel. The network
namespace exposes only loopback. The harness checks that IPv4 and IPv6
external routes fail, and that the Python audit hook records the rejected
connection attempts. It is not a native syscall trace.

## Adapt it to one operator-owned path

1. Wrap your existing write in WriteTool with guard=False. Keep the
   existing write credential and preserve the result or original exception.
   Pass an opaque stable action ID and a new attempt ID per dispatch.
   Run readback separately so it doesn't delay the original tool result.
   Shadow mode does not stop retries your application already performs.
2. Use a separate, restricted identity for readback. Confirm that it
   can read the relevant resource and that the destination denies a write
   from that identity in staging. This fixture verifies HTTP 403.
   Use bounded timeouts and positively correlate the record with the
   recorded attempt. No match, service unavailable or ambiguous evidence
   means UNKNOWN, not permission to retry.
3. Apply network restrictions outside the SDK. This example allows only
   a loopback destination; a real internal destination needs operator
   network rules and secure transport. The SDK does not sandbox adapters.
4. Keep the evidence DB on a restricted local volume. Do not use secrets
   or unredacted customer data as IDs. The test checks that seeded
   credentials, request payload and response markers do not appear in
   the evidence file or its sidecars. The SDK has no automatic deletion,
   application encryption or configurable redaction. Close the DB and
   retire the file, sidecars and backups under your retention policy.
   Deletion is not proof of secure erasure. Monitor evidence storage
   separately: shadow invocation logging is best-effort and can fail open.

Do not enable the retry guard in this experiment. No production prevention,
customer deployment, or compliance certification is claimed.

## Test with real PostgreSQL

The optional database test uses native PostgreSQL (verified on Debian's
PostgreSQL 17.12) in a private Linux loopback namespace, with a disposable
cluster, synthetic orders, and locally generated logins.

    examples/restricted_shadow/verify_postgres.sh WHEELHOUSE PG_BIN PG_SHARE

Supply a compatible PostgreSQL bin directory containing initdb, pg_ctl,
postgres and psql, and the corresponding share directory with postgres.bki.
Linux must support nested unprivileged user/network namespaces. The runner
brings up loopback in the outer namespace and runs PostgreSQL as a non-root
user in the inner namespace. It intentionally refuses to run against an
existing PostgreSQL URL. The disposable cluster trusts its test owner only
on private loopback; never reuse that auth setup on a networked server.

A real client deadline is induced once after COMMIT and once before COMMIT.
Readback uses a distinct SCRAM-authenticated role with SELECT on the record
ID and correlation columns only. The test checks that the role cannot
insert, update, delete, or read the payload column. It verifies the actual
committed row counts and that knowing the outcome doesn't change or retry
the original agent call. The failures are injected and neither case claims
a customer incident or production behavior.
