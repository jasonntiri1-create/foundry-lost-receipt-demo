# PostgreSQL fence hackathon prototype

This branch is a local demo. It does not modify the published Open Dental probe or make vendor requests. The HTTP client accepts only literal loopback addresses. Use a private disposable PostgreSQL instance and an explicitly named od_ or foundry_ database. The verification and benchmark commands recreate/reset the prototype's demo state and must never target shared databases.

Install the optional pg-fence dependencies in a venv. Set FOUNDRY_PG_DSN with a dedicated local database. Run:

    python -m foundry_pg_fence_demo verify --exceptions-jsonl /tmp/foundry-exceptions.jsonl
    python -m foundry_pg_fence_demo benchmark -n 40

The optimized path fetches a synthetic snapshot before admission. A short PostgreSQL transaction serializes the session and clinic, checks half-open resource claims and both rolling caps, records the DISPATCH_FENCED signed receipt, and creates a GET-only outbox entry. The transaction commits before the only allowed POST. A separate atomic SQL function commits verdict and signed receipt. Each append uses an optimistic head read and, on head movement, re-signs and retries the database operation without retrying the POST. These are two mutating function calls on a successful uncontended action, plus two receipt-head reads; the benchmark includes all four calls. The worker reads a real PostgreSQL queue, not a JSON state file.

Run recover-outbox, with a synthetic loopback base URL and a securely configured shared FOUNDRY_PG_SIGNING_SEED, to process eligible GET-only jobs independently. The integrated crash drill discovers the persisted outbox job after a SIGKILL and verifies both receipts against the shared public key. The demo polls within a bounded recovery interval, keeps unresolved claims, and does not attempt automatic rollback. Caller work uses the remaining time budget when requesting HTTP; a hard production voice SLA under arbitrary DB/pool contention is not established. The synthetic snapshot tracks freshness, not real chair availability.

To verify a chain independently, use verify-chain with --public-key-hex and --trusted-head seq:hash, obtained separately from the rows being verified. The verifier checks the original RFC 8785 canonical bytes, Ed25519 signature, envelope binding, sequence, and head. A database-stored head alone is not independent evidence against tail truncation. Use one shared signer per chain across workers; the local drills generate test keys and never persist real credentials.

## Observed evidence

Disposable PostgreSQL 16.2 under WSL, Unix socket, with fsync, synchronous_commit and full_page_writes enabled. No Open Dental credentials, production API, or patient data were used.

- Concurrent replay: 100 calls, one action row, one receiver-observed POST, 99 replays. The saturated voice turn did not claim BOOKED.
- Competing sessions: one BOOKED, one DENIED, one POST.
- SIGKILL after receiver observed the POST: one POST total, outbox recovery reached BOOKED, signed chain verified.
- Signed receipts: independently verified four receipts; SQL edit and SQL deletion of the middle receipt each failed verification.
- 429 and marker mismatch: NEEDS_REVIEW; timeout: UNKNOWN. No false BOOKED. Both velocity scopes and a stale epoch were denied in separate controls.

40 unpooled and 40 pooled independent synthetic actions, with five warmups excluded. The unpooled cohort measures fresh DB connections on the action path, not interpreter or WSL startup. Warm local p50/p95: 8.54/10.88 ms. Warm DB p50/p95: 7.58/9.74 ms. Warm socket p50/p95: 5.70/6.88 ms. Warm end-to-end p50/p95: 14.37/17.14 ms. Unpooled local p50/p95 was 59.93/78.88 ms. This is local synthetic evidence, not expected vendor or production latency.
