# Opt-in retry guard (experimental)

The existing shadow observer is unchanged. To enforce a decision, opt in with
`RetryGuard` around one write tool, **outside all automatic transport retries**.
All workers for that tool must use the same persistent SQLite database on a local
disk. Route every attempt for an action through this guard. This design does not
coordinate separate databases/hosts, and cannot stop a retry hidden inside the
wrapped tool itself.

Supply the same logical action ID and intent fingerprint (SHA-256 of a canonical
action and its destination) across retries, and a distinct attempt ID each time
the wrapper is invoked. Before a write, Foundry atomically records its claim. A
store failure stops dispatch, unlike the observe-only feature. A crash before
dispatch leaves the action unresolved; it does not authorize an automatic retry.

A readback adapter is optional and receives prior attempt IDs. It must be
read-only, use its own finite timeout, correlate results to this exact intent,
and supply real observation times on the guard's clock. A verified unique
delivery returns `VerifiedReceipt`, not a copy of the lost provider response.
Translate it explicitly in the tool's return type. Do not retry on
`ReconciliationRequired`; report that reconciliation or human review is needed.
A known queue state or ambiguous result cannot trigger another write.

Only reliable, conclusive provider evidence that **every previous attempt
cannot still complete** authorizes a fresh retry. Empty listings, elapsed time,
timeouts, and guesswork do not. This first guard does not send even where a
provider might allow same-key idempotent retry of an unresolved write. It does
not auto-retry, poll indefinitely, reach across tools, or alter the runtime's
policy outside the wrapped tool.

The first tool result or exception still reaches the caller unchanged. On the
next attempted retry the decision is based on independent, correlated evidence.
A later readback does not change the recorded historical knowledge.
