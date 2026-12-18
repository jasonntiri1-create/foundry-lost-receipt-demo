# Production-pilot gate: one Agentforce write

> Historical evidence. Runtime-specific commands below refer to the [archived code snapshot](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/tree/238507ff3241a3a74ace9e0ea6e385257c153c83), not the current public SDK. The current local quickstart is in the [README](../README.md).

**Candidate for a nonproduction design-partner integration.** The public SDK is a Python wrapper; the PostgreSQL package is a prototype. The latter's synthetic appointment receiver and Stripe test-only client are not production connectors. No Salesforce production approval, vendor SLA, or plug-and-play Agentforce install follows from these tests.

## Minimal integration

- Choose one tool and one business operation, such as updating a synthetic case in a Salesforce org controlled by the partner. Use the partner's authorized connector and platform controls, not a new general-purpose Salesforce proxy.
- Start with observation only (`WriteTool(..., guard=False)`) at the existing tool boundary. This does not intercept independent writers or stop retries.
- The host creates and persists a tenant-scoped business action ID before the first tool call, binds the approved arguments, and supplies a new attempt ID for each call. The same business action ID must be used on retried or concurrent submissions. Disable retries underneath the guarded call; do not route ambiguous outcomes to a backup write tool.
- Attach a time-bounded, read-only lookup that returns evidence tied to the specific attempt, not just the current record value. If the value is identical after another actor edits the record, require independent attribution or report unknown. Do not infer a negative result from empty, throttled, or incomplete readback.
- Start on one Python host with an access-controlled persistent local SQLite file if that covers all writers through this tool. Don't share SQLite across hosts or use independent files to coordinate. A horizontally scaled rollout needs an approved shared durable store, isolated deployment/migration and runtime DB roles, and the required PostgreSQL extensions. Do not install demo schema in a customer database without review.
- No new purchase is needed for the synthetic Python demo. A real customer may already have suitable Python hosting and PostgreSQL, but their Salesforce entitlements, agent registration, access controls, and connector capabilities must be confirmed.

## Response deadline

Use the same monotonic deadline established at request entry, not a new timer after admission or HTTP. Start the fenced write in an application-owned, bounded worker pool. Call `wait_for_caller(future, deadline=..., response_reserve=.25)` on a separate caller path; do not create an executor in a per-request context manager or wait on other requests before returning. Provision caller capacity independently and refuse overloaded requests before adding unbounded work.

When the helper returns pending, say “I can't confirm that yet.” Do not claim that the job queued, sent, or landed; do not cancel it and do not retry the write. Retain the original action ID. The durable fence and a separate read-only worker, not the in-memory Future, are responsible for recovery after execution or worker loss. An injected timeout in a unit test does not imply exact end-to-end delivery; measure the actual customer-facing response with transport and queueing included.

## Acceptance and rollback

1. Simulate a commit followed by a dropped response, identical concurrent attempts, a change by an independent user, a truncated read, and worker loss after a dispatch. Require one authorized downstream write at most, no false confirmation, and GET-only recovery (or a redacted exception).
2. Establish production thresholds with the rollout owner: caller latency, backlog, unknown/review rate, audit access, key management and retention. Use dedicated credentials and a stable signing/marker key, not the public fixture seed, and independently anchor the receipt head if tail-tamper detection is required.
3. In the authorized nonproduction org, replay the same cases with synthetic data. Record what the official connector can prove and what remains unknown. If attribution is insufficient, leave the workflow in observation or manual review.
4. Limit the first authorized deployment to one tenant and one action. Stop new guarded writes on unexpected extra dispatches, false confirmations, lost auditability, unsafe retries, or breach of the agreed limits. Keep existing fences and outbox evidence; reconcile the in-flight IDs before reverting routing. Do not route pending actions around the fence during rollback.

No production traffic or credentials are needed for the local release gate.
