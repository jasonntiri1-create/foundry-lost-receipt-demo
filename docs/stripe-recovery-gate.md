## The refund landed. The worker didn’t record it.

In Stripe test mode, we stopped the dispatch worker after Stripe accepted the refund but before Foundry could record success. A fresh worker looked up the original refund by its stored marker and verified that exactly one refund existed. Recovery never sent a second POST.

**Observed run summary, not a terminal transcript** ([PR #8](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/pull/8)):

```text
Foundry decisions             1,000
Initial Stripe refund POSTs      10
Pending replays                 790
Changed amounts blocked         200
Original refunds recovered    10/10
Recovery POSTs                    0
Signed receipts verified         20
```

After a timeout, an agent may rebuild the tool call and propose a different refund amount. Stripe rejects a changed payload under the same idempotency key. The risk is a wrapper that derives a **new** key from the new tool-call ID: Stripe then sees a new request. Foundry blocked the injected amount changes against the original approval before they reached Stripe.

**From the actual test diff** ([source](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/pull/8/files)):

```python
assert len(records) == 1 and records[0]["id"] == winner_id
```

These were 1,000 Foundry decisions across ten test-mode refunds, not 1,000 Stripe writes or production traffic. If uncertain writes are holding up a rollout, I’ll walk your production owner through this replay in 15 minutes.
