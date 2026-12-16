# Open Dental single-write sandbox gate

**Status: unrun against a vendor sandbox.** Six offline mock tests cover authorization flags, refusal of the published public key, exact Note matching, dropped response recovery, incomplete readback, and an unavailable slot. This does not establish that any Open Dental installation accepts the write or preserves the Note.

Only use a vendor-approved, dedicated **nonproduction** installation with a synthetic patient, provider, operatory and available slot. The same Remote API hostname routes production and nonproduction customer keys; the script cannot independently classify an unknown key. The confirmations are required attestations, not automatic environment detection. Never use a production key or the shared public key.

Open Dental accepts a clinic-local label on create. Use the vendor-confirmed IANA zone and an explicit UTC start; the script rejects ambiguous clinic-local times. It looks up a 20-minute slot first. The dedicated sandbox key must cover appointment slots and readback, plus appointment creation. See [developer setup](https://www.opendental.com/site/apisetup.html), [appointment API](https://www.opendental.com/site/apiappointments.html), and [Remote API pacing](https://www.opendental.com/site/apiimplementation.html).

```bash
# Set these six non-secret variables using the authorized fixture.
: "${OD_PAT_NUM:?}" "${OD_PROV_NUM:?}" "${OD_OP_NUM:?}" "${OD_CLINIC_NUM:?}"
: "${OD_START_UTC:?Example format 2030-01-02T15:00:00Z}" "${OD_CLINIC_TZ:?Vendor-confirmed IANA zone}"
read -rs -p 'Dedicated sandbox ODFHIR authorization: ' FOUNDRY_OD_SANDBOX_AUTH
printf '\n'
export FOUNDRY_OD_SANDBOX_AUTH
evidence=$(mktemp -d)
python scripts/verify_od_sandbox_write.py \
  --confirm-sandbox-write --confirm-dedicated-synthetic-sandbox --synthetic-patient \
  --pat-num "$OD_PAT_NUM" --prov-num "$OD_PROV_NUM" --op-num "$OD_OP_NUM" \
  --clinic-num "$OD_CLINIC_NUM" --start-utc "$OD_START_UTC" --clinic-timezone "$OD_CLINIC_TZ" \
  --create-clinic-mode omitted \
  --journal "$evidence/dispatch.jsonl" --report "$evidence/od-sandbox-write-evidence.md"
unset FOUNDRY_OD_SANDBOX_AUTH
```

Enter the complete authorization value, including `ODFHIR `, into the hidden prompt; never paste it into chat or save it in Git. Use `--create-clinic-mode supplied` instead if that is the variant approved by the vendor. One invocation writes at most one appointment. It checks patient/day GETs with and without `ClinicNum`, plus direct ID readback. It cannot test both create variants with one POST. Comparing those variants requires separately authorized, distinct synthetic slots.

The report embeds a JSON object with HTTP status, request durations and first exact visibility samples measured from the start of the single POST. These are **observed sample times** including request pacing and network, not continuous database replication lag. If the response is lost, the first patient/day list that exposes the exact marker can supply the ID for the direct GET. Incomplete, missing, conflicting or throttled readback leaves the result `UNKNOWN`. Preserve the fsynced journal and **do not rerun an armed write**, even if there is no receipt. Safely inspect with GET only or ask the sandbox operator to reconcile first. The journal contains the opaque marker; the shareable report omits credentials, payloads, full marker and patient identifiers.
