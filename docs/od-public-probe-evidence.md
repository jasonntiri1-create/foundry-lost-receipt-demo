# Open Dental Remote API: public test database

Read-only observation, 2026-12-16 UTC. This run used the public developer credentials on the [official setup page](https://www.opendental.com/site/apisetup.html), not clinic credentials. Appointment query fields are described in the [official appointment API](https://www.opendental.com/site/apiappointments.html).

```sh
python scripts/probe_od_public_test.py --date 2026-12-17 --clinic-num 0
```

| Check | HTTP | Rows | Elapsed (ms) |
|---|---:|---:|---:|
| GET /appointments/Slots | 200 | 0 | 1286.95 |
| GET /appointments, ClinicNum omitted | 200 | 0 | 1789.30 |
| GET /appointments, ClinicNum=0 | 200 | 0 | 2049.06 |

Elapsed time includes connection, response and body read. Minimum request-start spacing: 1.1 seconds. Zero observed 429 responses in three reads; we did not deliberately exceed the [shared customer-key pacing](https://www.opendental.com/site/apiimplementation.html) on the shared test database. Empty results prove that the queries were accepted, not that the clinic filters behave identically. No POST was made. Exact Note bytes, first-read visibility, DateTStamp on a created record, positive ClinicNum routing, and write-time ClinicNum defaults are not verified by this run.

The probe sends a single create only when invoked with both synthetic-write flags and explicit patient, provider, operatory and time, after finding a matching open slot. It does not print the credential, returned Notes, or patient data, and does not follow HTTP redirects or retry POST. If the contract stays ambiguous in a write run, it reports ambiguity rather than creating a second appointment.
