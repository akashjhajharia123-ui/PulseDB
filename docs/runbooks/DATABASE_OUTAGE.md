# DATABASE OUTAGE
## Symptoms
Health/ready failures, rising lag/error counters, or operator-visible backlog.
## Detection
Check , , , structured logs, broker/database health and persisted processing attempts.
## Immediate actions
Stop unsafe replay, preserve evidence, reduce producer load if integrity is at risk, and avoid deleting offsets or DLQ rows.
## Diagnosis
Correlate request/trace IDs, inspect worker attempts, determine whether failure is transient or terminal, and verify infrastructure reachability.
## Recovery
Restore dependency, restart bounded workers, observe lag drain, and replay only with a dry-run plan when required.
## Data-integrity checks
Compare accepted event IDs, processed markers, projections, aggregate buckets and DLQ uniqueness; sample crash-window events.
## Post-incident follow-up
Record root cause, tighten alerts/limits, add a regression test and update the relevant ADR when semantics change.
