# PulseDB chaos report: PASS

5000 events, 482 duplicate sends, 11 worker SIGKILLs, 1 relay SIGKILL, 38 DLQ replays.

| Check | Result |
|---|---|
| every accepted event stored exactly once | PASS |
| no event lost (all processed or dead-lettered) | PASS |
| each processable event has exactly one effect | PASS |
| aggregates counted each event exactly once | PASS |
| only poison events remain in the DLQ | PASS |
| crashes really caused redeliveries | PASS |

| Measured | Value |
|---|---|
| expected processed (events minus poison) | 4987 |
| unique_events_stored | 5000 |
| processed_markers | 4987 |
| projections | 4987 |
| aggregate_total | 4987 |
| lost_events | 0 |
| still_dead_lettered | 13 |
| redeliveries_skipped | 178 |
| failed_attempts | 361 |
| kafka_publishes | 5038 |
| processing time under chaos | 101.44 s |
