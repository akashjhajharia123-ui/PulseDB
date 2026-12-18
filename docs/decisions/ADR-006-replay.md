# ADR-006: Replay
Accepted. Replay puts events back in the outbox (`published_at = NULL`); the normal pipeline
does the rest, so replay needs no special processing path. Dry run first; already-processed
events are skipped by the worker's claim, which makes replay duplicate-safe by construction.
