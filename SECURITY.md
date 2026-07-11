# Security and Threat Model
Threats include malicious producers, oversized payloads/batches, JSON bombs, schema abuse, replay abuse, DLQ PII exposure, log injection, secret leakage, WebSocket abuse, DoS, rate-limit bypass and vulnerable dependencies.

Implemented defenses: strict Pydantic envelope with unknown fields forbidden; 64 KiB payload and 8 KiB metadata limits; batch cap; bounded pagination and replay selection; producer API-key gate; per-producer token bucket; schema validation; environment secrets; structured logs that do not log API keys or full payloads; bounded WebSocket queues with slow-client disconnect; failure injection disabled by default; non-root backend image; no committed `.env`.

Limitations: development API keys are compared directly and are not a complete identity system; a production producer table should store only salted hashes. Process-local rate limiting can be bypassed across replicas. DLQ endpoints need role-based authorization before exposure to untrusted operators. JSON depth is not independently bounded beyond byte limits. Dependency scanning is delegated to CI/platform tooling and must be maintained.
