# ADR-003 — Coordinate event processing with DynamoDB conditional writes

- **Status:** Accepted for lab
- **Context:** Order Processing Modernisation — AWS Application Architecture Masterclass

## Context and problem
Amazon SQS standard queues can deliver the same message more than once. More than one worker or a recovered worker must not independently mark the same event complete or overwrite a newer processing attempt.

## Decision
Use `order-event-processing-dev` as a business-event processing ledger keyed by `eventId`. The worker first attempts `PutItem` with `attribute_not_exists(eventId)` and writes `PROCESSING`, `workerId`, a unique `claimToken`, and a 90-second `leaseExpiresAt`. Completion and recovery use conditional `UpdateItem` operations. Completed events are recognised and SQS redeliveries can be deleted without reinvoking Step Functions.

## Alternatives considered
- **Trust SQS delivery alone:** cannot rule out duplicate delivery and application restarts.
- **Use in-process memory:** simpler but not shared or durable across workers and restarts.
- **Use relational unique constraints and transactions:** viable if an appropriate shared relational persistence layer is available.

## Consequences and trade-offs
Conditional writes coordinate durable ownership without direct worker-to-worker communication. Leases are application timestamps, not automatic locks. Stale workers may be prevented from updating DynamoDB but are not automatically prevented from producing external side effects. Provider-side idempotency would still be needed for stronger end-to-end guarantees.

## Validation and evidence
Worker logs confirmed claims, completion, retry reclamation, and redelivery behaviour. The missed-SQS-deletion scenario was reported as tested; detailed first-attempt and redelivery evidence should be retained if available.

## Production reconsideration criteria
Revisit lease duration, heartbeat or renewal, stale execution fencing, event retention, concurrency load tests, and end-to-end provider idempotency.
