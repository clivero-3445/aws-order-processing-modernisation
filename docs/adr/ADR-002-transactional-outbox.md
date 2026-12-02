# ADR-002 — Use a transactional outbox for order event publication

- **Status:** Accepted for lab
- **Context:** Order Processing Modernisation — AWS Application Architecture Masterclass

## Context and problem
The initial asynchronous implementation sent an SQS message directly from `server.js` after the simulated business operations. In a system with a durable order database, separately committing an order and publishing to SQS creates a dual-write failure window.

## Decision
Use an SQLite transaction to commit both an `orders` record and a `PENDING` outbox event. A separate `outbox-publisher.js` polls pending rows, sends them to SQS, and marks records `PUBLISHED` after receiving an SQS acknowledgement.

## Alternatives considered
- **Direct SQS publish in the API:** fewer moving parts but does not atomically couple persisted order state with publication intent.
- **Transactional outbox with CDC:** viable production approach, but infrastructure and operational complexity exceeded lab scope.
- **Cloud-native event emission from a managed database:** requires database-specific guarantees and architecture evaluation.

## Consequences and trade-offs
The local order and event-intent writes are atomic. Publication is eventually consistent and requires a separate dispatcher. SQS acceptance followed by a publisher crash before the `PUBLISHED` update can cause duplicate delivery. Multiple publisher instances currently have no concurrency-safe claim coordination.

## Validation and evidence
An integrated test confirmed matching order IDs, a persisted `PENDING` outbox event, an SQS `MessageId`, and a publisher `PUBLISHED` log. An earlier test exposed two different generated event IDs; the implementation was corrected to preserve one authoritative business `eventId` throughout the payload and outbox record.

## Production reconsideration criteria
Replace local SQLite with an appropriate managed persistent database; address publisher concurrency, locking or leasing, CDC alternatives, restart safety, and downstream idempotency.
