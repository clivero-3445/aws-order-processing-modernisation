# ADR-001 — Decouple order notifications using asynchronous messaging

- **Status:** Accepted for lab
- **Context:** Order Processing Modernisation — AWS Application Architecture Masterclass

## Context and problem
The synchronous baseline held the HTTP request open while payment (~500 ms), inventory (~300 ms), and a simulated email operation (~15 seconds) completed. Email notification is not a prerequisite for confirming the order in this lab. A slow email dependency therefore inflated response time and could affect otherwise valid orders.

## Decision
Remove simulated email delivery from the HTTP critical path. Record an `OrderConfirmed` event and process email notifications asynchronously with Amazon SQS and a separate Node.js consumer.

## Alternatives considered
- **Keep synchronous calls:** simplest implementation and immediate status, but retains latency and failure coupling.
- **Use background work inside the API process:** avoids waiting for email but risks losing work on process failure.
- **Use EventBridge or another broker:** reasonable for richer routing and multiple subscribers, but not necessary for this single-consumer queueing exercise.

## Consequences and trade-offs
Order confirmation can return before email processing completes. This improves latency and isolates notification delays, but introduces eventual consistency, message monitoring, retries, duplicate handling, and a separate operational component.

## Validation and evidence
Integrated API calls returned in approximately 823–845 ms, excluding email processing. One event spent 1,464,979 ms (~24 min 25 sec) in SQS before the worker consumed it successfully. These are individual lab observations, not performance benchmarks.

## Production reconsideration criteria
Reconsider if the business genuinely requires immediate notification completion, tight end-to-end confirmation, multi-subscriber routing, or a different event backbone.
