# ADR-005 — Coordinate worker retries, SQS redelivery and DLQ handling

- **Status:** Lab policy implemented; production reconciliation outstanding
- **Context:** Order Processing Modernisation — AWS Application Architecture Masterclass

## Context and problem
Provider failures and circuit-blocked executions must not result in lost business events. The worker maintains `RETRY_PENDING` state while SQS independently manages visibility timeouts, redelivery counters, and dead-letter redrive.

## Decision
When the provider is unavailable or the circuit blocks processing, release the DynamoDB processing claim, schedule retry approximately 30 seconds ahead, and change SQS visibility to 40 seconds without deleting the message. A queue redrive policy with a maximum receive count of five moves repeatedly received messages to the DLQ.

## Alternatives considered
- **Immediate repeated retries:** simple but risks retry storms and magnifying provider outages.
- **Dedicated retry queues or delayed re-enqueueing:** more control over timing and retry budget, with more components.
- **SQS-only retries without a processing ledger:** simpler, but weaker linkage to business-event state and ownership.

## Consequences and trade-offs
The application and SQS apply separate retry budgets. After DLQ redrive, a DynamoDB event may remain `RETRY_PENDING` even though the main queue no longer contains it. Circuit-blocked requests may also consume receive attempts despite not actually reaching the provider. DLQ records require investigation, controlled redrive, and status reconciliation; purging is only appropriate for deliberate lab cleanup.

## Validation and evidence
Logs showed `PROVIDER_UNAVAILABLE`, `retry_pending_scheduled`, `message_visibility_changed`, and `receiveCount: 5`. The user confirmed the failed message was in the DLQ before purging that lab queue.

## Production reconsideration criteria
Define the total retry budget, maximum elapsed age, different error categories, DLQ alarms and redrive runbooks, a terminal failure status, and reconciliation between business status and queue disposition. Align retry visibility with worker and workflow timeouts.
