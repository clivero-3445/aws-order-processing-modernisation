# ADR-004 — Use Step Functions and DynamoDB for a shared provider circuit breaker

- **Status:** Accepted as a learning implementation; production choice subject to reevaluation
- **Context:** Order Processing Modernisation — AWS Application Architecture Masterclass

## Context and problem
Repeatedly invoking a failing email provider can consume resources and compound an outage. The worker originally included an in-memory circuit breaker, which would not share health state across future worker instances.

## Decision
Use a Standard Step Functions state machine to coordinate provider invocation and circuit recovery; store shared state in `email-provider-circuit-dev`, and invoke `email-provider-simulator-dev` Lambda. The state machine handles `CLOSED`, `OPEN`, and `HALF_OPEN` and returns explicit business outcomes. The Node.js worker starts executions, checks their result using `DescribeExecution`, and owns business-event completion/acknowledgement.

## Alternatives considered
- **Keep a local Node.js circuit breaker:** low latency and simple but not shared across processes.
- **Shared breaker in application code with DynamoDB or Redis:** potentially simpler at high volume, but requires careful concurrency and recovery logic.
- **Step Functions orchestration:** explicit auditable state transitions at the expense of additional API calls, state transitions, latency, and complexity.

## Consequences and trade-offs
The circuit and business-event ownership live in separate DynamoDB tables. A successful Step Functions execution status does **not** imply email success: `result.outcome` can be `PROVIDER_SUCCEEDED`, `PROVIDER_UNAVAILABLE`, `CIRCUIT_BLOCKED`, or `TECHNICAL_FAILURE`. The current OPEN handling waits five seconds from entry into the recovery path, not from `openedAtIso`. HALF_OPEN probe ownership has no automatic stale-probe expiry, and multiple CLOSED-state executions can invoke the provider concurrently.

## Validation and evidence
The integrated happy path returned `PROVIDER_SUCCEEDED`, followed by DynamoDB event completion and SQS deletion. Simulated failure returned `PROVIDER_UNAVAILABLE` and triggered retry scheduling. A later circuit snapshot showed `CLOSED`, zero failures, and no opening timestamp; this snapshot alone does not prove the full `OPEN → HALF_OPEN → CLOSED` recovery path ran in the integrated flow.

## Production reconsideration criteria
Assess actual request volume, observability needs, workflow costs and latency, failure thresholds, circuit-open timestamp logic, probe lease expiry, uncertain executions, and provider-side idempotency. Do not assume Step Functions is always the most appropriate circuit-breaker platform.
