# AWS Order Processing Modernisation

**A Solutions Architecture lab: from synchronous order processing to event-driven processing with a transactional outbox and resilience controls.**

> **Status:** Educational proof of concept, not a production deployment. The core integrated happy path and selected failure scenarios have been exercised. Some resilience and operational controls remain incomplete; see [Known limitations](#known-limitations-and-production-considerations).

## The problem

The original Node.js/Express `POST /orders` endpoint simulated payment (~500 ms), inventory (~300 ms), and email notification (~15 seconds) within the HTTP request. A slow notification dependency therefore delayed order confirmation, although email delivery was not essential to confirming the order.

**Architecture objective:** Reduce customer-facing latency and isolate notification failures without losing the intent to notify, while understanding the consistency and operational trade-offs introduced by asynchronous delivery.

## Architecture evolution

| Stage | Design | Why it changed |
| --- | --- | --- |
| **1 — Synchronous baseline** | Order API waits for payment, inventory and simulated email processing | Establish a measurable baseline and expose coupling |
| **2 — Event-driven** | Order API publishes an `OrderConfirmed` event to Amazon SQS; a Node.js Email Worker consumes it | Separate order confirmation from notification processing |
| **3 — Reliability-enhanced** | Local SQLite transaction writes the order and outbox event; a separate publisher sends events to SQS. The worker uses DynamoDB idempotency and Step Functions/Lambda for provider orchestration | Address dual-write risk, redelivery, retries and provider failures |

The original baseline is preserved in the local Git tag `v1.0-synchronous-baseline` (publish the tag when the repository is pushed). The `server_B4_SQS.js` file is also retained as a historical reference.

### Architecture diagrams

The project contains editable diagrams and PNG exports under [`Design Documents/Event Driven Architecture/`](Design%20Documents/Event%20Driven%20Architecture/):

- **Synchronous baseline:** `Synchronous-baseline-01.drawio` and `EDA Order Processing Lab 1.png`
- **Initial asynchronous design:** `EDA Order Processing Lab 2 - Async Order.drawio` and `.png`
- **Extended reliability design:** `EDA Order Processing Lab 3 - Async Order.drawio` and `.png`

The extended diagram shows the intended system and should be read alongside the limitations documented below. **The Email Worker**, not the DynamoDB processing table, initiates the Step Functions execution after acquiring a processing claim.

## How the integrated design works

1. The **Order API** simulates payment and inventory and commits an order plus an `OrderConfirmed` outbox record in one SQLite transaction. It returns `CONFIRMED` with `notificationStatus: PENDING` without waiting for notification processing.
2. The **Outbox Publisher** polls `PENDING` records, sends their payloads to **Amazon SQS**, and marks them `PUBLISHED` after SQS acknowledgement. Duplicate publication remains possible if the publisher crashes between those two operations.
3. The self-managed **Node.js Email Worker** long-polls SQS (up to 20 seconds per request), validates the event and attempts a conditional `PutItem` in **DynamoDB** (`attribute_not_exists(eventId)`). It uses claim tokens and leases to coordinate retries and recovery.
4. **After acquiring ownership**, the worker calls `StartExecution` on **AWS Step Functions** and polls `DescribeExecution` for the workflow outcome. Step Functions reads a separate DynamoDB circuit-state item and invokes a **Lambda email-provider simulator** when permitted.
5. On `PROVIDER_SUCCEEDED`, the worker conditionally records `COMPLETED` in the processing table, then deletes the SQS message. On `PROVIDER_UNAVAILABLE` or `CIRCUIT_BLOCKED`, it records `RETRY_PENDING` and adjusts SQS visibility. Technical/unknown outcomes are not acknowledged as successful.

Three different forms of state must not be confused:

| Store | Example states | What it means |
| --- | --- | --- |
| SQLite outbox | `PENDING`, `PUBLISHED` | Was publication to SQS acknowledged? |
| DynamoDB event-processing table | `PROCESSING`, `RETRY_PENDING`, `COMPLETED` | Who owns the event and has the business operation completed? |
| DynamoDB circuit-breaker table | `CLOSED`, `OPEN`, `HALF_OPEN` | Is it appropriate to invoke the simulated provider? |

## Technologies

Node.js, Express, SQLite (`node:sqlite`), Amazon SQS and DLQ, Amazon DynamoDB, AWS Step Functions (Standard workflow), AWS Lambda, AWS SDK for JavaScript v3, Git and Postman. The application processes a **simulated** order and email provider; no real payments or emails are made.

## Repository contents

```text
.
├── server.js                   # Current Order API (transactional outbox)
├── server_B4_SQS.js            # Historical synchronous implementation
├── order-outbox.js             # Atomic order + outbox SQLite write
├── outbox-publisher.js         # Local SQLite-to-SQS publisher
├── workers/
│   └── email-worker.js         # SQS consumer, claims, workflow calls, acknowledgement
├── tests/                      # Baseline and lab test scripts
│   └── docs/test-results/      # Preserved baseline test evidence
├── Project Screenshots/        # Baseline Postman evidence
├── Design Documents/
│   └── Event Driven Architecture/  # Editable draw.io diagrams and exports
├── package.json
├── package-lock.json
└── .gitignore
```

**Not yet packaged as code in this local file inventory:** the deployed Step Functions ASL definition and Lambda simulator. They must be exported, sanitised and added to the repository before the project can be considered fully reproducible. The repository currently does not include end-to-end infrastructure provisioning.

## Running the lab (existing AWS resources required)

**Prerequisites:** A compatible Node.js release supporting `node:sqlite`, npm, AWS credentials configured for `eu-west-2`, and provisioned SQS/DLQ, DynamoDB tables, Step Functions state machine and Lambda simulator. This repository is **not** currently a one-command AWS deployment.

Install dependencies:

```bash
npm ci
```

Configure these environment variables **in each terminal where needed**, without committing secrets or `.env` files:

```bash
export SQS_QUEUE_URL="<your-sqs-queue-url>"
export EMAIL_CIRCUIT_STATE_MACHINE_ARN="<your-standard-state-machine-arn>"
# Optional, if different from the default table name:
export IDEMPOTENCY_TABLE="order-event-processing-dev"
```

Start each process in its own terminal, from the project root:

```bash
npm start                 # Order API: http://127.0.0.1:3000
npm run start:publisher   # Outbox Publisher
npm run start:worker      # Email Worker
```

Submit a test order using Postman or `curl`:

```bash
curl -X POST http://127.0.0.1:3000/orders \
  -H 'Content-Type: application/json' \
  -d '{}'
```

A normal API response contains `orderId`, `eventId`, `status: CONFIRMED`, `notificationStatus: PENDING`, and `durationMs`. **The HTTP response does not report eventual email completion.** Inspect worker logs, the DynamoDB processing item, and Step Functions execution history to follow the asynchronous outcome.

**Controlled failure injection (lab only):** Starting the Order API with `SIMULATE_EMAIL_PROVIDER_FAILURE=true` adds `simulateFailure: true` to *new* events. The Lambda simulator throws `EmailProviderUnavailable` for those events. This flag persists in an event after it has been created; turn it off before generating normal test events. `SIMULATE_DELETE_FAILURE=true` on the worker simulates an exception after DynamoDB completion and before SQS deletion. Use disposable AWS resources and monitor the DLQ during these exercises.

> The npm script `test:baseline` is a convenience entry point for the historical test file, not a complete automated regression suite. Check the script's assumptions before running it against the modernised API.

## Evidence from the lab

| Scenario | Evidence / observed result |
| --- | --- |
| Order and outbox integration | Same order ID in both tables; event ID consistency verified after fixing an initial duplicate-UUID defect |
| Fast order response | Individual responses of **823 ms** and **845 ms** observed (not a statistical benchmark) |
| Publisher integration | SQS returned a `MessageId`; publisher recorded `PUBLISHED` |
| Independent SQS buffering | One event had `queueWaitMs: 1,464,979` (~24 min 25 sec) before worker consumption |
| Consumer happy path | Event claimed, simulated provider succeeded, processing marked `COMPLETED`, SQS message deleted |
| Step Functions integration | `PROVIDER_SUCCEEDED` observed; workflow duration **1,166 ms** in one execution |
| Failure and retry | `PROVIDER_UNAVAILABLE`, `RETRY_PENDING`, and `ChangeMessageVisibility` observed |
| DLQ | Repeatedly failing message reached receive count 5 and was confirmed moved to DLQ; lab DLQ was later purged |
| Missed SQS deletion | Failure-injection test user-confirmed; complete redelivery logs should be archived |
| Circuit recovery | Circuit later observed as `CLOSED`, failures `0`; a complete integrated `OPEN → HALF_OPEN → CLOSED` history was **not** independently archived |

These observations refer to different test conditions. They should not be treated as directly comparable performance measurements.

## Architectural decisions and trade-offs

- **SQS instead of synchronous notification:** isolates the order response and buffers work, but introduces eventual consistency and at-least-once delivery.
- **Transactional outbox:** atomically records the order and publication intent, but adds a publisher and does not guarantee exactly-once SQS publication.
- **DynamoDB processing claims:** conditional writes provide ownership coordination, while lease expiry, reclaims and external side effects require careful design.
- **Step Functions + shared DynamoDB circuit state:** illustrates explicit orchestration and shared failure management, at the cost of added complexity, latency and orchestration charges. A simpler implementation may be preferable for some production workloads.
- **Self-managed worker:** makes the consumer lifecycle visible for learning, but is not yet hosted as a production service.

Formal ADR documents will be added as a separate documentation step.

## Known limitations and production considerations

This proof of concept is **not production-ready**. In particular:

- Local SQLite and locally running API/publisher/worker are not highly available deployments.
- Concurrent publisher coordination and atomic publish/mark behaviour are not implemented; duplicate events are possible.
- Claims guard DynamoDB state, **not** all external side effects. An email provider's idempotency key or a reconciliation design would be needed for stronger guarantees.
- A workflow may continue running after the worker times out; a retry can accidentally create a second execution unless uncertain outcomes are reconciled.
- Workflow timeout, DynamoDB claim lease, SQS visibility and redrive policy need coordinated sizing and testing.
- SQS DLQ transfer can leave a DynamoDB event marked `RETRY_PENDING`, requiring operational reconciliation.
- The `HALF_OPEN` circuit recovery probe lacks stale-owner recovery. The fixed five-second wait is measured from entering the wait, not `openedAtIso`.
- Full IaC, least-privilege deployment roles, CI/CD, load testing, dashboards, alerting, runbooks and production security reviews are not included.
- The complete circuit-breaker recovery path was not independently evidenced in the final integrated test record.

## Git history and project context

The first local tagged commit, `v1.0-synchronous-baseline`, preserves the baseline application, performance scripts and test screenshots. Later work extends that baseline to event-driven processing and reliability controls.

This project demonstrates the **architectural reasoning and validation process**: start with a business problem; evaluate options; implement a targeted change; deliberately test failure conditions; identify unexpected interactions; and revise the design and diagrams to match observed behaviour.

---

**Portfolio project:** 23GC — AWS Application Architecture Masterclass. This repository documents an educational lab and does not represent a live customer workload.
