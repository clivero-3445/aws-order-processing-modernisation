
"use strict";

const { randomUUID } = require("node:crypto");
const {
  SFNClient,
  StartExecutionCommand,
  DescribeExecutionCommand
} = require("@aws-sdk/client-sfn");

const {
  SQSClient,
  ReceiveMessageCommand,
  DeleteMessageCommand,
  ChangeMessageVisibilityCommand
} = require("@aws-sdk/client-sqs");

const {
  DynamoDBClient,
  PutItemCommand,
  GetItemCommand,
  UpdateItemCommand
} = require("@aws-sdk/client-dynamodb");

// ==================================================
// 1. CONFIGURATION
// ==================================================

const REGION = "eu-west-2";
const QUEUE_URL = process.env.SQS_QUEUE_URL;

const TABLE_NAME =
  process.env.IDEMPOTENCY_TABLE ||
  "order-event-processing-dev";

const WORKER_ID = `email-worker-${randomUUID()}`;

const LEASE_SECONDS = 90;

const RETRY_DELAY_SECONDS = 30;
const RETRY_VISIBILITY_SECONDS = 40;

// A Standard Step Functions state machine, supplied via environment variable.
const STATE_MACHINE_ARN = process.env.EMAIL_CIRCUIT_STATE_MACHINE_ARN;
const WORKFLOW_POLL_MS = 1000;

// Keep this below the 90-second DynamoDB claim lease.
const WORKFLOW_TIMEOUT_MS = 70000;

if (!QUEUE_URL || !STATE_MACHINE_ARN) {
  console.error(
    "SQS_QUEUE_URL and EMAIL_CIRCUIT_STATE_MACHINE_ARN are required"
  );
  process.exit(1);
}

const sqs = new SQSClient({ region: REGION });
const dynamodb = new DynamoDBClient({ region: REGION });
const sfn = new SFNClient({ region: REGION });

// ==================================================
// 2. UTILITIES
// ==================================================

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function nowSeconds() {
  return Math.floor(Date.now() / 1000);
}

function log(data) {
  console.log(JSON.stringify({
    ...data,
    timestamp: new Date().toISOString()
  }));
}

// ==================================================
// 3–5. STEP FUNCTIONS: DURABLE SHARED CIRCUIT BREAKER
// ==================================================

// The ASL definition ends in one of four Pass states,
// each writing { result: { outcome: ... } } to the output.
//
// Do NOT interpret Step Functions status SUCCEEDED as
// successful email delivery.

async function processEmailViaWorkflow(event) {
  const start = Date.now();

  const executionName =
    `email-${event.eventId}-${randomUUID()}`;

  const execution = await sfn.send(
    new StartExecutionCommand({
      stateMachineArn: STATE_MACHINE_ARN,
      name: executionName,
      input: JSON.stringify(event)
    })
  );

  log({
    event: "workflow_started",
    eventId: event.eventId,
    executionArn: execution.executionArn
  });

  while (Date.now() - start < WORKFLOW_TIMEOUT_MS) {
    const result = await sfn.send(
      new DescribeExecutionCommand({
        executionArn: execution.executionArn
      })
    );

    if (result.status === "SUCCEEDED") {
      if (!result.output) {
        throw new Error(
          "Workflow succeeded without an output"
        );
      }

      const output = JSON.parse(result.output);
      const outcome = output?.result?.outcome;

      log({
        event: "workflow_completed",
        eventId: event.eventId,
        outcome,
        durationMs: Date.now() - start
      });

      if (
        ![
          "PROVIDER_SUCCEEDED",
          "PROVIDER_UNAVAILABLE",
          "CIRCUIT_BLOCKED",
          "TECHNICAL_FAILURE"
        ].includes(outcome)
      ) {
        throw new Error(
          `Unexpected Step Functions outcome: ${outcome}`
        );
      }

      return outcome;
    }

    if (
      [
        "FAILED",
        "TIMED_OUT",
        "ABORTED",
        "PENDING_REDRIVE"
      ].includes(result.status)
    ) {
      throw new Error(
        `Step Functions execution ended with ${result.status}: ` +
        `${result.error || ""} ${result.cause || ""}`
      );
    }

    await sleep(WORKFLOW_POLL_MS);
  }

  // The workflow may still be running.
  // Do not mark the event COMPLETED.
  // Reconcile the execution before another invocation.

  const error = new Error(
    "Step Functions workflow did not complete within the claim budget"
  );

  error.code = "WORKFLOW_WAIT_TIMEOUT";
  throw error;
}

// ==================================================
// 6. CLAIM A NEW EVENT
// ==================================================

async function claimEvent(event) {
  const claimToken = randomUUID();
  const leaseExpiresAt = nowSeconds() + LEASE_SECONDS;

  try {
    await dynamodb.send(
      new PutItemCommand({
        TableName: TABLE_NAME,

        Item: {
          eventId: { S: event.eventId },
          orderId: { S: event.orderId },
          status: { S: "PROCESSING" },
          workerId: { S: WORKER_ID },
          claimToken: { S: claimToken },

          leaseExpiresAt: {
            N: String(leaseExpiresAt)
          },

          attemptCount: { N: "1" },

          claimedAt: {
            S: new Date().toISOString()
          }
        },

        ConditionExpression:
          "attribute_not_exists(eventId)"
      })
    );

    log({
      event: "event_claimed",
      eventId: event.eventId,
      workerId: WORKER_ID,
      claimToken,
      leaseExpiresAt,
      attemptCount: 1
    });

    return claimToken;

  } catch (error) {
    if (
      error.name === "ConditionalCheckFailedException"
    ) {
      return null;
    }

    throw error;
  }
}

// ==================================================
// 7. READ EXISTING EVENT STATE
// ==================================================

async function getEventStatus(eventId) {
  const result = await dynamodb.send(
    new GetItemCommand({
      TableName: TABLE_NAME,

      Key: {
        eventId: { S: eventId }
      },

      ConsistentRead: true
    })
  );

  if (!result.Item) {
    return null;
  }

  const item = result.Item;

  return {
    eventId: item.eventId?.S,
    orderId: item.orderId?.S,
    status: item.status?.S,
    workerId: item.workerId?.S,
    claimToken: item.claimToken?.S ?? null,

    leaseExpiresAt:
      item.leaseExpiresAt?.N === undefined
        ? null
        : Number(item.leaseExpiresAt.N),

    attemptCount:
      item.attemptCount?.N === undefined
        ? null
        : Number(item.attemptCount.N),

    nextAttemptAt:
      item.nextAttemptAt?.N === undefined
        ? null
        : Number(item.nextAttemptAt.N)
  };
}

// ==================================================
// 8. RECOVER EXPIRED CLAIM
// ==================================================

async function recoverEvent(event) {
  const claimToken = randomUUID();
  const now = nowSeconds();
  const leaseExpiresAt = now + LEASE_SECONDS;

  try {
    const result = await dynamodb.send(
      new UpdateItemCommand({
        TableName: TABLE_NAME,

        Key: {
          eventId: { S: event.eventId }
        },

        UpdateExpression:
          "SET workerId = :worker, " +
          "claimToken = :token, " +
          "leaseExpiresAt = :lease, " +
          "recoveredAt = :recovered " +
          "ADD attemptCount :one",

        ConditionExpression:
          "attribute_exists(eventId) AND " +
          "#st = :processing AND " +
          "leaseExpiresAt < :now",

        ExpressionAttributeNames: {
          "#st": "status"
        },

        ExpressionAttributeValues: {
          ":worker": { S: WORKER_ID },
          ":token": { S: claimToken },
          ":lease": { N: String(leaseExpiresAt) },

          ":recovered": {
            S: new Date().toISOString()
          },

          ":processing": { S: "PROCESSING" },
          ":now": { N: String(now) },
          ":one": { N: "1" }
        },

        ReturnValues: "ALL_NEW"
      })
    );

    log({
      event: "event_recovered",
      eventId: event.eventId,
      workerId: WORKER_ID,
      claimToken,
      leaseExpiresAt,

      attemptCount: Number(
        result.Attributes?.attemptCount?.N
      )
    });

    return claimToken;

  } catch (error) {
    if (
      error.name === "ConditionalCheckFailedException"
    ) {
      return null;
    }

    throw error;
  }
}

// ==================================================
// 9. RECLAIM RETRY_PENDING EVENT
// ==================================================

async function reclaimPendingEvent(event) {
  const claimToken = randomUUID();
  const now = nowSeconds();
  const leaseExpiresAt = now + LEASE_SECONDS;

  try {
    const result = await dynamodb.send(
      new UpdateItemCommand({
        TableName: TABLE_NAME,

        Key: {
          eventId: { S: event.eventId }
        },

        UpdateExpression:
          "SET #st = :processing, " +
          "workerId = :worker, " +
          "claimToken = :token, " +
          "leaseExpiresAt = :lease, " +
          "recoveredAt = :recovered " +
          "REMOVE nextAttemptAt " +
          "ADD attemptCount :one",

        ConditionExpression:
          "#st = :pending AND " +
          "nextAttemptAt <= :now AND " +
          "attribute_not_exists(claimToken) AND " +
          "orderId = :orderId",

        ExpressionAttributeNames: {
          "#st": "status"
        },

        ExpressionAttributeValues: {
          ":pending": { S: "RETRY_PENDING" },
          ":processing": { S: "PROCESSING" },
          ":worker": { S: WORKER_ID },
          ":token": { S: claimToken },
          ":lease": { N: String(leaseExpiresAt) },

          ":recovered": {
            S: new Date().toISOString()
          },

          ":now": { N: String(now) },
          ":orderId": { S: event.orderId },
          ":one": { N: "1" }
        },

        ReturnValues: "ALL_NEW"
      })
    );

    log({
      event: "retry_pending_claimed",
      eventId: event.eventId,
      workerId: WORKER_ID,
      claimToken,

      attemptCount: Number(
        result.Attributes?.attemptCount?.N
      )
    });

    return claimToken;

  } catch (error) {
    if (
      error.name === "ConditionalCheckFailedException"
    ) {
      return null;
    }

    throw error;
  }
}

// ==================================================
// 10. RELEASE EVENT TO RETRY_PENDING
// ==================================================

async function scheduleRetry(event, claimToken, error) {
  const now = nowSeconds();
  const nextAttemptAt = now + RETRY_DELAY_SECONDS;

  await dynamodb.send(
    new UpdateItemCommand({
      TableName: TABLE_NAME,

      Key: {
        eventId: { S: event.eventId }
      },

      UpdateExpression:
        "SET #st = :pending, " +
        "nextAttemptAt = :next, " +
        "lastError = :error, " +
        "retryScheduledAt = :scheduled " +
        "REMOVE workerId, claimToken, leaseExpiresAt",

      ConditionExpression:
        "#st = :processing AND " +
        "claimToken = :token AND " +
        "leaseExpiresAt > :now AND " +
        "orderId = :orderId",

      ExpressionAttributeNames: {
        "#st": "status"
      },

      ExpressionAttributeValues: {
        ":pending": { S: "RETRY_PENDING" },
        ":processing": { S: "PROCESSING" },
        ":token": { S: claimToken },
        ":orderId": { S: event.orderId },
        ":next": { N: String(nextAttemptAt) },
        ":now": { N: String(now) },
        ":error": { S: error.message },

        ":scheduled": {
          S: new Date().toISOString()
        }
      }
    })
  );

  log({
    event: "retry_pending_scheduled",
    eventId: event.eventId,
    nextAttemptAt
  });
}

async function deferMessage(message, event) {
  await sqs.send(
    new ChangeMessageVisibilityCommand({
      QueueUrl: QUEUE_URL,
      ReceiptHandle: message.ReceiptHandle,
      VisibilityTimeout: RETRY_VISIBILITY_SECONDS
    })
  );

  log({
    event: "message_visibility_changed",
    eventId: event.eventId,
    visibilitySeconds: RETRY_VISIBILITY_SECONDS
  });
}

// ==================================================
// 11. COMPLETE EVENT AND ACKNOWLEDGE SQS
// ==================================================

async function completeEvent(event, claimToken) {
  await dynamodb.send(
    new UpdateItemCommand({
      TableName: TABLE_NAME,

      Key: {
        eventId: { S: event.eventId }
      },

      UpdateExpression:
        "SET #st = :completed, " +
        "completedAt = :completedAt",

      ConditionExpression:
        "#st = :processing AND " +
        "claimToken = :token AND " +
        "leaseExpiresAt > :now",

      ExpressionAttributeNames: {
        "#st": "status"
      },

      ExpressionAttributeValues: {
        ":completed": { S: "COMPLETED" },
        ":processing": { S: "PROCESSING" },
        ":token": { S: claimToken },
        ":now": { N: String(nowSeconds()) },

        ":completedAt": {
          S: new Date().toISOString()
        }
      }
    })
  );

  log({
    event: "event_completed",
    eventId: event.eventId,
    orderId: event.orderId
  });
}

async function deleteMessage(message, event) {
  await sqs.send(
    new DeleteMessageCommand({
      QueueUrl: QUEUE_URL,
      ReceiptHandle: message.ReceiptHandle
    })
  );

  log({
    event: "message_deleted",
    eventId: event.eventId,
    messageId: message.MessageId
  });
}

// ==================================================
// 12. HANDLE AN SQS MESSAGE
// ==================================================

async function handleMessage(message) {
  const event = JSON.parse(message.Body);

  const sentTimestamp =
    message.Attributes?.SentTimestamp === undefined
      ? null
      : Number(message.Attributes.SentTimestamp);

  const receiveCount =
    message.Attributes?.ApproximateReceiveCount === undefined
      ? null
      : Number(message.Attributes.ApproximateReceiveCount);

  const queueWaitMs =
    sentTimestamp !== null &&
    Number.isFinite(sentTimestamp)
      ? Math.max(
          0,
          Date.now() - sentTimestamp
        )
      : null;

  log({
    event: "message_received",
    eventId: event.eventId,
    orderId: event.orderId,
    messageId: message.MessageId,
    queueWaitMs,
    receiveCount
  });

  if (
    event.eventType !== "OrderConfirmed" ||
    typeof event.eventId !== "string" ||
    !event.eventId ||
    typeof event.orderId !== "string" ||
    !event.orderId
  ) {
    throw new Error(
      "Invalid OrderConfirmed event"
    );
  }

  let claimToken = await claimEvent(event);

  if (!claimToken) {
    const existing =
      await getEventStatus(event.eventId);

    if (
      existing?.orderId &&
      existing.orderId !== event.orderId
    ) {
      throw new Error(
        "Event ID conflicts with another order"
      );
    }

    if (existing?.status === "COMPLETED") {
      log({
        event: "duplicate_event_skipped",
        eventId: event.eventId
      });

      await deleteMessage(message, event);
      return;
    }

    if (
      existing?.status === "PROCESSING" &&
      Number.isFinite(existing.leaseExpiresAt) &&
      existing.leaseExpiresAt < nowSeconds()
    ) {
      claimToken = await recoverEvent(event);
    }

    if (
      !claimToken &&
      existing?.status === "RETRY_PENDING" &&
      Number.isFinite(existing.nextAttemptAt) &&
      existing.nextAttemptAt <= nowSeconds()
    ) {
      claimToken =
        await reclaimPendingEvent(event);
    }

    if (!claimToken) {
      log({
        event: "event_claim_unavailable",
        eventId: event.eventId,
        existingStatus:
          existing?.status ?? "UNKNOWN",
        action: "message_not_deleted"
      });

      return;
    }
  }

  if (
    process.env.SIMULATE_CRASH_AFTER_CLAIM === "true"
  ) {
    throw new Error(
      "Simulated failure after DynamoDB claim"
    );
  }

  // Step Functions owns the shared circuit state.
  // This worker owns idempotency and SQS acknowledgement.

  const outcome =
    await processEmailViaWorkflow(event);

  if (
    outcome === "PROVIDER_UNAVAILABLE" ||
    outcome === "CIRCUIT_BLOCKED"
  ) {
    const error = new Error(
      `Email provider not available: ${outcome}`
    );

    await scheduleRetry(
      event,
      claimToken,
      error
    );

    await deferMessage(
      message,
      event
    );

    log({
      event: "provider_failure_deferred",
      eventId: event.eventId,
      outcome
    });

    return;
  }

  if (outcome !== "PROVIDER_SUCCEEDED") {
    // TECHNICAL_FAILURE: do not silently treat an
    // uncertain result as successful delivery.

    throw new Error(
      `Technical or unknown Step Functions outcome: ${outcome}`
    );
  }

  await completeEvent(
    event,
    claimToken
  );

  if (
    process.env.SIMULATE_DELETE_FAILURE === "true"
  ) {
    throw new Error(
      "Simulated failure before SQS deletion"
    );
  }

  await deleteMessage(
    message,
    event
  );
}

// ==================================================
// 13. MAIN CONSUMER LOOP
// ==================================================

let running = true;

process.on("SIGINT", () => {
  running = false;

  log({
    event: "worker_shutdown_requested"
  });
});

async function startWorker() {
  log({
    event: "email_worker_started",
    workerId: WORKER_ID,
    region: REGION,
    tableName: TABLE_NAME,
    stateMachineArn: STATE_MACHINE_ARN,
    workflowTimeoutMs: WORKFLOW_TIMEOUT_MS
  });

  while (running) {
    try {
      if (!running) {
        break;
      }

      const response = await sqs.send(
        new ReceiveMessageCommand({
          QueueUrl: QUEUE_URL,
          MaxNumberOfMessages: 1,
          WaitTimeSeconds: 20,

          MessageSystemAttributeNames: [
            "SentTimestamp",
            "ApproximateReceiveCount"
          ]
        })
      );

      for (
        const message of response.Messages || []
      ) {
        try {
          await handleMessage(message);

        } catch (error) {
          log({
            event: "message_processing_error",
            messageId: message.MessageId,
            errorName: error.name,
            errorMessage: error.message
          });
        }
      }

    } catch (error) {
      log({
        event: "worker_error",
        errorName: error.name,
        errorMessage: error.message
      });

      if (running) {
        await sleep(1000);
      }
    }
  }

  log({
    event: "email_worker_stopped"
  });
}

// ==================================================
// 14. START WORKER
// ==================================================

startWorker().catch(error => {
  console.error(
    "Fatal Email worker error:",
    error
  );

  process.exitCode = 1;
});
