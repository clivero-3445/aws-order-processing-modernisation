
"use strict";

// ==================================================
// Lab 2.15 - Integrated Transactional Outbox Publisher
//
// Continuously polls SQLite for PENDING events.
// Publishes events to Amazon SQS.
// Marks events PUBLISHED only after SQS acceptance.
//
// Run independently from server.js.
// ==================================================

const path = require("node:path");
const fs = require("node:fs");
const { DatabaseSync } = require("node:sqlite");

const {
  SQSClient,
  SendMessageCommand
} = require("@aws-sdk/client-sqs");

// --------------------------------------------------
// 1. CONFIGURATION
// --------------------------------------------------

const REGION = "eu-west-2";
const QUEUE_URL = process.env.SQS_QUEUE_URL;

const POLL_INTERVAL_MS = 2000;
const BATCH_SIZE = 10;

const DB_FILE = path.join(
  __dirname,
  "tests",
  "data",
  "outbox-lab.db"
);

if (!QUEUE_URL) {
  throw new Error("SQS_QUEUE_URL is not configured");
}

if (!fs.existsSync(DB_FILE)) {
  throw new Error(`SQLite database not found: ${DB_FILE}`);
}

const sqs = new SQSClient({
  region: REGION
});

const db = new DatabaseSync(DB_FILE);

let running = true;

// --------------------------------------------------
// 2. PREPARED SQLITE STATEMENTS
// --------------------------------------------------

const selectPending = db.prepare(`
  SELECT
    eventId,
    orderId,
    eventType,
    payload,
    status
  FROM outbox
  WHERE status = 'PENDING'
  ORDER BY createdAt ASC
  LIMIT ?
`);

const updatePublished = db.prepare(`
  UPDATE outbox
  SET status = 'PUBLISHED'
  WHERE eventId = ?
    AND status = 'PENDING'
`);

// --------------------------------------------------
// 3. RETRIEVE PENDING EVENTS
// --------------------------------------------------

function getPendingEvents() {
  return selectPending.all(BATCH_SIZE);
}

// --------------------------------------------------
// 4. PUBLISH EVENT TO SQS
// --------------------------------------------------

async function publishEvent(event) {
  const payload = JSON.parse(event.payload);

  // Validate event consistency before publication.
  if (
    payload.eventId !== event.eventId ||
    payload.orderId !== event.orderId ||
    payload.eventType !== event.eventType ||
    event.eventType !== "OrderConfirmed"
  ) {
    throw new Error(
      `Outbox payload validation failed: ${event.eventId}`
    );
  }

  console.log(JSON.stringify({
    event: "outbox_event_publishing",
    eventId: event.eventId,
    orderId: event.orderId
  }));

  const result = await sqs.send(
    new SendMessageCommand({
      QueueUrl: QUEUE_URL,
      MessageBody: event.payload
    })
  );

  if (!result.MessageId) {
    throw new Error(
      `SQS did not acknowledge event ${event.eventId}`
    );
  }

  console.log(JSON.stringify({
    event: "outbox_event_accepted_by_sqs",
    eventId: event.eventId,
    messageId: result.MessageId
  }));

  return result.MessageId;
}

// --------------------------------------------------
// 5. UPDATE OUTBOX AFTER SQS ACCEPTANCE
// --------------------------------------------------

function markPublished(eventId, messageId) {
  const result = updatePublished.run(eventId);

  if (result.changes !== 1) {
    throw new Error(
      `Failed to mark event ${eventId} as PUBLISHED`
    );
  }

  console.log(JSON.stringify({
    event: "outbox_event_published",
    eventId,
    messageId,
    status: "PUBLISHED"
  }));
}

// --------------------------------------------------
// 6. PROCESS A BATCH OF EVENTS
// --------------------------------------------------

async function processPendingEvents() {
  const events = getPendingEvents();

  if (events.length === 0) {
    return;
  }

  console.log(JSON.stringify({
    event: "outbox_pending_events_found",
    count: events.length
  }));

  for (const event of events) {
    if (!running) {
      break;
    }

    try {
      // Publish the event to SQS.
      const messageId = await publishEvent(event);

      // Only update SQLite after SQS accepts it.
      markPublished(event.eventId, messageId);

    } catch (error) {
      // Leave event PENDING for a future retry.
      console.error(JSON.stringify({
        event: "outbox_publication_failed",
        eventId: event.eventId,
        error: error.message,
        status: "PENDING"
      }));
    }
  }
}

// --------------------------------------------------
// 7. CONTINUOUS POLLING
// --------------------------------------------------

const sleep = ms =>
  new Promise(resolve => setTimeout(resolve, ms));

async function main() {
  console.log("Integrated Outbox Publisher started");
  console.log(`Database: ${DB_FILE}`);
  console.log(`Polling interval: ${POLL_INTERVAL_MS} ms`);

  while (running) {
    try {
      await processPendingEvents();
    } catch (error) {
      console.error(JSON.stringify({
        event: "outbox_polling_error",
        error: error.message
      }));
    }

    if (running) {
      await sleep(POLL_INTERVAL_MS);
    }
  }

  db.close();
  sqs.destroy();

  console.log("Outbox Publisher stopped");
}

// --------------------------------------------------
// 8. GRACEFUL SHUTDOWN
// --------------------------------------------------

process.on("SIGINT", () => {
  running = false;
});

process.on("SIGTERM", () => {
  running = false;
});

main().catch(error => {
  console.error("Outbox Publisher failed:", error);
  process.exitCode = 1;
});
