
"use strict";

const express = require("express");
const { randomUUID } = require("node:crypto");
const { performance } = require("node:perf_hooks");
const { createOrderWithOutbox } = require("./order-outbox");

// ==================================================
// 1. EXPRESS CONFIGURATION
// ==================================================

const app = express();

app.use(express.json());

// ==================================================
// 2. FAILURE SIMULATION CONFIGURATION
// ==================================================

// Lab-only setting.
//
// When enabled, new OrderConfirmed events include
// simulateFailure: true.
//
// The flag travels through:
// SQLite Outbox -> SQS -> Email Worker ->
// Step Functions -> Lambda.
//
// The Lambda simulator uses this flag to throw
// EmailProviderUnavailable.

const SIMULATE_EMAIL_PROVIDER_FAILURE =
  process.env.SIMULATE_EMAIL_PROVIDER_FAILURE === "true";

// ==================================================
// 3. UTILITIES
// ==================================================

const sleep = ms =>
  new Promise(resolve => setTimeout(resolve, ms));

async function simulateService(name, delayMs, orderId) {
  const start = performance.now();

  await sleep(delayMs);

  console.log(JSON.stringify({
    event: "service_completed",
    service: name,
    orderId,
    durationMs: Math.round(performance.now() - start)
  }));
}

// ==================================================
// 4. ORDER API
// ==================================================

app.post("/orders", async (req, res) => {
  const orderId = randomUUID();
  const start = performance.now();

  try {

    // ----------------------------------------------
    // Step 1: Simulate payment processing
    // ----------------------------------------------

    await simulateService("Payment", 500, orderId);

    // ----------------------------------------------
    // Step 2: Simulate inventory processing
    // ----------------------------------------------

    await simulateService("Inventory", 300, orderId);

    // ----------------------------------------------
    // Step 3: Construct OrderConfirmed event
    // ----------------------------------------------

    // IMPORTANT:
    // Generate the eventId once, here.
    // order-outbox.js must reuse this identifier,
    // not generate a second eventId.

    const event = {
      eventId: randomUUID(),
      eventType: "OrderConfirmed",
      orderId,
      timestamp: new Date().toISOString(),

      // Lab-only provider failure injection.
      simulateFailure:
        SIMULATE_EMAIL_PROVIDER_FAILURE
    };

    // ----------------------------------------------
    // Step 4: Atomic SQLite transaction
    // ----------------------------------------------

    // createOrderWithOutbox() writes:
    //
    // 1. Order -> orders table
    // 2. Event -> outbox table
    //
    // Both writes must be part of the same
    // SQLite transaction.
    //
    // No direct SQS publication occurs here.

    createOrderWithOutbox(orderId, event);

    // ----------------------------------------------
    // Step 5: Return API response
    // ----------------------------------------------

    const durationMs = Math.round(
      performance.now() - start
    );

    console.log(JSON.stringify({
      event: "order_committed_to_outbox",
      orderId,
      eventId: event.eventId,
      publicationStatus: "PENDING",
      simulateFailure: event.simulateFailure,
      durationMs
    }));

    return res.status(200).json({
      orderId,
      eventId: event.eventId,
      status: "CONFIRMED",
      notificationStatus: "PENDING",
      durationMs
    });

  } catch (error) {

    console.error(JSON.stringify({
      event: "order_processing_error",
      orderId,
      error: error.message
    }));

    return res.status(500).json({
      orderId,
      status: "ERROR",
      message: "The operation could not be completed"
    });
  }
});

// ==================================================
// 5. START ORDER API
// ==================================================

app.listen(3000, "127.0.0.1", () => {
  console.log(JSON.stringify({
    event: "order_api_started",
    host: "127.0.0.1",
    port: 3000,
    simulateEmailProviderFailure:
      SIMULATE_EMAIL_PROVIDER_FAILURE,
    timestamp: new Date().toISOString()
  }));
});
