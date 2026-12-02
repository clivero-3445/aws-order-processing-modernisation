
"use strict";

// Lab 2.14 - Demonstrating the Dual-Write Problem
//
// This experiment deliberately fails AFTER
// persisting an order but BEFORE publishing
// its OrderConfirmed event.
//
// No AWS requests are made in this test.

const fs = require("node:fs/promises");
const path = require("node:path");

// Use a dedicated test data folder.
const DATA_DIR = path.join(__dirname, "data");

const ORDER_FILE = path.join(
  DATA_DIR,
  "dual-write-order.json"
);

const order = {
  orderId: "LAB-OUTBOX-001",
  eventId: "LAB-OUTBOX-EVENT-001",
  status: "CONFIRMED",
  createdAt: new Date().toISOString()
};

// -------------------------------------------
// Step 1 - Persist the business order
// -------------------------------------------

async function saveOrder() {
  await fs.mkdir(DATA_DIR, { recursive: true });

  await fs.writeFile(
    ORDER_FILE,
    JSON.stringify(order, null, 2),
    "utf8"
  );

  console.log("ORDER SAVED");
  console.log(`Order ID: ${order.orderId}`);
  console.log(`File: ${ORDER_FILE}`);
}

// -------------------------------------------
// Step 2 - Publish the event to SQS
// -------------------------------------------

async function publishOrderEvent() {
  // In a real producer, this function would
  // call the SQS SendMessage API.
  //
  // Our deliberate crash prevents this
  // function from being called.

  console.log("Publishing OrderConfirmed to SQS");

  // No actual AWS call is made in Part 1.
}

// -------------------------------------------
// Simulate a crash between the two writes
// -------------------------------------------

async function main() {
  console.log("Starting dual-write experiment");

  await saveOrder();

  console.log(
    "Simulating failure BEFORE SQS publication"
  );

  throw new Error(
    "SIMULATED_CRASH_BEFORE_EVENT_PUBLICATION"
  );

  // Deliberately unreachable:
  await publishOrderEvent();
}

main().catch(error => {
  console.error("APPLICATION FAILED:", error.message);
  process.exitCode = 1;
});