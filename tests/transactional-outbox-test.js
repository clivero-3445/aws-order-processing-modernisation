
"use strict";

// Lab 2.14 - Part 2
// Transactional Outbox demonstration

const fs = require("node:fs");
const path = require("node:path");
const { DatabaseSync } = require("node:sqlite");

const DATA_DIR = path.join(__dirname, "data");
const DB_FILE = path.join(DATA_DIR, "outbox-lab.db");

fs.mkdirSync(DATA_DIR, { recursive: true });

const db = new DatabaseSync(DB_FILE);

// -------------------------------------------
// 1. Create our database tables
// -------------------------------------------

db.exec(`
  CREATE TABLE IF NOT EXISTS orders (
    orderId TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    createdAt TEXT NOT NULL
  );

  CREATE TABLE IF NOT EXISTS outbox (
    eventId TEXT PRIMARY KEY,
    orderId TEXT NOT NULL,
    eventType TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL,
    createdAt TEXT NOT NULL,
    FOREIGN KEY (orderId) REFERENCES orders(orderId)
  );
`);

db.exec("PRAGMA foreign_keys = ON");

// -------------------------------------------
// 2. Define our business operation
// -------------------------------------------

const orderId = "LAB-OUTBOX-002";
const eventId = "LAB-OUTBOX-EVENT-002";
const createdAt = new Date().toISOString();

const event = {
  eventId,
  orderId,
  eventType: "OrderConfirmed",
  timestamp: createdAt
};

// -------------------------------------------
// 3. Begin a database transaction
// -------------------------------------------

try {
  console.log("Beginning database transaction");

  db.exec("BEGIN TRANSACTION");

  // Write 1: Store the confirmed order.
  db.prepare(`
    INSERT INTO orders (
      orderId, status, createdAt
    ) VALUES (?, ?, ?)
  `).run(
    orderId,
    "CONFIRMED",
    createdAt
  );

  console.log("Order inserted");

  // Write 2: Store the event for publishing.
  db.prepare(`
    INSERT INTO outbox (
      eventId,
      orderId,
      eventType,
      payload,
      status,
      createdAt
    ) VALUES (?, ?, ?, ?, ?, ?)
  `).run(
    eventId,
    orderId,
    "OrderConfirmed",
    JSON.stringify(event),
    "PENDING",
    createdAt
  );

  console.log("Outbox event inserted");

  // Both writes are now committed together.
  db.exec("COMMIT");

  console.log("TRANSACTION COMMITTED");

  // Simulate a failure AFTER the commit.
  throw new Error(
    "SIMULATED_CRASH_AFTER_COMMIT"
  );

} catch (error) {
  // A rollback is needed only if the
  // transaction has not yet committed.
  if (db.isTransaction) {
    db.exec("ROLLBACK");
  }

  console.log("APPLICATION ERROR:", error.message);
}

// -------------------------------------------
// 4. Inspect the persisted records
// -------------------------------------------

const savedOrder = db.prepare(`
  SELECT * FROM orders WHERE orderId = ?
`).get(orderId);

const savedEvent = db.prepare(`
  SELECT eventId, orderId, eventType, status
  FROM outbox
  WHERE eventId = ?
`).get(eventId);

console.log("\nPersisted order:");
console.log(savedOrder);

console.log("\nPersisted outbox event:");
console.log(savedEvent);

db.close();
