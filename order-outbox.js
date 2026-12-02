
const { DatabaseSync } = require("node:sqlite");
const path = require("node:path");
const { randomUUID } = require("node:crypto");

const DB_FILE = path.join(
  __dirname,
  "tests",
  "data",
  "outbox-lab.db"
);

const db = new DatabaseSync(DB_FILE);

function createOrderWithOutbox(orderId, orderEvent) {
  const now = new Date().toISOString();
  const eventId = orderEvent.eventId;

  db.exec("BEGIN TRANSACTION");

  try {
    // 1. Store the business order
    db.prepare(`
      INSERT INTO orders (orderId, status, createdAt)
      VALUES (?, ?, ?)
    `).run(orderId, "CONFIRMED", now);

    // 2. Store the event for later publication
    db.prepare(`
      INSERT INTO outbox
        (eventId, orderId, eventType, payload, status, createdAt)
      VALUES (?, ?, ?, ?, ?, ?)
    `).run(
      eventId,
      orderId,
      "OrderConfirmed",
      JSON.stringify(orderEvent),
      "PENDING",
      now
    );

    // 3. Commit both changes atomically
    db.exec("COMMIT");

    return { orderId, eventId };

  } catch (error) {
    db.exec("ROLLBACK");
    throw error;
  }
}

module.exports = { createOrderWithOutbox };
