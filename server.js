
const express = require("express");
const { randomUUID } = require("node:crypto");
const { performance } = require("node:perf_hooks");

const app = express();
app.use(express.json());

const sleep = (ms) =>
  new Promise(resolve => setTimeout(resolve, ms));

async function simulateService(
  name, delayMs, orderId, fail = false
) {
  const start = performance.now();

  await sleep(delayMs);

  const durationMs = Math.round(performance.now() - start);

  console.log(JSON.stringify({
    event: "service_completed",
    service: name,
    orderId,
    durationMs,
    result: fail ? "FAILED" : "SUCCESS"
  }));

  if (fail) {
    throw new Error(`${name} service failed`);
  }
}

app.post("/orders", async (req, res) => {
  const orderId = randomUUID();
  const start = performance.now();

  const {
    emailDelayMs = 5000,
    failEmail = false
  } = req.body ?? {};

  if (
    !Number.isInteger(emailDelayMs) ||
    emailDelayMs < 0 ||
    emailDelayMs > 60000 ||
    typeof failEmail !== "boolean"
  ) {
    return res.status(400).json({
      error: "Invalid simulation parameters"
    });
  }

  console.log(JSON.stringify({
    event: "order_received",
    orderId,
    timestamp: new Date().toISOString()
  }));

  try {
    await simulateService("Payment", 500, orderId);
    await simulateService("Inventory", 300, orderId);
    await simulateService(
      "Email", emailDelayMs, orderId, failEmail
    );

    const durationMs = Math.round(performance.now() - start);

    console.log(JSON.stringify({
      event: "order_completed",
      orderId,
      durationMs,
      status: "CONFIRMED"
    }));

    res.status(200).json({
      orderId,
      status: "CONFIRMED",
      durationMs
    });

  } catch (error) {
    const durationMs = Math.round(performance.now() - start);

    console.error(JSON.stringify({
      event: "order_failed",
      orderId,
      durationMs,
      error: error.message
    }));

    res.status(500).json({
      orderId,
      status: "FAILED",
      error: error.message,
      durationMs
    });
  }
});

app.listen(3000, "127.0.0.1", () => {
  console.log("Order API listening on port 3000");
});