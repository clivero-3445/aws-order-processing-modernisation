
"use strict";

// Lab 2.12 - Circuit Breaker Demonstration

const FAILURE_THRESHOLD = 3;
const RESET_TIMEOUT_MS = 5000;

let state = "CLOSED";
let consecutiveFailures = 0;
let openedAt = null;

// Simulated clock, so we can test without waiting.
let currentTime = 0;

function log(message) {
  console.log(`[${currentTime}ms] ${message}`);
}

function advanceTime(ms) {
  currentTime += ms;
  log(`Simulated time advanced by ${ms}ms`);
}

// Simulated provider.
// true = healthy, false = unavailable.
async function callProvider(healthy) {
  log("Calling Email provider");

  if (!healthy) {
    throw new Error("HTTP 503 Service Unavailable");
  }

  return "HTTP 200 Email Accepted";
}

async function executeOperation(healthy) {

  // OPEN: don't contact the provider.
  if (state === "OPEN") {
    const elapsed = currentTime - openedAt;

    if (elapsed < RESET_TIMEOUT_MS) {
      log("Circuit OPEN - request blocked");
      return;
    }

    state = "HALF_OPEN";
    log("Circuit changed to HALF_OPEN");
  }

  try {
    const result = await callProvider(healthy);

    log(result);

    consecutiveFailures = 0;

    if (state === "HALF_OPEN") {
      state = "CLOSED";
      openedAt = null;
      log("Provider recovered - circuit CLOSED");
    }

  } catch (error) {
    log(error.message);

    consecutiveFailures++;

    if (
      state === "HALF_OPEN" ||
      consecutiveFailures >= FAILURE_THRESHOLD
    ) {
      state = "OPEN";
      openedAt = currentTime;
      log("Circuit changed to OPEN");
    }
  }

  log(`Current circuit state: ${state}`);
}

// --------------------------------------------
// Run the experiment
// --------------------------------------------

async function main() {
  log("Starting Circuit Breaker Test");

  // Three failed operations
  await executeOperation(false);
  await executeOperation(false);
  await executeOperation(false);

  // Provider is still unavailable.
  // Circuit should block this request.
  await executeOperation(false);

  // Simulate passage of five seconds.
  advanceTime(5000);

  // Provider has recovered.
  // This becomes our HALF_OPEN probe.
  await executeOperation(true);

  // Normal processing resumes.
  await executeOperation(true);
}

main().catch(console.error);