
"use strict";

// Lab 2.12 - Combined Retry and Circuit Breaker

const MAX_ATTEMPTS = 3;
const BASE_DELAY_MS = 200;
const FAILURE_THRESHOLD = 3;
const CIRCUIT_RESET_MS = 5000;

// Circuit breaker state
let circuitState = "CLOSED";
let failedOperations = 0;
let circuitOpenedAt = null;

// Simulated provider state
let providerHealthy = false;
let providerCallCount = 0;

// Simulated clock for circuit reset testing
let simulatedTimeMs = 0;

// -------------------------------------------
// Utilities
// -------------------------------------------

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function log(message) {
  console.log(`[${simulatedTimeMs}ms] ${message}`);
}

function advanceTime(ms) {
  simulatedTimeMs += ms;
  log(`Advanced simulated clock by ${ms}ms`);
}

function retryDelay(attempt) {
  const maximumDelay =
    BASE_DELAY_MS * Math.pow(2, attempt - 1);

  return Math.floor(Math.random() * maximumDelay);
}

// -------------------------------------------
// Simulated Email Provider
// -------------------------------------------

async function callEmailProvider() {
  providerCallCount++;

  log(`HTTP provider call #${providerCallCount}`);

  if (!providerHealthy) {
    return { status: 503 };
  }

  return { status: 200 };
}

// -------------------------------------------
// Retry Policy
// -------------------------------------------

async function sendWithRetry() {
  for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
    const response = await callEmailProvider();

    log(`Attempt ${attempt}: HTTP ${response.status}`);

    if (response.status === 200) {
      return true;
    }

    if (response.status !== 503) {
      throw new Error(
        `Non-retryable response: ${response.status}`
      );
    }

    if (attempt === MAX_ATTEMPTS) {
      throw new Error("Provider retry limit exceeded");
    }

    const delay = retryDelay(attempt);

    log(`Backoff with jitter: ${delay}ms`);
    await sleep(delay);
  }
}

// -------------------------------------------
// Circuit Breaker
// -------------------------------------------

async function executeEmailOperation(operationId) {
  log(`Starting operation ${operationId}`);

  if (circuitState === "OPEN") {
    const elapsed = simulatedTimeMs - circuitOpenedAt;

    if (elapsed < CIRCUIT_RESET_MS) {
      log("Circuit OPEN - provider call blocked");
      return;
    }

    circuitState = "HALF_OPEN";
    log("Circuit changed to HALF_OPEN");
  }

  try {
    await sendWithRetry();

    failedOperations = 0;

    if (circuitState === "HALF_OPEN") {
      circuitState = "CLOSED";
      circuitOpenedAt = null;
      log("Recovery successful - circuit CLOSED");
    }

    log(`Operation ${operationId}: SUCCESS`);

  } catch (error) {
    failedOperations++;

    log(`Operation ${operationId}: ${error.message}`);

    if (
      circuitState === "HALF_OPEN" ||
      failedOperations >= FAILURE_THRESHOLD
    ) {
      circuitState = "OPEN";
      circuitOpenedAt = simulatedTimeMs;
      log("Circuit changed to OPEN");
    }
  }

  log(
    `Circuit=${circuitState}, ` +
    `failedOperations=${failedOperations}`
  );
}

// -------------------------------------------
// Test Scenarios
// -------------------------------------------

async function main() {
  log("Starting combined resilience test");

  // Provider is unavailable.
  // Each operation exhausts three HTTP attempts.

  await executeEmailOperation("ORDER-001");
  await executeEmailOperation("ORDER-002");
  await executeEmailOperation("ORDER-003");

  // Circuit should now be OPEN.
  // This operation must not reach the provider.

  const callsBefore = providerCallCount;

  await executeEmailOperation("ORDER-004");

  log(
    "Additional provider calls while OPEN: " +
    (providerCallCount - callsBefore)
  );

  // Simulate provider recovery.
  providerHealthy = true;
  advanceTime(5000);

  // First subsequent operation is the recovery probe.
  await executeEmailOperation("ORDER-005");

  // Normal operation resumes.
  await executeEmailOperation("ORDER-006");

  log(`Total HTTP provider calls: ${providerCallCount}`);
}

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
