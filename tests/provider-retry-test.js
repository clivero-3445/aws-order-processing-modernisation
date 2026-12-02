
"use strict";

// Lab 2.12 - Simulated Email Provider Retries

const MAX_ATTEMPTS = 3;
const BASE_DELAY_MS = 500;

let providerCallCount = 0;

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

// Simulate an external Email provider.
// First two requests fail, third succeeds.

async function callEmailProvider() {
  providerCallCount++;

  if (providerCallCount <= 3) {
    return {
      status: 503,
      message: "Service Unavailable"
    };
  }

  return {
    status: 200,
    message: "Email accepted"
  };
}

// Calculate exponential backoff with jitter.

function calculateRetryDelay(attempt) {
  const exponentialDelay =
    BASE_DELAY_MS * Math.pow(2, attempt - 1);

  // Full jitter: random delay between 0
  // and the exponential backoff limit.
  return Math.floor(
    Math.random() * exponentialDelay
  );
}

async function sendEmailWithRetry() {
  for (
    let attempt = 1;
    attempt <= MAX_ATTEMPTS;
    attempt++
  ) {
    console.log(`Provider attempt: ${attempt}`);

    const response = await callEmailProvider();

    console.log(
      `Provider returned HTTP ${response.status}`
    );

    if (response.status === 200) {
      console.log(
        "Email operation completed successfully"
      );
      return;
    }

    if (response.status !== 503) {
      throw new Error(
        `Non-retryable HTTP ${response.status}`
      );
    }

    if (attempt === MAX_ATTEMPTS) {
      throw new Error(
        "Maximum provider attempts exceeded"
      );
    }

    const delay = calculateRetryDelay(attempt);

    console.log(
      `Waiting ${delay}ms before retry`
    );

    await sleep(delay);
  }
}

sendEmailWithRetry().catch(error => {
  console.error("Processing failed:", error.message);
  process.exitCode = 1;
});
