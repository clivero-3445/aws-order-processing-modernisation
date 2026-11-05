
const fs = require("node:fs");
const { performance } = require("node:perf_hooks");

const URL = "http://127.0.0.1:3000/orders";

// Fixed test inputs make future comparisons repeatable.
const delays = [100, 300, 500, 1000, 2000, 5000];
const results = [];

async function runTest(iteration) {
  const emailDelayMs = delays[(iteration - 1) % delays.length];
  const start = performance.now();

  try {
    const response = await fetch(URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        emailDelayMs,
        failEmail: false
      })
    });

    const durationMs = Math.round(performance.now() - start);

    results.push({
      iteration,
      emailDelayMs,
      responseTimeMs: durationMs,
      status: response.status
    });

    console.log(
      `Test ${iteration}: ${durationMs} ms, HTTP ${response.status}`
    );
  } catch (error) {
    results.push({
      iteration,
      emailDelayMs,
      responseTimeMs: Math.round(performance.now() - start),
      status: "NETWORK_ERROR"
    });
    console.error(`Test ${iteration}: ${error.message}`);
  }
}

function percentile(sorted, p) {
  const index = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, index)];
}

async function main() {
  for (let i = 1; i <= 30; i++) {
    await runTest(i);
  }

  const times = results.map(r => r.responseTimeMs)
    .sort((a, b) => a - b);

  const average = times.reduce((a, b) => a + b, 0) / times.length;

  const summary = {
    requests: results.length,
    successful: results.filter(r => r.status === 200).length,
    averageMs: Math.round(average),
    p50Ms: percentile(times, 50),
    p95Ms: percentile(times, 95),
    p99Ms: percentile(times, 99),
    maximumMs: Math.max(...times)
  };

  const path = require("node:path");
  const folder = path.join(__dirname, "docs", "test-results", "lab-1-3");
  fs.mkdirSync(folder, { recursive: true });

  const csv = [
    "iteration,emailDelayMs,responseTimeMs,status",
    ...results.map(r =>
      `${r.iteration},${r.emailDelayMs},${r.responseTimeMs},${r.status}`
    )
  ].join("\n");

  fs.writeFileSync(`${folder}/baseline-results.csv`, csv);
  fs.writeFileSync(
    `${folder}/baseline-summary.json`,
    JSON.stringify(summary, null, 2)
  );

  console.log("\nBASELINE RESULTS");
  console.table(summary);
}

main().catch(console.error);