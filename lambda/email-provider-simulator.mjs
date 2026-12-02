
export const handler = async (event) => {
  const orderId = event.orderId || "UNKNOWN";

  const simulateFailure =
    event.simulateFailure === true;

  console.log(JSON.stringify({
    event: "email_provider_request",
    orderId,
    simulateFailure,
    timestamp: new Date().toISOString()
  }));

  if (simulateFailure) {
    const error = new Error(
      "Simulated Email provider HTTP 503"
    );

    error.name = "EmailProviderUnavailable";
    throw error;
  }

  // Simulated successful provider response.
  // No actual email is sent.
  return {
    statusCode: 200,
    message: "Email accepted",
    orderId
  };
};