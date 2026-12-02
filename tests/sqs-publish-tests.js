
const {
  SQSClient,
  SendMessageCommand
} = require("@aws-sdk/client-sqs");

const { randomUUID } = require("node:crypto");

const client = new SQSClient({
  region: "eu-west-2"
});

async function main() {
  const queueUrl = process.env.SQS_QUEUE_URL;

  if (!queueUrl) {
    throw new Error("SQS_QUEUE_URL is not configured");
  }

  const event = {
    eventId: randomUUID(),
    eventType: "OrderConfirmed",
    orderId: "ORD-1001",
    timestamp: new Date().toISOString()
  };

  const response = await client.send(
    new SendMessageCommand({
      QueueUrl: queueUrl,
      MessageBody: JSON.stringify(event)
    })
  );

  console.log("Message successfully accepted by SQS");
  console.log("SQS Message ID:", response.MessageId);
  console.log("Event:", event);
}

main().catch(error => {
  console.error("Publishing failed:", error);
  process.exitCode = 1;
});