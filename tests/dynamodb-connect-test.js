
const {
  DynamoDBClient,
  DescribeTableCommand
} = require("@aws-sdk/client-dynamodb");

const client = new DynamoDBClient({
  region: "eu-west-2"
});

async function main() {
  const response = await client.send(
    new DescribeTableCommand({
      TableName: "order-event-processing-dev"
    })
  );

  console.log(JSON.stringify({
    tableName: response.Table.TableName,
    status: response.Table.TableStatus,
    keySchema: response.Table.KeySchema
  }, null, 2));
}

main().catch(console.error);