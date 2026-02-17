const { Kafka } = require("kafkajs");
const { DefaultAzureCredential, ClientSecretCredential } = require("@azure/identity");

const bootstrapServers = process.env.KAFKA_BOOTSTRAP_SERVERS || "kafka-broker.example.com:9094";
const groupId = process.env.KAFKA_GROUP_ID || "my-consumer-group";
const topic = process.env.KAFKA_TOPIC || "my-topic";
const autoOffsetReset = process.env.KAFKA_AUTO_OFFSET_RESET || "earliest";
const securityProtocol = process.env.KAFKA_SECURITY_PROTOCOL || "SASL_SSL";
const enableInsecureSsl = (process.env.KAFKA_ENABLE_INSECURE_SSL || "false") === "true";
const sslCaLocation = process.env.KAFKA_SSL_CA_LOCATION || "";

const clientId = process.env.AZURE_CLIENT_ID;
const tenantId = process.env.AZURE_TENANT_ID;
const clientSecret = process.env.AZURE_CLIENT_SECRET;
const scope = `${clientId}/.default`;

const credential = tenantId && clientSecret
  ? new ClientSecretCredential(tenantId, clientId, clientSecret)
  : new DefaultAzureCredential();

async function getOAuthToken() {
  const token = await credential.getToken(scope);
  return {
    value: token.token,
  };
}

const ssl = securityProtocol.toUpperCase().includes("SSL")
  ? {
      rejectUnauthorized: !enableInsecureSsl,
      ...(sslCaLocation ? { ca: [require("fs").readFileSync(sslCaLocation, "utf-8")] } : {}),
    }
  : undefined;

const kafka = new Kafka({
  clientId: "kafka-example-js-consumer",
  brokers: bootstrapServers.split(","),
  ssl,
  sasl: {
    mechanism: "oauthbearer",
    oauthBearerProvider: getOAuthToken,
  },
});

const consumer = kafka.consumer({
  groupId,
  fromBeginning: autoOffsetReset === "earliest",
});

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic });

  console.log(`Subscribed to topic: ${topic}`);
  console.log("Waiting for messages... Press Ctrl+C to exit.");

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(
        `Received message at ${topic}-${partition}@${message.offset}:\n` +
        `  Key: ${message.key?.toString()}\n` +
        `  Value: ${message.value?.toString()}\n` +
        `  Timestamp: ${new Date(Number(message.timestamp)).toISOString()}`
      );
    },
  });
}

async function shutdown() {
  console.log("\nClosing consumer...");
  await consumer.disconnect();
  console.log("Consumer closed.");
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

main().catch((err) => {
  console.error("Consumer error:", err);
  process.exit(1);
});
