const { Kafka } = require("kafkajs");
const { DefaultAzureCredential, ClientSecretCredential } = require("@azure/identity");
const os = require("os");

const bootstrapServers = process.env.KAFKA_BOOTSTRAP_SERVERS || "kafka-broker.example.com:9094";
const topic = process.env.KAFKA_TOPIC || "my-topic";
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
  clientId: "kafka-example-js-producer",
  brokers: bootstrapServers.split(","),
  ssl,
  sasl: {
    mechanism: "oauthbearer",
    oauthBearerProvider: getOAuthToken,
  },
});

const producer = kafka.producer();

let running = true;

async function main() {
  await producer.connect();

  console.log(`Producing to topic: ${topic}`);
  console.log("Publishing current time every second... Press Ctrl+C to exit.");

  const hostname = os.hostname();

  while (running) {
    const message = new Date().toISOString();
    try {
      const result = await producer.send({
        topic,
        messages: [{ key: hostname, value: message }],
      });

      for (const record of result) {
        console.log(
          `Produced message to ${record.topicName}-${record.partition}@${record.baseOffset}: ${message}`
        );
      }
    } catch (err) {
      console.error("Produce error:", err.message);
    }

    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
}

async function shutdown() {
  console.log("\nClosing producer...");
  running = false;
  await producer.disconnect();
  console.log("Producer closed.");
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

main().catch((err) => {
  console.error("Producer error:", err);
  process.exit(1);
});
