const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "api-gateway",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();

async function connectProducer() {
  try {
    await producer.connect();
    console.log("✅ Kafka Producer connected");
  } catch (err) {
    console.warn("⚠️  Kafka non disponible:", err.message);
  }
}

module.exports = { producer, connectProducer };