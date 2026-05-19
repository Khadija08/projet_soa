const { Kafka } = require("kafkajs");
const db = require("./database");

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({
  groupId: "order-group",
});

async function connectConsumer() {
  try {
    await consumer.connect();
    console.log("✅ Kafka Consumer connected");

    await consumer.subscribe({
      topic: "order-created",
      fromBeginning: true,
    });

    console.log("📡 Waiting for Kafka messages...");

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const order = JSON.parse(message.value.toString());
          console.log("📥 New Kafka message received:", order);

          db.run(
            `INSERT INTO orders (id, userId, productId, quantity, status)
             VALUES (?, ?, ?, ?, ?)`,
            [order.id, order.userId, order.productId, order.quantity, order.status],
            function (err) {
              if (err) {
                console.log("❌ SQLite error:", err.message);
              } else {
                console.log("✅ Order saved with ID:", order.id);
              }
            }
          );
        } catch (err) {
          console.log("❌ Kafka processing error:", err.message);
        }
      },
    });
  } catch (err) {
    console.warn("⚠️  Kafka non disponible:", err.message);
  }
}

module.exports = { connectConsumer };