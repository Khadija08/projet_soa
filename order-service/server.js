const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const path = require("path");
const db = require("./database");

const { Kafka } = require("kafkajs");

/* =========================
   KAFKA CONFIG
========================= */

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({
  groupId: "order-group",
});

/* =========================
   LOAD PROTO FILES
========================= */

const ORDER_PROTO_PATH = path.join(__dirname, "../proto/order.proto");
const PRODUCT_PROTO_PATH = path.join(__dirname, "../proto/product.proto");

const orderPackageDef = protoLoader.loadSync(ORDER_PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const productPackageDef = protoLoader.loadSync(PRODUCT_PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const orderProto = grpc.loadPackageDefinition(orderPackageDef).order;
const productProto = grpc.loadPackageDefinition(productPackageDef).product;

/* =========================
   PRODUCT CLIENT
========================= */

const productClient = new productProto.ProductService(
  "127.0.0.1:5002",
  grpc.credentials.createInsecure()
);

function getProduct(id) {
  return new Promise((resolve, reject) => {
    productClient.GetProduct({ id }, (err, response) => {
      if (err) return reject(err);

      resolve(response);
    });
  });
}

/* =========================
   ORDER METHODS
========================= */

async function createOrder(call, callback) {
  const { userId, productId, quantity } = call.request;

  try {
    const product = await getProduct(productId);

    if (!product) {
      return callback({
        code: grpc.status.NOT_FOUND,
        message: "Product not found",
      });
    }

    if (product.stock < quantity) {
      return callback({
        code: grpc.status.FAILED_PRECONDITION,
        message: "Not enough stock",
      });
    }

    // NO DATABASE INSERT HERE
    // Kafka will save the order

    callback(null, {
      id: Date.now(),
      userId,
      productId,
      quantity,
      status: "CREATED",
    });
  } catch (error) {
    callback({
      code: grpc.status.INTERNAL,
      message: error.details || error.message || "Internal error",
    });
  }
}

function getOrders(call, callback) {
  db.all("SELECT * FROM orders", [], (err, rows) => {
    if (err) return callback(err);

    callback(null, { orders: rows });
  });
}

function getOrder(call, callback) {
  const { id } = call.request;

  db.get("SELECT * FROM orders WHERE id = ?", [id], (err, row) => {
    if (err) return callback(err);

    if (!row) {
      return callback({
        code: grpc.status.NOT_FOUND,
        message: "Order not found",
      });
    }

    callback(null, row);
  });
}

/* =========================
   GRPC SERVER
========================= */

const server = new grpc.Server();

server.addService(orderProto.OrderService.service, {
  CreateOrder: createOrder,
  GetOrders: getOrders,
  GetOrder: getOrder,
});

/* =========================
   START SERVER
========================= */

server.bindAsync(
  "0.0.0.0:5003",
  grpc.ServerCredentials.createInsecure(),
  async (err, port) => {
    if (err) {
      console.error("Error starting Order Service:", err);
      return;
    }

    console.log(`Order Service gRPC running on port ${port}`);

    server.start();

    /* =========================
       KAFKA CONSUMER
    ========================= */

    await consumer.connect();

    console.log("✅ Kafka Consumer connected");

    await consumer.subscribe({
      topic: "order-created",
      fromBeginning: false,
    });

    console.log("📡 Waiting for Kafka messages...");

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          console.log("🔥 MESSAGE RECEIVED");

          const data = JSON.parse(message.value.toString());

          console.log("📦 New order received from Kafka:", data);

          db.run(
            `INSERT INTO orders (userId, productId, quantity, status)
             VALUES (?, ?, ?, ?)`,
            [
              data.userId,
              data.productId,
              data.quantity,
              "CREATED",
            ],
            function (err) {
              if (err) {
                console.log("❌ DB Error:", err.message);
                return;
              }

              console.log("✅ Order saved with ID:", this.lastID);
            }
          );
        } catch (error) {
          console.log("❌ Kafka Error:", error.message);
        }
      },
    });
  }
);