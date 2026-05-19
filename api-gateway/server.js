const express    = require("express");
const cors       = require("cors");
const bodyParser = require("body-parser");
const grpc       = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const path       = require("path");
const { graphqlHTTP } = require("express-graphql");
const { buildSchema } = require("graphql");
const { producer, connectProducer } = require("./kafka");

const app = express();
app.use(cors());
app.use(bodyParser.json());

// ── Charger les protos ────────────────────────────────────────
const opts = {
  keepCase: true, longs: String, enums: String,
  defaults: true, oneofs: true
};

const userProto = grpc.loadPackageDefinition(
  protoLoader.loadSync(path.join(__dirname, "../proto/user.proto"), opts)
).user;

const productProto = grpc.loadPackageDefinition(
  protoLoader.loadSync(path.join(__dirname, "../proto/product.proto"), opts)
).product;

const orderProto = grpc.loadPackageDefinition(
  protoLoader.loadSync(path.join(__dirname, "../proto/order.proto"), opts)
).order;

// ── Clients gRPC ──────────────────────────────────────────────
const userClient = new userProto.UserService(
  "localhost:5001", grpc.credentials.createInsecure()
);

const productClient = new productProto.ProductService(
  "localhost:5002", grpc.credentials.createInsecure()
);

const orderClient = new orderProto.OrderService(
  "localhost:5003", grpc.credentials.createInsecure()
);

// ── Kafka ─────────────────────────────────────────────────────
connectProducer();

// ── REST — USERS ──────────────────────────────────────────────
app.post("/users", (req, res) => {
  userClient.RegisterUser(req.body, (err, response) => {
    if (err) return res.status(400).json({ error: err.message });
    res.status(201).json(response);
  });
});

app.post("/login", (req, res) => {
  userClient.LoginUser(req.body, (err, response) => {
    if (err) return res.status(401).json({ error: err.message });
    res.json(response);
  });
});

app.get("/users", (req, res) => {
  userClient.GetUsers({}, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response);
  });
});

// ── REST — PRODUCTS ───────────────────────────────────────────
app.post("/products", (req, res) => {
  productClient.CreateProduct(req.body, (err, response) => {
    if (err) return res.status(400).json({ error: err.message });
    res.status(201).json(response);
  });
});

app.get("/products", (req, res) => {
  productClient.GetProducts({}, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response);
  });
});

app.get("/products/:id", (req, res) => {
  productClient.GetProduct({ id: req.params.id }, (err, response) => {
    if (err) return res.status(404).json({ error: err.message });
    res.json(response);
  });
});

app.put("/products/:id/stock", (req, res) => {
  productClient.UpdateStock(
    { id: parseInt(req.params.id), stock: req.body.stock },
    (err, response) => {
      if (err) return res.status(400).json({ error: err.message });
      res.json(response);
    }
  );
});

// ── REST — ORDERS + KAFKA ─────────────────────────────────────
app.post("/orders", (req, res) => {
  orderClient.CreateOrder(req.body, async (err, response) => {
    if (err) return res.status(400).json({ error: err.message });

    // Publier sur Kafka
    try {
      await producer.send({
        topic: "order-created",
        messages: [{ value: JSON.stringify(response) }]
      });
      console.log("📨 Kafka event sent: order-created");
    } catch (kafkaErr) {
      console.warn("⚠️  Kafka error:", kafkaErr.message);
    }

    res.status(201).json(response);
  });
});

app.get("/orders", (req, res) => {
  orderClient.GetOrders({}, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response);
  });
});

app.get("/orders/:id", (req, res) => {
  orderClient.GetOrder(
    { id: parseInt(req.params.id) },
    (err, response) => {
      if (err) return res.status(404).json({ error: err.message });
      res.json(response);
    }
  );
});

// ── GRAPHQL ───────────────────────────────────────────────────
const schema = buildSchema(`
  type User {
    id: Int
    name: String
    email: String
  }

  type Product {
    id: Int
    name: String
    description: String
    price: Float
    stock: Int
  }

  type Order {
    id: Int
    userId: Int
    productId: Int
    quantity: Int
    status: String
  }

  type Query {
    users: [User]
    products: [Product]
    orders: [Order]
    product(id: String!): Product
  }
`);

const root = {
  users: () => new Promise((resolve, reject) => {
    userClient.GetUsers({}, (err, res) => {
      if (err) reject(err);
      else resolve(res.users);
    });
  }),

  products: () => new Promise((resolve, reject) => {
    productClient.GetProducts({}, (err, res) => {
      if (err) reject(err);
      else resolve(res.products);
    });
  }),

  product: ({ id }) => new Promise((resolve, reject) => {
    productClient.GetProduct({ id }, (err, res) => {
      if (err) reject(err);
      else resolve(res);
    });
  }),

  orders: () => new Promise((resolve, reject) => {
    orderClient.GetOrders({}, (err, res) => {
      if (err) reject(err);
      else resolve(res.orders);
    });
  }),
};

app.use("/graphql", graphqlHTTP({
  schema,
  rootValue: root,
  graphiql: true
}));

// ── Health ────────────────────────────────────────────────────
app.get("/", (req, res) => {
  res.json({
    message: "🛒 E-Commerce API Gateway",
    endpoints: {
      REST_users:    "POST /users | GET /users | POST /login",
      REST_products: "GET/POST /products | GET /products/:id | PUT /products/:id/stock",
      REST_orders:   "GET/POST /orders | GET /orders/:id",
      GraphQL:       "GET/POST /graphql"
    }
  });
});

// ── Start ─────────────────────────────────────────────────────
app.listen(4000, () => {
  console.log("🚀 API Gateway running on port 4000");
  console.log("📍 REST    : http://localhost:4000");
  console.log("🔷 GraphQL : http://localhost:4000/graphql");
});