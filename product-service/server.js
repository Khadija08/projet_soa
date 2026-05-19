const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const path = require("path");
const db = require("./database");

const PROTO_PATH = path.join(__dirname, "../proto/product.proto");

const packageDef = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true, longs: String, enums: String,
  defaults: true, oneofs: true
});

const productProto = grpc.loadPackageDefinition(packageDef).product;

// ── CreateProduct ─────────────────────────────────────────────
function createProduct(call, callback) {
  const { name, description, price, stock } = call.request;
  db.run(
    `INSERT INTO products (name, description, price, stock) VALUES (?, ?, ?, ?)`,
    [name, description || "", price, stock || 0],
    function (err) {
      if (err) return callback(err);
      callback(null, {
        id: this.lastID,
        name,
        description: description || "",
        price,
        stock: stock || 0
      });
    }
  );
}

// ── GetProducts ───────────────────────────────────────────────
function getProducts(call, callback) {
  db.all(`SELECT * FROM products`, [], (err, rows) => {
    if (err) return callback(err);
    callback(null, { products: rows });
  });
}

// ── GetProduct ────────────────────────────────────────────────
function getProduct(call, callback) {
  const id = parseInt(call.request.id);
  db.get(`SELECT * FROM products WHERE id = ?`, [id], (err, row) => {
    if (err) return callback(err);
    if (!row) {
      return callback({
        code: grpc.status.NOT_FOUND,
        message: "Product not found"
      });
    }
    callback(null, row);
  });
}

// ── UpdateStock ───────────────────────────────────────────────
function updateStock(call, callback) {
  const { id, stock } = call.request;
  db.run(`UPDATE products SET stock = ? WHERE id = ?`, [stock, id], function (err) {
    if (err) return callback(err);
    db.get(`SELECT * FROM products WHERE id = ?`, [id], (err2, row) => {
      if (err2) return callback(err2);
      callback(null, row);
    });
  });
}

// ── Serveur gRPC ──────────────────────────────────────────────
const server = new grpc.Server();

server.addService(productProto.ProductService.service, {
  CreateProduct: createProduct,
  GetProducts:   getProducts,
  GetProduct:    getProduct,
  UpdateStock:   updateStock,
});

server.bindAsync(
  "0.0.0.0:5002",
  grpc.ServerCredentials.createInsecure(),
  (err, port) => {
    if (err) {
      console.error("Error starting server:", err);
      return;
    }
    console.log(`📦 Product Service gRPC running on port ${port}`);
  }
);