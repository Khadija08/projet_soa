const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const path = require("path");
const db = require("./database");

const PROTO_PATH = path.join(__dirname, "../proto/user.proto");

const packageDef = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const userProto = grpc.loadPackageDefinition(packageDef).user;

function registerUser(call, callback) {
  const { name, email, password } = call.request;
  db.run(
    `INSERT INTO users (name, email, password) VALUES (?, ?, ?)`,
    [name, email, password],
    function (err) {
      if (err) {
        return callback({
          code: grpc.status.ALREADY_EXISTS,
          message: "Email already exists",
        });
      }
      callback(null, { id: this.lastID, name, email });
    }
  );
}

function loginUser(call, callback) {
  const { email, password } = call.request;
  db.get(
    `SELECT * FROM users WHERE email = ? AND password = ?`,
    [email, password],
    (err, row) => {
      if (err) return callback(err);
      if (!row) {
        return callback({
          code: grpc.status.NOT_FOUND,
          message: "Invalid credentials",
        });
      }
      callback(null, { message: "Login successful" });
    }
  );
}

function getUsers(call, callback) {
  db.all(`SELECT id, name, email FROM users`, [], (err, rows) => {
    if (err) return callback(err);
    callback(null, { users: rows });
  });
}

function getUser(call, callback) {
  const { id } = call.request;
  db.get(
    `SELECT id, name, email FROM users WHERE id = ?`,
    [id],
    (err, row) => {
      if (err) return callback(err);
      if (!row) {
        return callback({
          code: grpc.status.NOT_FOUND,
          message: "User not found",
        });
      }
      callback(null, row);
    }
  );
}

const server = new grpc.Server();

server.addService(userProto.UserService.service, {
  RegisterUser: registerUser,
  LoginUser: loginUser,
  GetUsers: getUsers,
  GetUser: getUser,
});

server.bindAsync(
  "0.0.0.0:5001",
  grpc.ServerCredentials.createInsecure(),
  (err, port) => {
    if (err) {
      console.error("Error starting server:", err);
      return;
    }
    console.log(`👤 User Service gRPC running on port ${port}`);
  }
);