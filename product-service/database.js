const sqlite3 = require("sqlite3").verbose();

const db = new sqlite3.Database("./products.db", (err) => {
  if (err) {
    console.error("Database error:", err.message);
  } else {
    console.log("Connected to products SQLite database");
  }
});

db.serialize(() => {
  db.run(`
    CREATE TABLE IF NOT EXISTS products (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      description TEXT,
      price REAL NOT NULL,
      stock INTEGER NOT NULL DEFAULT 0
    )
  `);

  // Insérer des produits de démo
  db.get("SELECT COUNT(*) as c FROM products", [], (err, row) => {
    if (!err && row.c === 0) {
      db.run(`INSERT INTO products (name, description, price, stock) VALUES
        ('iPhone 15', 'Smartphone Apple', 1299.99, 50),
        ('Samsung Galaxy S24', 'Smartphone Samsung', 999.99, 30),
        ('MacBook Pro', 'Laptop Apple', 2499.99, 20),
        ('AirPods Pro', 'Écouteurs Apple', 279.99, 100)`
      );
      console.log("✅ Produits de démo insérés");
    }
  });
});

module.exports = db;