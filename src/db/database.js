// src/db/database.js
// Embedded Analytical Lakehouse SQLite Connector (Node.js Built-in node:sqlite, Zero Dependencies)

const fs = require("node:fs");
const path = require("node:path");
const { DatabaseSync } = require("node:sqlite");

const DEFAULT_DB_PATH = path.join(__dirname, "../../data/lakehouse.db");
const SCHEMA_PATH = path.join(__dirname, "schema.sql");

/**
 * Initialize SQLite Lakehouse connection and enforce schema DDL
 * @param {string} dbPath File path or ":memory:" for isolated tests
 */
function initDatabase(dbPath = DEFAULT_DB_PATH) {
  if (dbPath !== ":memory:") {
    const dir = path.dirname(dbPath);
    if (!fs.existsSync(dir)) {
      fs.mkdirSync(dir, { recursive: true });
    }
  }

  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA foreign_keys = ON;");
  const schemaSql = fs.readFileSync(SCHEMA_PATH, "utf8");
  db.exec(schemaSql);

  return db;
}

module.exports = {
  initDatabase,
  DEFAULT_DB_PATH
};
