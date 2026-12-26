//! Document store over the exact schema the Turso migration PR (#2) uses:
//!
//! ```sql
//! CREATE TABLE documents (
//!   collection TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL,
//!   PRIMARY KEY (collection, id))
//! ```
//!
//! `data` is a JSON document; subcollections are path-encoded in the
//! collection name (e.g. `civilizations/{uid}/cooldowns`), identical to
//! `bot/turso_shim.py`. That means this prototype can read/write the same
//! database file (local SQLite) or Turso database the Python bot uses
//! after the migration — no schema translation.
//!
//! The [`DocumentStore`] trait is the swap boundary: [`SqliteStore`] is
//! implemented and tested. A Turso remote store (libsql crate, env
//! `TURSO_DATABASE_URL` + `TURSO_AUTH_TOKEN`) is the documented next step;
//! it only has to implement these four operations plus transactions.

use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::path::Path;
use std::sync::Mutex;

pub const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS documents (\
    collection TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, \
    PRIMARY KEY (collection, id))";

const UPSERT: &str = "INSERT INTO documents (collection, id, data) VALUES (?1, ?2, ?3) \
    ON CONFLICT (collection, id) DO UPDATE SET data = excluded.data";

/// Minimal document operations every backend must provide.
pub trait DocumentStore: Send + Sync {
    fn get(&self, collection: &str, id: &str) -> Result<Option<Value>>;
    fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()>;
    fn delete(&self, collection: &str, id: &str) -> Result<()>;
    /// All `(id, data)` pairs in a collection, ordered by id.
    fn all(&self, collection: &str) -> Result<Vec<(String, Value)>>;
}

/// Local SQLite store (bundled SQLite via rusqlite). One connection behind
/// a mutex: NationBot's write rate is a few transactions/sec, and
/// `BEGIN IMMEDIATE` transactions give the same no-double-spend guarantee
/// the Python transactional helpers provide.
pub struct SqliteStore {
    conn: Mutex<Connection>,
}

/// Transaction handle handed to [`SqliteStore::transaction`] closures.
pub struct Tx<'a> {
    conn: &'a Connection,
}

impl Tx<'_> {
    pub fn get(&self, collection: &str, id: &str) -> Result<Option<Value>> {
        get_on(self.conn, collection, id)
    }
    pub fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()> {
        put_on(self.conn, collection, id, data)
    }
    pub fn all(&self, collection: &str) -> Result<Vec<(String, Value)>> {
        all_on(self.conn, collection)
    }
}

fn get_on(conn: &Connection, collection: &str, id: &str) -> Result<Option<Value>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT data FROM documents WHERE collection = ?1 AND id = ?2",
            params![collection, id],
            |row| row.get(0),
        )
        .optional()?;
    match raw {
        Some(text) => Ok(Some(
            serde_json::from_str(&text).with_context(|| format!("bad JSON in {collection}/{id}"))?,
        )),
        None => Ok(None),
    }
}

fn put_on(conn: &Connection, collection: &str, id: &str, data: &Value) -> Result<()> {
    conn.execute(UPSERT, params![collection, id, data.to_string()])?;
    Ok(())
}

fn all_on(conn: &Connection, collection: &str) -> Result<Vec<(String, Value)>> {
    let mut stmt =
        conn.prepare("SELECT id, data FROM documents WHERE collection = ?1 ORDER BY id")?;
    let rows = stmt.query_map(params![collection], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (id, text) = row?;
        out.push((id, serde_json::from_str(&text)?));
    }
    Ok(out)
}

impl SqliteStore {
    /// Open (creating if needed) a database file, or `:memory:`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path.as_ref())
            .with_context(|| format!("opening SQLite database {:?}", path.as_ref()))?;
        Self::from_connection(conn)
    }

    pub fn in_memory() -> Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(conn: Connection) -> Result<Self> {
        conn.execute_batch(SCHEMA)?;
        // WAL is a no-op for :memory: and harmless if it fails.
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        let _ = conn.pragma_update(None, "synchronous", "NORMAL");
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Run `f` inside `BEGIN IMMEDIATE` … `COMMIT`, rolling back on error.
    /// Read-your-writes holds inside the closure, exactly like the Python
    /// shim's transactions.
    pub fn transaction<T>(&self, f: impl FnOnce(&Tx) -> Result<T>) -> Result<T> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let tx = Tx { conn: &conn };
        match f(&tx) {
            Ok(value) => {
                conn.execute_batch("COMMIT")?;
                Ok(value)
            }
            Err(err) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(err)
            }
        }
    }
}

impl DocumentStore for SqliteStore {
    fn get(&self, collection: &str, id: &str) -> Result<Option<Value>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        get_on(&conn, collection, id)
    }

    fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        put_on(&conn, collection, id, data)
    }

    fn delete(&self, collection: &str, id: &str) -> Result<()> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        conn.execute(
            "DELETE FROM documents WHERE collection = ?1 AND id = ?2",
            params![collection, id],
        )?;
        Ok(())
    }

    fn all(&self, collection: &str) -> Result<Vec<(String, Value)>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        all_on(&conn, collection)
    }
}
