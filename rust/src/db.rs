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
//! `bot/turso_shim.py`. Both backends read/write the same database the
//! Python bot uses after the migration — no schema translation:
//!
//! - [`SqliteStore`]: local SQLite file (rusqlite, bundled).
//! - [`TursoStore`]: remote Turso over Hrana HTTP (`POST {base}/v2/pipeline`,
//!   Bearer token), mirroring the Python shim's `_TursoTransport` exactly:
//!   typed args (omitted when empty, numbers as strings), one-shot
//!   `[execute, close]`, session `baton`/`base_url` threading for
//!   `BEGIN IMMEDIATE` … `COMMIT`/`ROLLBACK` + `close` transactions.
//!
//! Game/exec code works over the [`Store`] enum, so every command runs
//! identically on either backend. Selection ([`Store::from_env`]):
//! `TURSO_DATABASE_URL` + `TURSO_AUTH_TOKEN` both set → Turso; else
//! `SQLITE_DATABASE_PATH` / `DATABASE_PATH` → local SQLite; else an
//! infra error (never silently open an empty local file in exec mode).
//!
//! Live Turso is unverified (no Turso account yet); the transport is
//! covered by mock-HTTP-server tests in this module.

use anyhow::{anyhow, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::cell::RefCell;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

pub const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS documents (\
    collection TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, \
    PRIMARY KEY (collection, id))";

const UPSERT: &str = "INSERT INTO documents (collection, id, data) VALUES (?1, ?2, ?3) \
    ON CONFLICT (collection, id) DO UPDATE SET data = excluded.data";
const SELECT_ONE: &str = "SELECT data FROM documents WHERE collection = ?1 AND id = ?2";
const SELECT_ALL: &str = "SELECT id, data FROM documents WHERE collection = ?1 ORDER BY id";
const DELETE_ONE: &str = "DELETE FROM documents WHERE collection = ?1 AND id = ?2";

/// Minimal document operations every backend must provide.
pub trait DocumentStore: Send + Sync {
    fn get(&self, collection: &str, id: &str) -> Result<Option<Value>>;
    fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()>;
    fn delete(&self, collection: &str, id: &str) -> Result<()>;
    /// All `(id, data)` pairs in a collection, ordered by id.
    fn all(&self, collection: &str) -> Result<Vec<(String, Value)>>;
}

fn parse_doc(collection: &str, id: &str, text: &str) -> Result<Value> {
    serde_json::from_str(text).with_context(|| format!("bad JSON in {collection}/{id}"))
}

// ---------------------------------------------------------------------
// Local SQLite
// ---------------------------------------------------------------------

/// Local SQLite store (bundled SQLite via rusqlite). One connection behind
/// a mutex: NationBot's write rate is a few transactions/sec, and
/// `BEGIN IMMEDIATE` transactions give the same no-double-spend guarantee
/// the Python transactional helpers provide.
pub struct SqliteStore {
    conn: Mutex<Connection>,
}

fn sqlite_get(conn: &Connection, collection: &str, id: &str) -> Result<Option<Value>> {
    let raw: Option<String> = conn
        .query_row(SELECT_ONE, params![collection, id], |row| row.get(0))
        .optional()?;
    match raw {
        Some(text) => Ok(Some(parse_doc(collection, id, &text)?)),
        None => Ok(None),
    }
}

fn sqlite_put(conn: &Connection, collection: &str, id: &str, data: &Value) -> Result<()> {
    conn.execute(UPSERT, params![collection, id, data.to_string()])?;
    Ok(())
}

fn sqlite_delete(conn: &Connection, collection: &str, id: &str) -> Result<()> {
    conn.execute(DELETE_ONE, params![collection, id])?;
    Ok(())
}

fn sqlite_all(conn: &Connection, collection: &str) -> Result<Vec<(String, Value)>> {
    let mut stmt = conn.prepare(SELECT_ALL)?;
    let rows = stmt.query_map(params![collection], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (id, text) = row?;
        out.push((id.clone(), parse_doc(collection, &id, &text)?));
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
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        let _ = conn.pragma_update(None, "synchronous", "NORMAL");
        let _ = conn.busy_timeout(Duration::from_secs(30));
        Ok(Self { conn: Mutex::new(conn) })
    }
}

impl DocumentStore for SqliteStore {
    fn get(&self, collection: &str, id: &str) -> Result<Option<Value>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        sqlite_get(&conn, collection, id)
    }
    fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        sqlite_put(&conn, collection, id, data)
    }
    fn delete(&self, collection: &str, id: &str) -> Result<()> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        sqlite_delete(&conn, collection, id)
    }
    fn all(&self, collection: &str) -> Result<Vec<(String, Value)>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        sqlite_all(&conn, collection)
    }
}

// ---------------------------------------------------------------------
// Turso remote (Hrana HTTP, mirroring bot/turso_shim.py::_TursoTransport)
// ---------------------------------------------------------------------

/// Normalize a Turso database URL to the HTTPS pipeline base, exactly
/// like the Python shim: `libsql://`/`turso://`/`ws(s)://` → `https://`,
/// bare host → `https://`, trailing `/` and `/v2/pipeline` stripped.
/// `http://`/`https://` pass through (the mock-server tests use http).
pub fn normalize_turso_base(url: &str) -> String {
    let mut base = url.trim().trim_end_matches('/').to_string();
    let mut replaced = false;
    for scheme in ["libsql://", "turso://", "wss://", "ws://"] {
        if let Some(rest) = base.strip_prefix(scheme) {
            base = format!("https://{rest}");
            replaced = true;
            break;
        }
    }
    if !replaced && !base.contains("://") {
        base = format!("https://{base}");
    }
    if let Some(stripped) = base.strip_suffix("/v2/pipeline") {
        base = stripped.trim_end_matches('/').to_string();
    }
    base
}

/// One Hrana pipeline POST. Injectable so tests can use a local mock
/// HTTP server instead of a live Turso database.
pub trait PipelineTransport: Send + Sync {
    /// POST `payload` to `url` with `Authorization: Bearer <token>`;
    /// return the parsed JSON response body. Non-2xx / network /
    /// malformed-body failures are infra errors (`Err`).
    fn pipeline(&self, url: &str, token: &str, payload: &Value) -> Result<Value>;
}

/// Production transport: ureq + rustls, ~10s global timeout (the Python
/// router gives `--exec` 10s total, so a hung Turso call must fail as
/// infra well inside that).
pub struct UreqTransport {
    agent: ureq::Agent,
}

impl UreqTransport {
    pub fn new() -> Self {
        let config = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .build();
        Self { agent: ureq::Agent::new_with_config(config) }
    }
}

impl Default for UreqTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineTransport for UreqTransport {
    fn pipeline(&self, url: &str, token: &str, payload: &Value) -> Result<Value> {
        let mut response = self
            .agent
            .post(url)
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Bearer {token}"))
            .send_json(payload)
            .with_context(|| format!("Turso pipeline POST {url}"))?;
        let status = response.status().as_u16();
        let body = response
            .body_mut()
            .read_to_string()
            .context("reading Turso pipeline response")?;
        if !(200..300).contains(&status) {
            let snippet: String = body.chars().take(200).collect();
            return Err(anyhow!("Turso pipeline HTTP {status}: {snippet}"));
        }
        serde_json::from_str(&body).context("parsing Turso pipeline response JSON")
    }
}

/// Server-side session state threaded through pipeline requests.
#[derive(Debug, Default)]
struct Session {
    baton: Option<String>,
    base_url: Option<String>,
}

/// A SQL parameter value (only text is needed for the documents schema,
/// but keep the shim's typed set for parity; encoding is unit-tested).
#[derive(Debug, Clone)]
#[allow(dead_code)]
enum SqlParam {
    Text(String),
    Integer(i64),
    Float(f64),
    Null,
}

impl SqlParam {
    /// Hrana typed value: numbers travel as strings.
    fn to_hrana(&self) -> Value {
        match self {
            SqlParam::Null => json!({"type": "null"}),
            SqlParam::Integer(v) => json!({"type": "integer", "value": v.to_string()}),
            SqlParam::Float(v) => json!({"type": "float", "value": v.to_string()}),
            SqlParam::Text(v) => json!({"type": "text", "value": v}),
        }
    }
}

fn hrana_cell_to_value(cell: &Value) -> Result<Value> {
    match cell.get("type").and_then(Value::as_str) {
        Some("null") => Ok(Value::Null),
        Some("integer") => {
            let raw = cell.get("value").and_then(Value::as_str).unwrap_or("0");
            Ok(json!(raw.parse::<i64>().unwrap_or(0)))
        }
        Some("float") => {
            let raw = cell.get("value").and_then(Value::as_str).unwrap_or("0");
            Ok(json!(raw.parse::<f64>().unwrap_or(0.0)))
        }
        Some("text") => Ok(json!(cell.get("value").and_then(Value::as_str).unwrap_or(""))),
        Some(other) => Err(anyhow!("unknown Hrana value type: {other}")),
        None => Err(anyhow!("Hrana cell without type: {cell}")),
    }
}

/// Remote Turso store. Stateless HTTP; transactions open a server-side
/// session via the baton protocol.
pub struct TursoStore {
    base_url: String,
    token: String,
    transport: Box<dyn PipelineTransport>,
}

impl TursoStore {
    /// Open with the production ureq transport and ensure the schema.
    pub fn open(url: &str, token: &str) -> Result<Self> {
        let store = Self::with_transport(url, token, Box::new(UreqTransport::new()));
        store.ensure_schema()?;
        Ok(store)
    }

    pub fn with_transport(url: &str, token: &str, transport: Box<dyn PipelineTransport>) -> Self {
        Self {
            base_url: normalize_turso_base(url),
            token: token.to_string(),
            transport,
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn ensure_schema(&self) -> Result<()> {
        self.execute(SCHEMA, &[], None)?;
        Ok(())
    }

    /// One pipeline round-trip. Threads/updates the session baton and
    /// base_url when in a session; an `error` entry anywhere in the
    /// results is an infra `Err` (never a partial silent success).
    fn pipeline(&self, requests: Value, session: Option<&RefCell<Session>>) -> Result<Vec<Value>> {
        let (base, baton) = match session {
            Some(s) => {
                let s = s.borrow();
                (s.base_url.clone().unwrap_or_else(|| self.base_url.clone()), s.baton.clone())
            }
            None => (self.base_url.clone(), None),
        };
        let payload = json!({"baton": baton, "requests": requests});
        let body = self
            .transport
            .pipeline(&format!("{base}/v2/pipeline"), &self.token, &payload)?;
        if let Some(s) = session {
            let mut s = s.borrow_mut();
            s.baton = body.get("baton").and_then(Value::as_str).map(str::to_string);
            if let Some(next_base) = body.get("base_url").and_then(Value::as_str) {
                if !next_base.is_empty() {
                    s.base_url = Some(normalize_turso_base(next_base));
                }
            }
        }
        let mut results = Vec::new();
        for entry in body.get("results").and_then(Value::as_array).cloned().unwrap_or_default() {
            if entry.get("type").and_then(Value::as_str) == Some("error") {
                let error = entry.get("error").cloned().unwrap_or(Value::Null);
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Turso statement failed");
                return Err(match error.get("code").and_then(Value::as_str) {
                    Some(code) => anyhow!("{message} ({code})"),
                    None => anyhow!("{message}"),
                });
            }
            results.push(entry.get("response").cloned().unwrap_or(Value::Null));
        }
        Ok(results)
    }

    /// Execute one statement. One-shot (`session=None`) sends
    /// `[execute, close]`; in a session the close is omitted and the
    /// baton threads through. Args are omitted entirely when empty.
    fn execute(
        &self,
        sql: &str,
        params: &[SqlParam],
        session: Option<&RefCell<Session>>,
    ) -> Result<Vec<Vec<Value>>> {
        let mut stmt = json!({"sql": sql});
        if !params.is_empty() {
            stmt["args"] = Value::Array(params.iter().map(SqlParam::to_hrana).collect());
        }
        let mut requests = vec![json!({"type": "execute", "stmt": stmt})];
        if session.is_none() {
            requests.push(json!({"type": "close"}));
        }
        let responses = self.pipeline(Value::Array(requests), session)?;
        let result = responses
            .first()
            .and_then(|r| r.get("result"))
            .cloned()
            .unwrap_or(Value::Null);
        let mut rows = Vec::new();
        for row in result.get("rows").and_then(Value::as_array).cloned().unwrap_or_default() {
            let mut cells = Vec::new();
            for cell in row.as_array().cloned().unwrap_or_default() {
                cells.push(hrana_cell_to_value(&cell)?);
            }
            rows.push(cells);
        }
        Ok(rows)
    }

    fn close_session(&self, session: &RefCell<Session>) {
        // Best-effort, like the Python shim's _close: a failed close must
        // not mask the transaction's real outcome.
        let _ = self.pipeline(json!([{"type": "close"}]), Some(session));
    }

    fn get_in(&self, session: Option<&RefCell<Session>>, c: &str, id: &str) -> Result<Option<Value>> {
        let rows = self.execute(SELECT_ONE, &[text_param(c), text_param(id)], session)?;
        match rows.first().and_then(|r| r.first()) {
            Some(Value::String(text)) => Ok(Some(parse_doc(c, id, text)?)),
            _ => Ok(None),
        }
    }
    fn put_in(&self, session: Option<&RefCell<Session>>, c: &str, id: &str, data: &Value) -> Result<()> {
        self.execute(
            UPSERT,
            &[text_param(c), text_param(id), text_param(&data.to_string())],
            session,
        )?;
        Ok(())
    }
    fn delete_in(&self, session: Option<&RefCell<Session>>, c: &str, id: &str) -> Result<()> {
        self.execute(DELETE_ONE, &[text_param(c), text_param(id)], session)?;
        Ok(())
    }
    fn all_in(&self, session: Option<&RefCell<Session>>, c: &str) -> Result<Vec<(String, Value)>> {
        let rows = self.execute(SELECT_ALL, &[text_param(c)], session)?;
        let mut out = Vec::new();
        for row in rows {
            if let (Some(Value::String(id)), Some(Value::String(text))) = (row.first(), row.get(1)) {
                out.push((id.clone(), parse_doc(c, id, text)?));
            }
        }
        Ok(out)
    }
}

fn text_param(v: &str) -> SqlParam {
    SqlParam::Text(v.to_string())
}

impl DocumentStore for TursoStore {
    fn get(&self, collection: &str, id: &str) -> Result<Option<Value>> {
        self.get_in(None, collection, id)
    }
    fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()> {
        self.put_in(None, collection, id, data)
    }
    fn delete(&self, collection: &str, id: &str) -> Result<()> {
        self.delete_in(None, collection, id)
    }
    fn all(&self, collection: &str) -> Result<Vec<(String, Value)>> {
        self.all_in(None, collection)
    }
}

// ---------------------------------------------------------------------
// Unified store + transaction handle
// ---------------------------------------------------------------------

/// The store game/exec code runs over: local SQLite or remote Turso.
pub enum Store {
    Sqlite(SqliteStore),
    Turso(TursoStore),
}

/// Which backend the environment selects (pure, unit-testable).
#[derive(Debug, Clone, PartialEq)]
pub enum StoreConfig {
    Turso { url: String, token: String },
    Sqlite { path: String },
}

/// Selection rules: Turso needs BOTH url and token; a lone Turso var is
/// a config error, not a silent SQLite fallback (the two databases
/// would diverge). Else SQLite path; else no database configured.
pub fn select_store_config(
    turso_url: Option<&str>,
    turso_token: Option<&str>,
    sqlite_path: Option<&str>,
    database_path: Option<&str>,
) -> Result<StoreConfig, String> {
    let clean = |v: Option<&str>| v.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    match (clean(turso_url), clean(turso_token)) {
        (Some(url), Some(token)) => return Ok(StoreConfig::Turso { url, token }),
        (Some(_), None) => {
            return Err("TURSO_DATABASE_URL is set but TURSO_AUTH_TOKEN is missing — \
                        Turso remote needs both"
                .to_string())
        }
        (None, Some(_)) => {
            return Err("TURSO_AUTH_TOKEN is set but TURSO_DATABASE_URL is missing — \
                        Turso remote needs both"
                .to_string())
        }
        (None, None) => {}
    }
    if let Some(path) = clean(sqlite_path).or_else(|| clean(database_path)) {
        return Ok(StoreConfig::Sqlite { path });
    }
    Err("no database configured: set TURSO_DATABASE_URL + TURSO_AUTH_TOKEN \
         (Turso remote) or SQLITE_DATABASE_PATH / DATABASE_PATH (shared SQLite)"
        .to_string())
}

impl Store {
    pub fn open_config(config: &StoreConfig) -> Result<Self> {
        match config {
            StoreConfig::Turso { url, token } => Ok(Store::Turso(TursoStore::open(url, token)?)),
            StoreConfig::Sqlite { path } => Ok(Store::Sqlite(SqliteStore::open(path)?)),
        }
    }

    /// Open from process env (exec mode: no default file, so a missing
    /// config is an infra error the Python router can fall back from).
    pub fn from_env() -> Result<Self, String> {
        let config = select_store_config(
            std::env::var("TURSO_DATABASE_URL").ok().as_deref(),
            std::env::var("TURSO_AUTH_TOKEN").ok().as_deref(),
            std::env::var("SQLITE_DATABASE_PATH").ok().as_deref(),
            std::env::var("DATABASE_PATH").ok().as_deref(),
        )?;
        Self::open_config(&config).map_err(|e| format!("could not open database: {e}"))
    }

    pub fn describe(&self) -> String {
        match self {
            Store::Sqlite(_) => "local SQLite".to_string(),
            Store::Turso(t) => format!("Turso remote ({})", t.base_url()),
        }
    }

    /// Run `f` inside `BEGIN IMMEDIATE` … `COMMIT`, rolling back on any
    /// error. Read-your-writes holds inside the closure on both
    /// backends. On Turso every statement threads the session baton;
    /// errors attempt `ROLLBACK` + `close` before propagating, so a
    /// failed transaction is never a partial silent write.
    pub fn transaction<T>(&self, f: impl FnOnce(&Tx) -> Result<T>) -> Result<T> {
        match self {
            Store::Sqlite(store) => {
                let conn = store.conn.lock().expect("db mutex poisoned");
                conn.execute_batch("BEGIN IMMEDIATE")?;
                let tx = Tx { inner: TxInner::Sqlite(&conn) };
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
            Store::Turso(store) => {
                let session = RefCell::new(Session::default());
                let outcome = (|| -> Result<T> {
                    store.execute("BEGIN IMMEDIATE", &[], Some(&session))?;
                    let tx = Tx { inner: TxInner::Turso(store, &session) };
                    let value = f(&tx)?;
                    store.execute("COMMIT", &[], Some(&session))?;
                    Ok(value)
                })();
                match outcome {
                    Ok(value) => {
                        store.close_session(&session);
                        Ok(value)
                    }
                    Err(err) => {
                        let _ = store.execute("ROLLBACK", &[], Some(&session));
                        store.close_session(&session);
                        Err(err)
                    }
                }
            }
        }
    }
}

impl DocumentStore for Store {
    fn get(&self, collection: &str, id: &str) -> Result<Option<Value>> {
        match self {
            Store::Sqlite(s) => s.get(collection, id),
            Store::Turso(s) => s.get(collection, id),
        }
    }
    fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()> {
        match self {
            Store::Sqlite(s) => s.put(collection, id, data),
            Store::Turso(s) => s.put(collection, id, data),
        }
    }
    fn delete(&self, collection: &str, id: &str) -> Result<()> {
        match self {
            Store::Sqlite(s) => s.delete(collection, id),
            Store::Turso(s) => s.delete(collection, id),
        }
    }
    fn all(&self, collection: &str) -> Result<Vec<(String, Value)>> {
        match self {
            Store::Sqlite(s) => s.all(collection),
            Store::Turso(s) => s.all(collection),
        }
    }
}

/// Transaction handle handed to [`Store::transaction`] closures.
pub struct Tx<'a> {
    inner: TxInner<'a>,
}

enum TxInner<'a> {
    Sqlite(&'a Connection),
    Turso(&'a TursoStore, &'a RefCell<Session>),
}

impl Tx<'_> {
    pub fn get(&self, collection: &str, id: &str) -> Result<Option<Value>> {
        match &self.inner {
            TxInner::Sqlite(conn) => sqlite_get(conn, collection, id),
            TxInner::Turso(store, session) => store.get_in(Some(session), collection, id),
        }
    }
    pub fn put(&self, collection: &str, id: &str, data: &Value) -> Result<()> {
        match &self.inner {
            TxInner::Sqlite(conn) => sqlite_put(conn, collection, id, data),
            TxInner::Turso(store, session) => store.put_in(Some(session), collection, id, data),
        }
    }
    pub fn delete(&self, collection: &str, id: &str) -> Result<()> {
        match &self.inner {
            TxInner::Sqlite(conn) => sqlite_delete(conn, collection, id),
            TxInner::Turso(store, session) => store.delete_in(Some(session), collection, id),
        }
    }
    pub fn all(&self, collection: &str) -> Result<Vec<(String, Value)>> {
        match &self.inner {
            TxInner::Sqlite(conn) => sqlite_all(conn, collection),
            TxInner::Turso(store, session) => store.all_in(Some(session), collection),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;

    #[test]
    fn url_normalization_cases() {
        let cases = [
            ("libsql://db.turso.io", "https://db.turso.io"),
            ("turso://db.turso.io", "https://db.turso.io"),
            ("wss://db.turso.io", "https://db.turso.io"),
            ("ws://db.turso.io", "https://db.turso.io"),
            ("https://db.turso.io", "https://db.turso.io"),
            ("https://db.turso.io/", "https://db.turso.io"),
            ("https://db.turso.io/v2/pipeline", "https://db.turso.io"),
            ("libsql://db.turso.io/v2/pipeline/", "https://db.turso.io"),
            ("db.turso.io", "https://db.turso.io"),
            ("  libsql://db.turso.io  ", "https://db.turso.io"),
            ("http://127.0.0.1:8080", "http://127.0.0.1:8080"),
        ];
        for (input, want) in cases {
            assert_eq!(normalize_turso_base(input), want, "input {input}");
        }
    }

    #[test]
    fn store_selection_rules() {
        assert!(matches!(
            select_store_config(Some("libsql://x"), Some("tok"), Some("/tmp/a.db"), None),
            Ok(StoreConfig::Turso { .. })
        ));
        assert!(select_store_config(Some("libsql://x"), None, Some("/tmp/a.db"), None).is_err());
        assert!(select_store_config(None, Some("tok"), None, None).is_err());
        assert_eq!(
            select_store_config(None, None, Some("/tmp/a.db"), Some("/tmp/b.db")).unwrap(),
            StoreConfig::Sqlite { path: "/tmp/a.db".into() }
        );
        assert_eq!(
            select_store_config(None, None, None, Some("/tmp/b.db")).unwrap(),
            StoreConfig::Sqlite { path: "/tmp/b.db".into() }
        );
        assert!(select_store_config(None, None, None, None).is_err());
        assert!(select_store_config(Some("  "), Some(""), Some(""), None).is_err());
    }

    #[derive(Debug, Clone)]
    struct Recorded {
        path: String,
        authorization: Option<String>,
        body: Value,
    }

    /// Mock Hrana server: answers each request via `respond` (0-based
    /// index + parsed body -> JSON response body).
    fn mock_server(
        respond: impl Fn(usize, &Value) -> Value + Send + 'static,
    ) -> (String, Arc<Mutex<Vec<Recorded>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let sink = recorded.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let mut header_end = None;
                let mut content_length = 0usize;
                loop {
                    let n = stream.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&buf[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let head = String::from_utf8_lossy(&raw[..pos]).to_lowercase();
                            for line in head.lines() {
                                if let Some(v) = line.strip_prefix("content-length:") {
                                    content_length = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                    if let Some(end) = header_end {
                        if raw.len() >= end + content_length {
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&raw).to_string();
                let (head, body_text) = text.split_once("\r\n\r\n").unwrap_or(("", ""));
                let path = head
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_string();
                let authorization = head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.eq_ignore_ascii_case("authorization") {
                        Some(v.trim().to_string())
                    } else {
                        None
                    }
                });
                let body: Value = serde_json::from_str(body_text).unwrap_or(Value::Null);
                let index = {
                    let mut guard = sink.lock().unwrap();
                    guard.push(Recorded { path, authorization, body: body.clone() });
                    guard.len() - 1
                };
                let response_body = respond(index, &body).to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        (format!("http://{addr}"), recorded)
    }

    fn ok_response(baton: Option<&str>, rows: Value) -> Value {
        json!({
            "baton": baton,
            "base_url": null,
            "results": [
                {"type": "ok", "response": {"type": "execute",
                    "result": {"cols": [], "rows": rows,
                               "affected_row_count": 0,
                               "last_insert_rowid": null}}},
                {"type": "ok", "response": {"type": "close"}}
            ]
        })
    }

    fn sqls_of(reqs: &[Recorded]) -> Vec<String> {
        reqs.iter()
            .map(|r| {
                let first = &r.body["requests"][0];
                if first["type"] == "close" {
                    "CLOSE".to_string()
                } else {
                    first["stmt"]["sql"].as_str().unwrap_or("?").to_string()
                }
            })
            .collect()
    }

    #[test]
    fn turso_one_shot_pipeline_shape() {
        let (base, recorded) = mock_server(|_, _| {
            ok_response(None, json!([[{"type": "text", "value": "{\"name\":\"Alpha\"}"}]]))
        });
        let store = TursoStore::with_transport(&base, "test-token", Box::new(UreqTransport::new()));
        let doc = store.get("civilizations", "111").unwrap().unwrap();
        assert_eq!(doc["name"], "Alpha");

        let reqs = recorded.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].path, "/v2/pipeline");
        assert_eq!(reqs[0].authorization.as_deref(), Some("Bearer test-token"));
        let requests = reqs[0].body["requests"].as_array().unwrap();
        assert_eq!(requests.len(), 2, "one-shot = [execute, close]");
        assert_eq!(requests[1]["type"], "close");
        assert!(reqs[0].body["baton"].is_null());
        let stmt = &requests[0]["stmt"];
        assert!(stmt["sql"].as_str().unwrap().contains("SELECT data"));
        assert_eq!(
            stmt["args"],
            json!([{"type": "text", "value": "civilizations"},
                   {"type": "text", "value": "111"}])
        );
    }

    #[test]
    fn turso_empty_args_omitted_and_schema_on_open() {
        let (base, recorded) = mock_server(|_, _| ok_response(None, json!([])));
        let store = TursoStore::open(&base, "tok").unwrap();
        store.ensure_schema().unwrap();
        let reqs = recorded.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        let stmt = &reqs[0].body["requests"][0]["stmt"];
        assert!(stmt["sql"].as_str().unwrap().starts_with("CREATE TABLE IF NOT EXISTS"));
        assert!(stmt.get("args").is_none(), "args omitted when empty, never null");
    }

    #[test]
    fn turso_transaction_threads_baton_and_closes() {
        let (base, recorded) = mock_server(|i, _| ok_response(Some(&format!("baton-{i}")), json!([])));
        let store = Store::Turso(TursoStore::with_transport(
            &base,
            "tok",
            Box::new(UreqTransport::new()),
        ));
        store
            .transaction(|tx| {
                tx.put("civilizations", "1", &json!({"name": "Alpha"}))?;
                let _ = tx.get("civilizations", "1")?;
                Ok(())
            })
            .unwrap();

        let reqs = recorded.lock().unwrap();
        let sqls = sqls_of(&reqs);
        assert_eq!(sqls.len(), 5, "{sqls:?}");
        assert_eq!(sqls[0], "BEGIN IMMEDIATE");
        assert!(sqls[1].starts_with("INSERT INTO documents"));
        assert!(sqls[2].starts_with("SELECT data"));
        assert_eq!(sqls[3], "COMMIT");
        assert_eq!(sqls[4], "CLOSE");
        assert!(reqs[0].body["baton"].is_null());
        for i in 1..reqs.len() {
            assert_eq!(
                reqs[i].body["baton"],
                json!(format!("baton-{}", i - 1)),
                "request {i} must thread the previous baton"
            );
            if i < reqs.len() - 1 {
                assert_eq!(reqs[i].body["requests"].as_array().unwrap().len(), 1);
            }
        }
    }

    #[test]
    fn turso_transaction_rolls_back_on_closure_error() {
        let (base, recorded) = mock_server(|i, _| ok_response(Some(&format!("baton-{i}")), json!([])));
        let store = Store::Turso(TursoStore::with_transport(
            &base,
            "tok",
            Box::new(UreqTransport::new()),
        ));
        let result: Result<()> = store.transaction(|tx| {
            tx.put("civilizations", "1", &json!({"name": "Alpha"}))?;
            anyhow::bail!("simulated game failure");
        });
        assert!(result.is_err());
        let reqs = recorded.lock().unwrap();
        let kinds = sqls_of(&reqs);
        assert_eq!(kinds[0], "BEGIN IMMEDIATE");
        assert!(kinds[1].starts_with("INSERT"));
        assert_eq!(kinds[2], "ROLLBACK");
        assert_eq!(kinds[3], "CLOSE");
    }

    #[test]
    fn turso_error_entry_is_infra_err() {
        let (base, _recorded) = mock_server(|_, _| {
            json!({
                "baton": null, "base_url": null,
                "results": [{"type": "error",
                             "error": {"message": "no such table: documents",
                                       "code": "SQLITE_ERROR"}}]
            })
        });
        let store = TursoStore::with_transport(&base, "tok", Box::new(UreqTransport::new()));
        let err = store.get("civilizations", "1").unwrap_err();
        assert!(err.to_string().contains("no such table"), "{err}");
    }

    #[test]
    fn turso_typed_args_numbers_as_strings() {
        assert_eq!(
            SqlParam::Integer(42).to_hrana(),
            json!({"type": "integer", "value": "42"})
        );
        assert_eq!(
            SqlParam::Float(1.5).to_hrana(),
            json!({"type": "float", "value": "1.5"})
        );
        assert_eq!(SqlParam::Null.to_hrana(), json!({"type": "null"}));
    }
}
